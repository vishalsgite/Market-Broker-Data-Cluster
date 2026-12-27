package com.marketdata.historical.archive;

import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.canonical.*;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.snapshot.*;
import com.marketdata.instrument.service.MasterOverlapTest;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ArchiveVintageTest {
    static final Instant START=Instant.parse("2026-11-11T04:30:00Z");
    static final Instant SWITCH=START.plusSeconds(150);
    static final Instant END=START.plusSeconds(300);
    static final UUID JOB=new UUID(12,1), CHUNK=new UUID(12,2);
    static final long TOKEN=50001;

    static HistoricalCandleRecord candle(Instant t) {
        var price=BigDecimal.valueOf(100);
        return new HistoricalCandleRecord(TOKEN,t,t.plusSeconds(300),HistoricalInterval.FIVE_MINUTE,
                price,price.add(BigDecimal.TEN),price.subtract(BigDecimal.TEN),price,5000,0L,"KITE");
    }

    static class Lab implements AutoCloseable {
        final EmbeddedPostgres pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").start();
        final JdbcTemplate db=new JdbcTemplate(pg.getPostgresDatabase());
        final MasterOverlapTest.Run app;
        final HistoricalArchiveEventPublisher publisher;
        final JdbcHistoricalArchiveOutboxRepository outbox;
        Lab() throws Exception {
            MasterOverlapTest.migrate(db);
            db.execute(Files.readString(Path.of("src/main/resources/db/migration/V38__historical_archive_outbox.sql")));
            db.execute(Files.readString(Path.of("src/main/resources/db/migration/V58__archive_origin_and_conflict.sql")));
            db.execute(Files.readString(Path.of("src/main/resources/db/migration/V59__archive_claim_generation.sql")));
            app=new MasterOverlapTest.Run(db.getDataSource());
            var named=new NamedParameterJdbcTemplate(db);
            outbox=new JdbcHistoricalArchiveOutboxRepository(named,
                    new com.marketdata.config.application.JacksonConfig().objectMapper());
            publisher=new HistoricalArchiveEventPublisher(app.delegate,new JdbcCanonicalInstrumentRepository(named),
                    new LiveMarketDataProvider(),outbox,mock(HistoricalArchiveOutboxDispatcher.class));
            app.activate(1);
            app.run(1);
            app.activate(2);
            app.run(2);
            for(int i : List.of(1,2)) {
                var start=Timestamp.from(i==1?START.minusSeconds(600):SWITCH);
                var end=i==1?Timestamp.from(SWITCH):null;
                db.update("UPDATE kite_master_activation SET requested_at=?,mapped_at=?,applied_at=?,retired_at=? WHERE version_id=?",
                        start,start,start,end,MasterOverlapTest.roster(i).versionId());
                db.update("UPDATE provider_instrument_mappings SET effective_from=?,effective_to=? WHERE provider='KITE' AND provider_instrument_id='50001' AND canonical_instrument_id=?",
                        start,end,MasterOverlapTest.expected(i));
            }
        }
        public void close() throws Exception {app.close();pg.close();}
    }

    @Test void mixedContractMustNotBeArchivedAsTheStartingInstrument() throws Exception {
        try(var f=new Lab()) {
            assertEquals(Optional.of(MasterOverlapTest.expected(1)),
                    f.app.delegate.resolveCanonicalId(ProviderName.KITE,"50001",START));
            var coverage=f.app.delegate.resolveMappingCoverage(ProviderName.KITE,"50001",START,END);
            assertFalse(coverage.isFullyResolved());
            boolean denied=false;
            try { f.publisher.publishCandleOrThrow(candle(START),JOB,CHUNK); }
            catch (IllegalStateException expected) { denied=true; }
            int rows=f.db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class);
            System.out.printf("A2 INTERVAL %s,%s,%d%n",coverage.status(),denied,rows);
            assertTrue(denied);
            assertEquals(0,rows);
        }
    }

    @Test void legacyCaptureCannotInheritTheLatestMaster() throws Exception {
        try(var f=new Lab()) {
            var resolver=new CanonicalInstrumentIdResolver(f.app.delegate);
            org.springframework.test.util.ReflectionTestUtils.setField(resolver,"authority",f.app.authority);
            var tick=new com.marketdata.common.models.NormalizedTick(TOKEN,START,BigDecimal.TEN,
                    0,0L,null,null,null,null,START,com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE,null);
            var legacy=CanonicalInstrumentIdResolver.captured(resolver,ProviderName.KITE,tick);
            System.out.println("A2 LEGACY "+legacy.isPresent()+","+new LiveMarketDataProvider().current());
            assertTrue(legacy.isEmpty());
            assertEquals(ProviderName.KITE,new LiveMarketDataProvider().current());
        }
    }

    @Test
    void exactBoundariesLateInstallationAndRollbackPreserveCapture() throws Exception {
        try (var f = new Lab()) {
            var a = MasterOverlapTest.roster(1).versionId();
            var b = MasterOverlapTest.roster(2).versionId();
            var auth = f.app.authority;
            assertEquals(MasterOverlapTest.expected(1),auth.historical(TOKEN,a,START,START).orElseThrow().canonical());
            assertEquals(MasterOverlapTest.expected(2),auth.historical(TOKEN,b,SWITCH,SWITCH).orElseThrow().canonical());
            assertTrue(auth.historical(TOKEN,a,SWITCH,END).isEmpty());
            assertTrue(auth.historical(TOKEN,b,START,END).isEmpty());
            assertTrue(auth.historical(TOKEN,null,START,END).isEmpty());
            var before = SWITCH.minusSeconds(300);
            assertTrue(auth.interval(TOKEN,before,SWITCH).isPresent());
            assertTrue(auth.interval(TOKEN,before,SWITCH.plusNanos(1)).isEmpty());
            f.publisher.publishCandleOrThrow(candle(before),JOB,CHUNK);
            f.publisher.publishCandleOrThrow(candle(SWITCH),JOB,CHUNK);
            var ids = f.db.queryForList("SELECT canonical_instrument_id::uuid FROM historical_archive_outbox ORDER BY bucket_start_time", UUID.class);
            assertEquals(List.of(MasterOverlapTest.expected(1),MasterOverlapTest.expected(2)),ids);
            f.db.update("UPDATE kite_master_activation SET applied_at=? WHERE version_id=?",
                    Timestamp.from(SWITCH.plusSeconds(1)), b);
            assertTrue(auth.historical(TOKEN,b,SWITCH,SWITCH.plusNanos(999999999)).isEmpty());
            assertTrue(auth.historical(TOKEN,b,SWITCH,SWITCH.plusSeconds(1)).isPresent());
            assertThrows(IllegalStateException.class, () -> f.publisher.publishCandleOrThrow(candle(SWITCH),JOB,CHUNK));
            f.app.activate(1);
            f.app.run(1);
            assertEquals(MasterOverlapTest.expected(1),auth.historical(TOKEN,a,START,START).orElseThrow().canonical());
            assertEquals(MasterOverlapTest.expected(2),auth.historical(TOKEN,b,END,END).orElseThrow().canonical());
            assertEquals(ids, f.db.queryForList("SELECT canonical_instrument_id::uuid FROM historical_archive_outbox ORDER BY bucket_start_time", UUID.class));
            System.out.println("A2 VINTAGE CE,PE,CE,EXACT_END,PLUS_NS_DENIED,LATE_GAP_DENIED");
        }
    }

    @Test
    void dhanChartNeedsEffectiveNativeCompositeAndLocalVintage() throws Exception {
        try (var f = new Lab()) {
            f.db.execute(Files.readString(Path.of("src/main/resources/db/migration/V10__dhan_historical_instrument_mappings.sql")));
            var a = MasterOverlapTest.roster(1);
            var o = a.derivatives().getFirst();
            var attr = new CanonicalInstrumentAttributes(InstrumentClass.OPTION,"NIFTY",o.expiryDate(),
                    new BigDecimal("25000.000000"),com.marketdata.instrument.model.OptionType.CE,"NFO","NFO-OPT",
                    70,new BigDecimal("0.05"),o.tradingSymbol(),null,o.expiryDate());
            String composite = Long.toString((2L<<32) | TOKEN);
            var service = f.app.delegate;
            service.registerMapping(new MappingRegistrationRequest(ProviderName.DHAN,composite,attr,
                    MappingSource.INSTRUMENT_MASTER_SYNC));
            f.db.update("""
                INSERT INTO dhan_historical_instrument_mappings
                VALUES (50001,?,'50001','NSE_FNO','OPTIDX','NFO','NFO-OPT','NIFTY',?,'CE',?,25000,'CE',70,0.05,?)
                """,a.versionId(),o.tradingSymbol(),o.expiryDate(),Timestamp.from(START));
            assertFalse(service.historicalCoverage(ProviderName.DHAN,TOKEN,START,SWITCH).isFullyResolved());
            f.db.update("UPDATE provider_instrument_mappings SET effective_from=? WHERE provider='DHAN' AND provider_instrument_id=?",
                    Timestamp.from(START),composite);
            var match = service.historicalCoverage(ProviderName.DHAN,TOKEN,START,SWITCH);
            assertTrue(match.isFullyResolved());
            assertEquals(MasterOverlapTest.expected(1),match.canonicalInstrumentId());
            assertFalse(service.historicalCoverage(ProviderName.DHAN,TOKEN,SWITCH,END).isFullyResolved());
            assertFalse(service.historicalCoverage(ProviderName.DHAN,TOKEN,START,SWITCH.plusNanos(1)).isFullyResolved());
            f.db.update("UPDATE dhan_historical_instrument_mappings SET exchange_segment='NSE_EQ'");
            assertFalse(service.historicalCoverage(ProviderName.DHAN,TOKEN,START,SWITCH).isFullyResolved());
            System.out.println("A2 CHART SAME_NUMBER,EFFECTIVE_ONLY,REUSED_DENIED,SEGMENT_DENIED");
        }
    }

    private static HistoricalContracts upgrade(Lab f) throws Exception {
        f.db.update("UPDATE provider_instrument_mappings SET effective_from=? WHERE provider_instrument_id='50002'",
                Timestamp.from(START.minusSeconds(600)));
        f.db.execute(Files.readString(Path.of("src/main/resources/db/migration/V62__historical_contract_authority.sql")));
        var history = new HistoricalContracts(f.db);
        org.springframework.test.util.ReflectionTestUtils.setField(f.app.delegate,"vintages",history);
        return history;
    }

    @Test void appliedTermsSurviveReplacementAndReaderRestart() throws Exception {
        try (var f = new Lab()) {
            var history = upgrade(f);
            var old = history.resolve(ProviderName.KITE,50002,START,SWITCH).orElseThrow();
            var current = history.resolve(ProviderName.KITE,50002,SWITCH,END).orElseThrow();
            assertEquals(old.instrument().canonicalInstrumentId(),current.instrument().canonicalInstrumentId());
            assertEquals(1,old.instrument().lotSize());
            assertEquals(2,current.instrument().lotSize());
            assertEquals(0,new BigDecimal("0.05").compareTo(old.instrument().tickSize()));
            assertEquals(0,new BigDecimal("0.10").compareTo(current.instrument().tickSize()));
            assertTrue(history.resolve(ProviderName.KITE,50002,START,SWITCH.plusNanos(1)).isEmpty());
            assertTrue(history.resolve(ProviderName.KITE,TOKEN,START.minusSeconds(601),SWITCH).isEmpty());
            assertTrue(history.resolve(ProviderName.KITE,TOKEN,START,END).isEmpty());
            var reader = new HistoricalContracts(new JdbcTemplate(f.pg.getPostgresDatabase()));
            var a = reader.resolve(ProviderName.KITE,TOKEN,START,SWITCH).orElseThrow();
            var b = reader.resolve(ProviderName.KITE,TOKEN,SWITCH,END).orElseThrow();
            assertEquals(MasterOverlapTest.expected(1),a.instrument().canonicalInstrumentId());
            assertEquals(MasterOverlapTest.expected(2),b.instrument().canonicalInstrumentId());
            assertEquals("CE",a.instrument().optionType().name());
            assertEquals("PE",b.instrument().optionType().name());
            assertEquals(70,a.instrument().lotSize());
            assertEquals(65,b.instrument().lotSize());
            assertNotEquals(a.instrument().expiryDate(),b.instrument().expiryDate());
            var expired = b.instrument().expiryDate().plusDays(1).atStartOfDay(java.time.ZoneId.of("Asia/Kolkata")).toInstant();
            assertTrue(reader.resolve(ProviderName.KITE,TOKEN,expired.minusSeconds(60),expired).isPresent());
            assertTrue(reader.resolve(ProviderName.KITE,TOKEN,expired.minusSeconds(60),expired.plusNanos(1)).isEmpty());
            var before = SWITCH.minusSeconds(300);
            f.publisher.publishCandleOrThrow(candle(before),JOB,CHUNK);
            assertEquals(MasterOverlapTest.expected(1),f.db.queryForObject(
                    "SELECT canonical_instrument_id::uuid FROM historical_archive_outbox",UUID.class));
            var auth = mock(com.marketdata.connectivity.session.BrokerSessionClient.class);
            var api = mock(com.marketdata.historical.client.HistoricalApiClientFactory.class);
            var limiter = mock(com.marketdata.historical.rateLimit.HistoricalRateLimiter.class);
            var client = new com.marketdata.historical.client.KiteHistoricalClientImpl(auth,limiter,
                    com.marketdata.historical.HistoricalTestProperties.create(),api);
            org.springframework.test.util.ReflectionTestUtils.setField(client,"vintages",history);
            assertThrows(com.marketdata.historical.client.HistoricalClientException.class,
                    () -> client.fetchCandles(TOKEN,START,SWITCH,HistoricalInterval.MINUTE,false,true));
            verifyNoInteractions(auth,api,limiter);
            f.db.update("UPDATE provider_instrument_mappings SET mapping_status='REVOKED' WHERE canonical_instrument_id=?",
                    MasterOverlapTest.expected(1));
            assertTrue(reader.resolve(ProviderName.KITE,TOKEN,START,SWITCH).isEmpty());
            System.out.println("E06 KITE archived=CE/70/0.05,PE/65/0.10 stable=1/0.05,2/0.10 mixed=denied reusedRequest=denied");
        }
    }

    private static UUID snapshot(Lab f, java.time.LocalDate date, boolean partial) {
        return snapshot(f,date,partial,"STABLE");
    }

    private static UUID snapshot(Lab f, java.time.LocalDate date, boolean partial, String equitySymbol) {
        var snapshots = new JdbcInstrumentMasterSnapshotRepository(new NamedParameterJdbcTemplate(f.db));
        var run = snapshots.startRun(ProviderName.DHAN,date);
        var entries = new ArrayList<InstrumentMasterSnapshotRepository.PendingEntry>();
        String csv = """
                SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_SMST_SECURITY_ID,SEM_INSTRUMENT_NAME,SEM_TRADING_SYMBOL,SEM_LOT_UNITS,SEM_EXPIRY_DATE,SEM_STRIKE_PRICE,SEM_OPTION_TYPE,SEM_TICK_SIZE
                NSE,E,111,EQUITY,%s,1,,,,5
                NSE,D,111,OPTIDX,NIFTY-OLD,70,2027-01-05,25000.000000,CE,5
                NSE,D,112,OPTIDX,NIFTY-NEW,65,2027-01-12,25500,PE,10
                NSE,D,113,OPTIDX,NIFTY-SIDE,70,2027-01-05,25000,PE,5
                NSE,D,114,OPTIDX,NIFTY-STRIKE,70,2027-01-05,25100,CE,5
                NSE,D,115,OPTIDX,NIFTY-EXPIRY,70,2027-01-12,25000,CE,5
                NSE,D,116,OPTIDX,NIFTY-LOT,65,2027-01-05,25000,CE,5
                NSE,D,117,OPTIDX,NIFTY-TICK,70,2027-01-05,25000,CE,10
                NSE,D,118,OPTIDX,OTHER-ROOT,70,2027-01-05,25000,CE,5
                """.formatted(equitySymbol);
        var stats = com.marketdata.instrument.dhan.DhanScripMasterParser.parse(
                new java.io.ByteArrayInputStream(csv.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                e -> entries.add(new InstrumentMasterSnapshotRepository.PendingEntry(
                        Long.toString(e.key().compositeToken()),e.attributes())));
        assertEquals(9,stats.parsed());
        var count = snapshots.appendEntries(run,ProviderName.DHAN,date,entries);
        snapshots.completeRun(run,partial ? 10 : 9,count);
        return run;
    }

    private static Instant approve(Lab f, long activation, UUID run, int id, Instant start, Instant end) {
        return f.db.queryForObject("SELECT approve_dhan_chart(?,50001,?,'NSE_FNO',?,'OPTIDX',?,?,'fixture:contract')",
                Timestamp.class,activation,run,id,Timestamp.from(start),Timestamp.from(end)).toInstant();
    }

    @Test void chartApprovalRequiresBothArchivedMastersAndExplicitEvidence() throws Exception {
        try (var f = new Lab()) {
            f.db.execute(Files.readString(Path.of("src/main/resources/db/migration/V10__dhan_historical_instrument_mappings.sql")));
            var history = upgrade(f);
            var day = START.atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate();
            var run = snapshot(f,day,false);
            var failed = snapshot(f,day,true);
            var next = snapshot(f,day.plusDays(1),false);
            var service = f.app.delegate;
            assertFalse(service.historicalCoverage(ProviderName.DHAN,TOKEN,START,SWITCH).isFullyResolved());
            var keys = f.db.queryForList("SELECT activation FROM kite_master_activation ORDER BY activation",Long.class);
            var a = keys.getFirst();
            for (int id : List.of(112,113,114,115,116,117,118))
                assertThrows(org.springframework.dao.DataAccessException.class,() -> approve(f,a,run,id,START,SWITCH));
            for (var bad : List.of(failed,next,UUID.randomUUID()))
                assertThrows(org.springframework.dao.DataAccessException.class,() -> approve(f,a,bad,111,START,SWITCH));
            assertThrows(org.springframework.dao.DataAccessException.class,
                    () -> approve(f,a,run,111,START,SWITCH.plusSeconds(1)));
            var tx = new org.springframework.transaction.support.TransactionTemplate(
                    new org.springframework.jdbc.datasource.DataSourceTransactionManager(f.db.getDataSource()));
            assertThrows(org.springframework.dao.DataAccessException.class, () -> tx.executeWithoutResult(status -> {
                approve(f,a,run,111,START,SWITCH);
                approve(f,a,run,111,START.plusSeconds(1),SWITCH);
            }));
            assertEquals(0,f.db.queryForObject("SELECT count(*) FROM dhan_chart_approval",Integer.class));
            var known = approve(f,a,run,111,START,SWITCH);
            assertEquals(known,approve(f,a,run,111,START,SWITCH));
            approve(f,keys.getLast(),run,112,SWITCH,END);
            assertTrue(history.at(ProviderName.DHAN,TOKEN,START,SWITCH,known.minusNanos(1)).isEmpty());
            var original = history.at(ProviderName.DHAN,TOKEN,START,SWITCH,known).orElseThrow();
            assertEquals(MasterOverlapTest.expected(1),original.instrument().canonicalInstrumentId());
            assertEquals(run,original.bindings().getFirst().dhanRun());
            assertEquals("111",original.bindings().getFirst().securityId());
            assertEquals(0,original.instrument().strikePrice().compareTo(new BigDecimal("25000.0")));
            assertFalse(service.historicalCoverage(ProviderName.DHAN,TOKEN,START,SWITCH.plusNanos(1)).isFullyResolved());
            var named = new NamedParameterJdbcTemplate(f.db);
            var resolver = new com.marketdata.historical.dhan.DhanInstrumentMappingResolver(
                    new com.marketdata.historical.dhan.JdbcDhanInstrumentMappingRepository(named),
                    new com.marketdata.instrument.repository.JdbcInstrumentRepository(named));
            org.springframework.test.util.ReflectionTestUtils.setField(resolver,"identity",service);
            var ce = resolver.resolve(TOKEN,START,SWITCH);
            var pe = resolver.resolve(TOKEN,SWITCH,END);
            assertEquals("111",ce.securityId());
            assertEquals("112",pe.securityId());
            assertEquals("PE",pe.identityOptionRight().name());
            assertThrows(com.marketdata.historical.client.HistoricalClientException.class,
                    () -> resolver.requireWindow(ce,SWITCH,END));
            assertThrows(org.springframework.dao.DataAccessException.class,() ->
                    f.db.update("UPDATE provider_instrument_master_snapshots SET lot_size=5 WHERE run_id=?",run));
            assertThrows(org.springframework.dao.DataAccessException.class,() ->
                    f.db.update("UPDATE dhan_chart_approval SET security_id=333"));
            assertEquals(2,f.db.queryForObject("SELECT count(*) FROM dhan_chart_approval",Integer.class));
            org.springframework.test.util.ReflectionTestUtils.setField(resolver,"vintages",history);
            f.db.queryForObject("""
                    SELECT approve_dhan_chart(?,50002,?,'NSE_EQ',111,'EQUITY',?,?,'fixture:equity')
                    """,Timestamp.class,a,run,Timestamp.from(START),Timestamp.from(SWITCH));
            var base = com.marketdata.historical.HistoricalTestProperties.create();
            var cfg = new ApplicationProperties(new ApplicationProperties.Provider("dhan",base.provider().kite(),
                    new ApplicationProperties.Dhan(true,"fixture","SECOND","UNIX_1970","EXCLUSIVE","Asia/Kolkata",3,
                            false,"","",0,0,"","",false)),
                    base.ingestion(),base.buffer(),base.health(),base.historical());
            var requests = new ArrayList<Object>();
            var client = new com.marketdata.historical.dhan.DhanHistoricalClient(cfg, (path,auth,request) -> {
                assertEquals("/v2/charts/intraday",path);
                requests.add(request);
                return new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(Map.of(
                        "timestamp",List.of(START.getEpochSecond()),"open",List.of(100),"high",List.of(105),
                        "low",List.of(96),"close",List.of(102.25),"volume",List.of(0)));
            },resolver,new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            var now = f.db.queryForObject("SELECT (now() AT TIME ZONE 'Asia/Kolkata')::date",java.sql.Date.class).toLocalDate();
            snapshot(f,now,false);
            var bars = client.fetchCandles(50002,START,START.plusSeconds(60),HistoricalInterval.MINUTE,false,false);
            assertEquals(1,requests.size());
            var request = (Map<?,?>)requests.getFirst();
            assertEquals("NSE_EQ",request.get("exchangeSegment"));
            assertEquals("111",request.get("securityId"));
            assertEquals("EQUITY",request.get("instrument"));
            assertEquals(1,bars.size());
            var bar = bars.getFirst();
            assertEquals("DHAN",bar.sourceProvider());
            assertEquals(0,bar.close().compareTo(new BigDecimal("102.25")));
            assertEquals(0,bar.volume());
            assertNull(bar.openInterest());
            assertEquals(START,bar.bucketStartTime());
            f.publisher.publishCandleOrThrow(bar,JOB,CHUNK);
            f.publisher.publishCandleOrThrow(bar,JOB,CHUNK);
            assertEquals(history.resolve(ProviderName.KITE,50002,START,SWITCH).orElseThrow().instrument().canonicalInstrumentId(),
                    f.db.queryForObject("SELECT canonical_instrument_id::uuid FROM historical_archive_outbox",UUID.class));
            snapshot(f,now,false,"REASSIGNED");
            assertThrows(com.marketdata.historical.client.HistoricalClientException.class,
                    () -> client.fetchCandles(50002,START,START.plusSeconds(60),HistoricalInterval.MINUTE,false,false));
            snapshot(f,now,true);
            assertThrows(com.marketdata.historical.client.HistoricalClientException.class,
                    () -> client.fetchCandles(50002,START,START.plusSeconds(60),HistoricalInterval.MINUTE,false,false));
            assertEquals(1,requests.size());
            assertTrue(history.resolve(ProviderName.DHAN,50002,START,SWITCH).isPresent());
            System.out.println("E06 DHAN bridge=111/CE,112/PE approval=as-of invalid=denied rollback=empty");
        }
    }

    @Test void bulkApprovalValidatesEveryRowWithoutLeakingPartialChanges() throws Exception {
        try (var f = new Lab()) {
            var history = upgrade(f);
            for (var migration : List.of("V61__dhan_acquisition","V64__hybrid_reference_and_chart_batch"))
                f.db.execute(Files.readString(Path.of("src/main/resources/db/migration/"+migration+".sql")));
            var day = START.atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate();
            var run = snapshot(f,day,false);
            var payload = f.db.queryForObject("""
                    SELECT jsonb_agg(to_jsonb(p) || jsonb_build_object('evidence_ref','reviewed-7',
                      'valid_from', greatest(valid_from,?::timestamptz),
                      'valid_to', least(valid_to,?::timestamptz)) ORDER BY activation)::text
                    FROM prepare_dhan_charts(?) p WHERE instrument_token=50001 AND candidates=1
                      AND valid_from < ? AND valid_to > ?
                    """, String.class,Timestamp.from(START),Timestamp.from(END),run,Timestamp.from(END),Timestamp.from(START));
            var json = new com.fasterxml.jackson.databind.ObjectMapper();
            var rows = json.readTree(payload);
            assertEquals(2,rows.size());
            assertEquals(111,rows.get(0).path("security_id").asInt());
            assertEquals(112,rows.get(1).path("security_id").asInt());
            String sql = "SELECT import_dhan_charts(?::jsonb,?)::text";
            var dry = json.readTree(f.db.queryForObject(sql,String.class,payload,false));
            assertEquals(2,dry.path("candidates").asInt(),dry.toString());
            assertFalse(dry.path("applied").asBoolean());
            assertFalse(history.resolve(ProviderName.DHAN,50001,START,SWITCH).isPresent());
            ((com.fasterxml.jackson.databind.node.ObjectNode)rows.get(1)).remove("evidence_ref");
            var rejected = json.readTree(f.db.queryForObject(sql,String.class,rows.toString(),true));
            assertEquals("MISSING_EVIDENCE",rejected.at("/errors/0/reason").asText());
            assertEquals(0,f.db.queryForObject("SELECT count(*) FROM dhan_chart_approval",Integer.class));
            var accepted = json.readTree(f.db.queryForObject(sql,String.class,payload,true));
            assertTrue(accepted.path("applied").asBoolean(),accepted.toString());
            assertEquals(2,accepted.path("inserted").asInt());
            assertEquals(2,json.readTree(f.db.queryForObject(sql,String.class,payload,true)).path("duplicates").asInt());
            var conflict = json.readTree(f.db.queryForObject(sql,String.class,payload.replace("reviewed-7","other"),true));
            assertEquals("CONFLICT",conflict.at("/errors/0/reason").asText());
            assertEquals(2,f.db.queryForObject("SELECT count(*) FROM dhan_chart_approval",Integer.class));
            assertTrue(history.resolve(ProviderName.DHAN,50001,START,SWITCH).isPresent());
            assertTrue(history.resolve(ProviderName.DHAN,50001,SWITCH,END).isPresent());
            assertTrue(history.resolve(ProviderName.DHAN,50001,START,END).isEmpty());
            assertTrue(history.resolve(ProviderName.DHAN,50001,day.atStartOfDay(
                    java.time.ZoneId.of("Asia/Kolkata")).toInstant(),END).isEmpty());

            var ref = MasterOverlapTest.expected(1);
            var charts = new com.marketdata.dhan.HybridHistory(f.db, history,
                    new com.marketdata.config.application.JacksonConfig().objectMapper(),
                    com.marketdata.historical.HistoricalTestProperties.create());
            var interval = HistoricalInterval.MINUTE;
            assertEquals("NO_RETAINED_BUCKET",charts.fixed(TOKEN,ref,interval,START,false,null).status());
            for (String p : List.of("KITE","DHAN")) {
                var bar = new HistoricalCandleRecord(TOKEN,START,START.plusSeconds(60),interval,
                        BigDecimal.valueOf(100),BigDecimal.valueOf(110),BigDecimal.valueOf(90),
                        BigDecimal.valueOf(p.equals("KITE") ? 102 : 103),5000,p.equals("KITE") ? 0L : null,p);
                f.publisher.publishCandleOrThrow(bar,JOB,CHUNK);
                f.publisher.publishCandleOrThrow(bar,JOB,CHUNK);
            }
            var both = charts.fixed(TOKEN,ref,interval,START,false,null);
            assertEquals("PROVIDER_DIFFERENCE",both.status(),both::toString);
            assertEquals(102,both.kite().original().close().intValueExact());
            assertEquals(103,both.dhan().original().close().intValueExact());
            assertEquals(both.kite().event(),both.selectedEvent());
            assertFalse(both.analyticsEligible());
            assertEquals("OI_UNAVAILABLE",charts.fixed(TOKEN,ref,interval,START,true,both.dhan().event()).status());
            assertEquals(both.dhan().event(),charts.fixed(TOKEN,ref,interval,START,false,both.dhan().event()).selectedEvent());
            assertEquals(2,f.db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
        }
    }

    @Test void fixedRevisionAndRejectedAmendmentRemainDiagnosticOnly() throws Exception {
        try (var f = new Lab()) {
            var history = upgrade(f);
            var codec = new com.marketdata.config.application.JacksonConfig().objectMapper();
            var charts = new com.marketdata.dhan.HybridHistory(f.db, history, codec, com.marketdata.historical.HistoricalTestProperties.create());
            var ref = MasterOverlapTest.expected(1);
            var interval = HistoricalInterval.MINUTE;
            var initial = new HistoricalCandleRecord(TOKEN,START,START.plusSeconds(60),interval,
                BigDecimal.valueOf(100),BigDecimal.valueOf(110),BigDecimal.valueOf(90),BigDecimal.valueOf(102),5000,0L,"KITE");
            f.publisher.publishCandleOrThrow(initial, JOB, CHUNK);
            var old = charts.fixed(TOKEN,ref,interval,START,false,null).kite();
            assertEquals("AVAILABLE",old.status());
            var bar = old.original();
            assertEquals(102,bar.close().intValueExact());
            assertNull(bar.knownAt());
            var later = Instant.now();
            var amended = new HistoricalArchiveRecord(bar.schemaVersion(),UUID.randomUUID(),ref.toString(),"KITE",
                TOKEN,bar.exchange(),bar.segment(),bar.tradingSymbol(),interval.name(),START,START.plusSeconds(60),
                bar.open(),bar.high(),bar.low(),BigDecimal.valueOf(105),5000,0L,
                UUID.randomUUID(),UUID.randomUUID(),later.plusMillis(50),bar.sourceSystem(),1,later);
            var id = HistoricalArchiveRecord.computeLogicalEventId(ref.toString(),"KITE",interval.name(),START,bar.sourceSystem(),1);
            f.outbox.insertPending(amended);
            f.outbox.insertPending(amended);
            var rows = f.db.queryForList("SELECT payload::text FROM historical_archive_outbox ORDER BY revision",String.class);
            assertEquals(2,rows.size());
            var original = codec.readValue(rows.getFirst(),HistoricalArchiveRecord.class);
            var revision = codec.readValue(rows.getLast(),HistoricalArchiveRecord.class);
            assertEquals(102,original.close().intValueExact());
            assertEquals(105,revision.close().intValueExact());
            assertEquals(later,revision.knownAt());
            assertEquals(1,revision.archiveSequence());
            assertEquals(102,charts.fixed(TOKEN,ref,interval,START,false,old.event()).kite().original().close().intValueExact());
            assertEquals("UNRELATED_REVISION",charts.fixed(TOKEN,ref,interval,START,false,id).status());
            assertEquals(old.event(),charts.fixed(TOKEN,ref,interval,START,false,null).selectedEvent());
            var changed = new HistoricalCandleRecord(TOKEN,START,START.plusSeconds(60),interval,
                bar.open(),bar.high(),bar.low(),BigDecimal.valueOf(105),5000,0L,"KITE");
            var failure = assertThrows(IllegalStateException.class,()->f.publisher.publishCandleOrThrow(changed,JOB,CHUNK));
            assertTrue(failure.getMessage().contains("Archive financial or identity conflict"));
            assertEquals("CONFLICT",charts.fixed(TOKEN,ref,interval,START,false,old.event()).status());
            assertEquals(1, f.db.queryForObject("SELECT count(*) FROM historical_archive_conflict",Integer.class));
            var revisionEvidence = charts.evidence(TOKEN,ProviderName.KITE,ref,interval,START,1,null);
            assertEquals("RETAINED_REVISION",revisionEvidence.status());
            assertEquals(id,revisionEvidence.candidateEvent());
            assertNull(revisionEvidence.detectedAt());
            assertFalse(revisionEvidence.analyticsEligible());
            assertEquals(later,revisionEvidence.candidate().knownAt());
            assertEquals(105,revisionEvidence.candidate().close().intValueExact());

            var quarantine = charts.evidence(TOKEN,ProviderName.KITE,ref,interval,START,0,null);
            assertEquals("QUARANTINED_CONFLICT",quarantine.status());
            assertEquals(old.event(),quarantine.originalEvent());
            assertNotNull(quarantine.conflictId());
            assertEquals(f.db.queryForObject("SELECT detected_at FROM historical_archive_conflict",
                    Timestamp.class).toInstant(),quarantine.detectedAt());
            assertEquals(102,quarantine.original().close().intValueExact());
            assertEquals(105,quarantine.candidate().close().intValueExact());
            assertNull(quarantine.candidate().knownAt());
            assertFalse(quarantine.analyticsEligible());
            assertEquals(quarantine,charts.evidence(TOKEN,ProviderName.KITE,ref,interval,START,0,quarantine.conflictId()));
            assertNull(charts.evidence(TOKEN,ProviderName.DHAN,ref,interval,START,0,quarantine.conflictId()).candidate());
            assertNull(charts.evidence(TOKEN+1,ProviderName.KITE,ref,interval,START,0,quarantine.conflictId()).original());
            assertNull(charts.evidence(TOKEN,ProviderName.KITE,ref,interval,START,0,quarantine.conflictId()+1).candidate());
            assertEquals("CONFLICT",charts.fixed(TOKEN,ref,interval,START,false,null).status());
            assertEquals(2,f.db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
        }
    }

}
