package com.marketdata.historical.archive;

import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.canonical.*;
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
}
