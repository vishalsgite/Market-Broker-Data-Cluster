package com.marketdata.candle.reconstruction;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.calendar.model.*;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.correction.outbox.JdbcCandleCorrectionOutboxRepository;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.reconstruction.CandleCoverageLedger.*;
import com.marketdata.candle.repository.JdbcCandleRepository;
import com.marketdata.candle.validator.DefaultCandleIntegrityValidator;
import com.marketdata.common.models.WireObservation;
import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import com.marketdata.historical.archive.*;
import com.marketdata.historical.controller.QualifiedCandleController;
import com.marketdata.instrument.canonical.*;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.observation.Delivery;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.entity.TickProvenance;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CandleCoverageTest {
    static final UUID OWNER = new UUID(10, 1);
    static final UUID MASTER = new UUID(11, 12);
    static final Instant OPEN = Instant.parse("2026-12-15T04:30:00Z");
    static final Instant FIRST = OPEN.plusSeconds(960);
    static final UUID GAP = new UUID(91, 17);
    static final int[] PRICES = {100,102,105,115,103,104};
    static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules();
    static JdbcTemplate db;
    static EmbeddedPostgres pg;
    static final TimeFrame MINUTE = TimeFrame.ONE_MINUTE;
    static final ProviderName KITE = ProviderName.KITE;
    static final MarketSegment SEGMENT = MarketSegment.NSE_FNO;
    CanonicalInstrumentMappingService mappings;
    CanonicalInstrumentRepository instruments;
    TradingCalendarService calendar;
    DataSourceTransactionManager manager;
    CandleCoverageLedger ledger;
    ArchiveRevisionHistory history;
    QualifiedCandleReader reader;

    static UUID id(int token) { return new UUID(88, token); }
    static Instant at(int minute) { return OPEN.plusSeconds(60L * minute); }

    @BeforeAll static void start() throws Exception {
        CommittedCandleReconstructionPostgresTest.startPostgres();
        pg = (EmbeddedPostgres) ReflectionTestUtils.getField(CommittedCandleReconstructionPostgresTest.class, "postgres");
        db = new JdbcTemplate(pg.getPostgresDatabase());
        for (String v : List.of("V38","V45","V50","V52","V54","V58","V59")) migrate(v);
        execution();
        db.update("UPDATE gateway_execution SET local_gap=true");
        migrate("V60");
        assertEquals(0, count("candle_coverage_evidence"));
        assertEquals(true, db.queryForObject("SELECT local_gap FROM gateway_execution", Boolean.class));
        System.out.println("D1 UPGRADE V59=1 gap=true V60=0 inferred=0");
    }

    static void migrate(String v) throws Exception {
        try (var files = Files.newDirectoryStream(Path.of("src/main/resources/db/migration"), v + "__*.sql")) {
            db.execute(Files.readString(files.iterator().next()));
        }
    }

    static void execution() {
        db.update("""
                INSERT INTO gateway_execution(generation,owner_id,acquired_at,fenced_at,fence_receipt,
                    disposition_receipt,local_gap) VALUES(1,?,'2026-12-15 03:00Z','2026-12-15 05:00Z',?,?,false)
                """, OWNER, new UUID(1,2), new UUID(1,3));
        db.update("UPDATE gateway_generation SET high_water=1");
    }

    @AfterAll static void stop() throws Exception { CommittedCandleReconstructionPostgresTest.stopPostgres(); }

    @BeforeEach void init() {
        db.execute("""
                TRUNCATE market_ticks, market_tick_deliveries, live_candle_rebuild, market_candles_1m,
                    candle_corrections, candle_correction_outbox, historical_archive_outbox,
                    historical_archive_origin, historical_archive_conflict, gateway_execution,
                    live_gateway_ownership, candle_coverage_evidence
                """);
        execution();
        manager = new DataSourceTransactionManager(db.getDataSource());
        ledger = new CandleCoverageLedger(db, JSON);
        history = new ArchiveRevisionHistory(db, JSON);
        calendar = mock(TradingCalendarService.class);
        when(calendar.getSessionWindow(any(), eq(SEGMENT))).thenReturn(window("09:15","15:30"));
        mappings = mock(CanonicalInstrumentMappingService.class);
        instruments = mock(CanonicalInstrumentRepository.class);
        for (int token : List.of(1,2)) {
            var key = id(token);
            when(mappings.historicalCoverage(eq(KITE), eq((long) token), any(), any()))
                    .thenReturn(MappingCoverageResult.fullyResolved(key));
            when(instruments.findById(key)).thenReturn(Optional.of(new CanonicalInstrument(
                    key, InstrumentClass.FUTURE, "NIFTY", LocalDate.of(2026,12,29), null, null,
                    "NFO", "NFO-FUT", 1, new BigDecimal("0.05"), "FIX" + token,
                    CanonicalInstrumentStatus.ACTIVE, null, null, OPEN, OPEN)));
        }
        reader = new QualifiedCandleReader(db, JSON, history, ledger, calendar, mappings);
    }

    static TradingSessionWindow window(String open, String close) {
        return new TradingSessionWindow(LocalDate.of(2026,12,15), SEGMENT, null, null, null,
                LocalTime.parse(open), LocalTime.parse(close), null, true);
    }

    // The independent expected roster does not read a committed tick, candle or archive row.
    static Input event(int token, int minute, int position) {
        var t = at(minute).plusSeconds(10L + position);
        return new Input(new Delivery("KITE", new UUID(44,token), 100L + 10L * minute + position, 0, 0),
                BigDecimal.valueOf(minute < 0 ? 99 : minute == 2 && position == 3 ? 117
                        : minute == 2 && position == 1 ? 97 : PRICES[position]),
                100L + 12L * minute + 2L * (position + 1), 500L + 6L * minute + position,
                t.plusNanos(123456789), t);
    }

    static TickEntity tick(int token, Input i) {
        var provenance = new TickProvenance(i.receipt(), i.exchange(), TimestampSource.EXCHANGE_WIRE,
                new WireObservation("KITE", MASTER, 0, null, i.delivery()));
        return new TickEntity(null, i.exchange(), i.receipt(), token, i.price(), 1, i.cumulative(),
                null, i.oi(), null, null, null, null, i.exchange(), null, null,
                id(token).toString(), "KITE", provenance);
    }

    static void persist(JdbcTemplate jdbc, List<TickEntity> ticks) {
        var named = new NamedParameterJdbcTemplate(jdbc);
        var beans = new StaticListableBeanFactory();
        beans.addBean("committedCandleStore", new CommittedCandleStore(named));
        var store = new JdbcTimescaleTickRepository(jdbc, named, JSON, beans.getBeanProvider(CommittedCandleStore.class));
        new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()))
                .executeWithoutResult(s -> store.batchInsertTicks(ticks));
    }

    void offer(int token, int minute, boolean omit) {
        var rows = new ArrayList<TickEntity>();
        if (minute == 0) rows.add(tick(token, event(token,-1,5)));
        for (int i=0; i<6; i++) if (!omit || i != 3) rows.add(tick(token, event(token,minute,i)));
        persist(db, rows);
    }

    void drain(int elapsed) {
        var named = new NamedParameterJdbcTemplate(db);
        var gateway = GatewayGenerationTest.gateway(db);
        gateway.initialize();
        var archive = new HistoricalArchiveEventPublisher(mappings, instruments, new LiveMarketDataProvider(),
                new JdbcHistoricalArchiveOutboxRepository(named, JSON), null);
        var worker = new CommittedCandleReconstruction(new CommittedCandleStore(named),
                new JdbcCandleRepository(named, null, null, null),
                new JdbcCandleCorrectionOutboxRepository(named, JSON), archive, new DefaultCandleIntegrityValidator(),
                new TimeFrameBucketResolver(), gateway, Clock.fixed(FIRST.plusSeconds(elapsed), ZoneOffset.UTC),
                manager, "5m", 64);
        for (int i=0; i<20 && worker.rebuildNext(); i++) { /* bounded drain */ }
        assertEquals(0, count("live_candle_rebuild"));
        try {
            var owner = db.queryForObject("SELECT owner_id FROM live_gateway_ownership", UUID.class);
            assertEquals(1, GatewayGenerationTest.fence(db,owner,gateway.generation()));
        } catch (Exception e) { throw new AssertionError(e); }
    }

    static int count(String table) { return db.queryForObject("SELECT count(*) FROM " + table, Integer.class); }

    Scope scope(int token, int minute) {
        return new Scope("KITE", id(token), (long) token, at(minute), at(minute + 1), OWNER);
    }

    void gap(int minute, Reason reason) {
        new TransactionTemplate(manager).executeWithoutResult(s -> ledger.gap(GAP, scope(1, minute), reason,
                event(1, minute, 3).delivery()));
    }

    void prove(int token, int minute, int revision, Set<UUID> resolved) {
        var key = "mbdc-committed-candle-v1/KITE/" + id(token) + "/" + token + "/" + at(minute) + "/1m/" + revision;
        var record = UUID.nameUUIDFromBytes(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var inventory = new Inventory(record, revision, MASTER, 100L + minute * 12L,
                IntStream.range(0,6).mapToObj(i -> event(token,minute,i)).toList(), resolved);
        var evidence = new UUID(token, 2000L + minute * 10L + revision);
        new TransactionTemplate(manager).executeWithoutResult(s ->
                ledger.attest(evidence, scope(token, minute), inventory));
        // A PostgreSQL clock_timestamp() can be ahead of the subsequent JVM read.
        // Synchronize the fixture before any assertions that use the JVM wall clock.
        Instant recorded = db.queryForObject(
                "select recorded_at from candle_coverage_evidence where evidence_id=?",
                java.sql.Timestamp.class, evidence).toInstant();
        org.awaitility.Awaitility.await().pollInterval(java.time.Duration.ofMillis(5))
                .atMost(java.time.Duration.ofSeconds(5)).until(() -> !Instant.now().isBefore(recorded));
    }

    QualifiedCandleReader.Decision query(int token, TimeFrame frame, Instant cut) {
        return new TransactionTemplate(manager).execute(s -> reader.at(id(token), KITE, frame, OPEN, cut));
    }

    void check(String scenario, int token, int high, int ticks, int revision, String status, boolean eligible) {
        var view = history.liveAt(id(token),"KITE","ONE_MINUTE",OPEN,FIRST.plusSeconds(60));
        var raw = view.value();
        assertEquals(ArchiveRevisionHistory.Status.AVAILABLE, view.status());
        assertFalse(view.eligibleForTrustedAnalytics());
        assertEquals(high, raw.high().intValueExact());
        assertEquals(100, raw.open().intValueExact());
        assertEquals(100, raw.low().intValueExact());
        assertEquals(104, raw.close().intValueExact());
        assertEquals(12, raw.volume());
        assertEquals(505L, raw.openInterest());
        assertEquals(revision, raw.archiveSequence());
        assertEquals(ticks, db.queryForObject("""
                SELECT tick_count FROM market_candles_1m WHERE instrument_token=? AND timeframe='1m' AND bucket=?
                """, Integer.class, token, java.sql.Timestamp.from(OPEN)));
        var cut = Instant.now();
        var result = query(token, MINUTE, cut);
        assertEquals(status, result.coverage().name());
        assertEquals(eligible, result.eligible());
        var http = new QualifiedCandleController(reader).query(id(token),KITE,MINUTE,OPEN,cut);
        assertEquals(eligible ? 200 : 409, http.getStatusCode().value());
        if (eligible) {
            var bar = result.eligibleCandle();
            assertEquals(115, bar.high().intValueExact());
            assertEquals(6, bar.tickCount());
            assertEquals(12, bar.volume());
            assertEquals(505L, bar.openInterest());
            assertFalse(query(token, MINUTE, result.evidenceAt().minusNanos(1)).eligible());
            assertTrue(query(token, MINUTE, result.evidenceAt()).eligible());
        } else assertNull(http.getBody().eligibleCandle());
        System.out.printf("D1 CASE %s token=%d ohlc=100/%d/100/104 count=%d volume=12 oi=505 revision=%d coverage=%s eligible=%s%n",
                scenario, token, high, ticks, revision, result.coverage(), result.eligible());
    }

    @Test void normalDuplicateAndMutatedInventory() {
        offer(1,0,false);
        offer(2,0,false);
        persist(db, List.of(tick(2,event(2,0,3))));
        drain(0);
        check("legacy",1,115,6,0,"UNKNOWN_PROVIDER",false);
        prove(1,0,0,Set.of());
        prove(1,0,0,Set.of());
        check("A",1,115,6,0,"COMPLETE_LOCAL",true);
        prove(2,0,0,Set.of());
        check("D",2,115,6,0,"COMPLETE_LOCAL",true);
        assertEquals(0,count("candle_corrections"));
        assertEquals(14,count("market_tick_deliveries"));
        assertThrows(org.springframework.dao.DataAccessException.class,
                () -> db.update("DELETE FROM candle_coverage_evidence"));
        assertThrows(IllegalStateException.class, () -> prove(1,0,0,Set.of(GAP)));
        db.update("UPDATE market_tick_deliveries SET last_price=101 WHERE delivery_id=?",event(1,0,0).delivery().key());
        check("mutated",1,115,6,0,"INVALID",false);
        check("G-independent",2,115,6,0,"COMPLETE_LOCAL",true);
        gap(0,Reason.MAPPING_MISSING);
        check("mapping",1,115,6,0,"MAPPING_MISSING",false);
    }

    @Test void refusedReconnectedAndReducedFidelity() {
        gap(0,Reason.ADMISSION_REFUSED);
        offer(1,0,true);
        offer(2,0,false);
        drain(0);
        check("B",1,105,5,0,"ADMISSION_REFUSED",false);
        prove(2,0,0,Set.of());
        check("G",2,115,6,0,"COMPLETE_LOCAL",true);
        // Later receipt, new gateway execution and valid new connection cannot repair minute zero.
        offer(1,1,false);
        drain(60);
        check("I",1,105,5,0,"ADMISSION_REFUSED",false);

        var r = history.liveAt(id(1),"KITE","ONE_MINUTE",OPEN,FIRST).value();
        var job = new UUID(88,99);
        var summary = new HistoricalArchiveRecord(2, job, id(1).toString(), "KITE", 1,
                "NFO","NFO-FUT","FIX1","MINUTE",OPEN,at(1),r.open(),BigDecimal.valueOf(115),
                r.low(),r.close(),12,505L,job,job,FIRST.plusSeconds(120),
                HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL,0,null);
        new JdbcHistoricalArchiveOutboxRepository(new NamedParameterJdbcTemplate(db),JSON).insertPending(summary);
        new TransactionTemplate(manager).executeWithoutResult(s -> ledger.gap(job, scope(1,0),
                Reason.REDUCED_RESOLUTION,null));
        assertEquals(1, db.queryForObject("SELECT count(*) FROM historical_archive_outbox WHERE source_job_id=?",Integer.class,job));
        check("J",1,105,5,0,"ADMISSION_REFUSED",false);
        assertThrows(IllegalStateException.class, () -> prove(1,0,0,Set.of(GAP,job)));
        check("missingDespiteClaim",1,105,5,0,"ADMISSION_REFUSED",false);
    }

    @Test void quarantineAndUnknownFrameRemainVisible() {
        offer(1,0,true);
        gap(0,Reason.QUARANTINED);
        drain(0);
        check("E",1,105,5,0,"QUARANTINED",false);
        init();
        for (int token : List.of(1,2)) offer(token,0,false);
        drain(0);
        for (int token : List.of(1,2)) prove(token,0,0,Set.of());
        new TransactionTemplate(manager).executeWithoutResult(s -> ledger.gap(GAP,
                new Scope("KITE", null,null,OPEN,at(1),OWNER),Reason.ADMISSION_REFUSED,null));
        for (int token : List.of(1,2)) check("H",token,115,6,0,"ADMISSION_REFUSED",false);
    }

    @Test void gatewayInterruptionSurvivesFencing() throws Exception {
        var gateway = GatewayGenerationTest.gateway(db);
        gateway.initialize();
        var owner = db.queryForObject("SELECT owner_id FROM live_gateway_ownership", UUID.class);
        gateway.coverageLost(Reason.TRANSPORT_INTERRUPTED);
        gateway.coverageLost(Reason.ADMISSION_REFUSED);
        gateway.checkRegistration();
        gateway.checkRegistration();
        assertEquals(1, GatewayGenerationTest.fence(db, owner, gateway.generation()));
        var next = GatewayGenerationTest.gateway(db);
        next.initialize();
        next.checkRegistration();
        assertEquals(List.of("ADMISSION_REFUSED","TRANSPORT_INTERRUPTED"),
                db.queryForList("SELECT reason FROM candle_coverage_evidence WHERE gateway_owner=? ORDER BY reason",
                        String.class,owner));
        assertEquals("UNRESOLVED",next.health().getDetails().get("marketCoverage"));
        System.out.println("D1 GATEWAY causes=2 samples=2 successor=UNRESOLVED");
    }

    public static class StopAfterCommit {
        public static void main(String[] args) {
            var ds = new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:" +
                    Integer.parseInt(args[0]) + "/postgres","postgres","");
            persist(new JdbcTemplate(ds),List.of(tick(1,event(1,0,3))));
            Runtime.getRuntime().halt(76);
        }
    }

    @Test void recoveredAfterCommitAndProcessInterruption(@org.junit.jupiter.api.io.TempDir Path dir) throws Exception {
        for (boolean crash : List.of(false,true)) {
            if (crash) init();
            gap(0,Reason.OBSERVATION_MISSING);
            offer(1,0,true);
            drain(0);
            check(crash ? "F-before" : "C-before",1,105,5,0,"OBSERVATION_MISSING",false);
            if (crash) {
                var cp = dir.resolve("cp");
                Files.writeString(cp, "-classpath \"" + System.getProperty("java.class.path").replace((char)92,'/') + "\"");
                var child = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                        "@"+cp, StopAfterCommit.class.getName(), String.valueOf(pg.getPort()))
                        .redirectErrorStream(true).redirectOutput(dir.resolve("child.log").toFile()).start();
                try {
                    assertTrue(child.waitFor(45,TimeUnit.SECONDS));
                    assertEquals(76,child.exitValue());
                } finally { if (child.isAlive()) child.destroyForcibly(); }
                ledger = new CandleCoverageLedger(db, JSON);
                reader = new QualifiedCandleReader(db, JSON, new ArchiveRevisionHistory(db,JSON),
                        ledger,calendar,mappings);
            } else persist(db,List.of(tick(1,event(1,0,3))));
            assertEquals(1,count("live_candle_rebuild"));
            persist(db,List.of(tick(1,event(1,0,3))));
            drain(60);
            check("replayOnly",1,115,6,1,"OBSERVATION_MISSING",false);
            prove(1,0,1,Set.of(GAP));
            check(crash ? "F" : "C",1,115,6,1,"RECOVERED_ORIGINAL",true);
            var cut = FIRST.plusSeconds(60);
            assertEquals(105,history.liveAt(id(1),"KITE","ONE_MINUTE",OPEN,cut.minusNanos(1)).value().high().intValueExact());
            assertEquals(115,history.liveAt(id(1),"KITE","ONE_MINUTE",OPEN,cut).value().high().intValueExact());
            assertFalse(query(1,MINUTE,cut).eligible());
            assertEquals(1,count("candle_corrections"));
            assertEquals(7,count("market_tick_deliveries"));
            System.out.printf("D1 LATE child=%d highBefore=105 highAt=115 corrections=1 rows=7%n",crash ? 76 : 0);
        }
    }

    @Test void rollupRequiresEveryMinute() {
        for (int minute=0; minute<5; minute++) if (minute != 2) offer(1,minute,false);
        drain(0);
        var frame = TimeFrame.FIVE_MINUTE;
        assertFalse(query(1,frame,Instant.now()).eligible());
        for (int m : List.of(0,1,3,4)) prove(1,m,0,Set.of());
        assertFalse(query(1,frame,Instant.now()).eligible());
        gap(2,Reason.OBSERVATION_MISSING);
        offer(1,2,true);
        drain(60);
        assertFalse(query(1,frame,Instant.now()).eligible());
        persist(db,List.of(tick(1,event(1,2,3))));
        drain(120);
        // Inserting minute two also corrects the following minute's cumulative baseline.
        prove(1,2,1,Set.of(GAP));
        assertFalse(query(1,frame,Instant.now()).eligible());
        prove(1,3,1,Set.of());
        var lastProof = db.queryForObject(
                "select max(recorded_at) from candle_coverage_evidence where inventory is not null",
                java.sql.Timestamp.class).toInstant();
        assertFalse(query(1,frame,lastProof.minusNanos(1)).eligible());
        var result = query(1,frame,Instant.now());
        assertEquals(result,query(1,frame,lastProof));
        assertTrue(result.eligible(),result.toString());
        var bar = result.eligibleCandle();
        assertEquals(30,bar.tickCount());
        assertEquals(117,bar.high().intValueExact());
        assertEquals(97,bar.low().intValueExact());
        assertEquals(60,bar.volume());
        assertEquals(529L,bar.openInterest());
        assertEquals(104,bar.close().intValueExact());
        persist(db,List.of(tick(1,event(1,2,3))));
        assertEquals(0,count("live_candle_rebuild"));
        assertEquals(result,query(1,frame,Instant.now()));
        assertFalse(reader.at(id(1),ProviderName.DHAN,frame,OPEN,Instant.now()).eligible());
        when(calendar.getSessionWindow(any(),eq(SEGMENT))).thenReturn(TradingSessionWindow.closed(
                LocalDate.of(2026,12,15),SEGMENT));
        assertFalse(query(1,frame,Instant.now()).eligible());
        System.out.println("D1 ROLLUP constituents=5 ticks=30 high=117 low=97 volume=60 oi=529");
    }

    @Test void sessionAuthorityIsSeparateFromRetainedWidth() {
        var session = window("09:15","15:30");
        var first = Instant.parse("2026-12-15T03:45:00Z");
        int full = 0;
        for (var frame : TimeFrame.values()) {
            if (frame == TimeFrame.ONE_DAY) continue;
            assertEquals(SessionBuckets.Alignment.FULL,SessionBuckets.check(session,frame,first));
            assertEquals(SessionBuckets.Alignment.MISALIGNED,SessionBuckets.check(session,frame,first.plusNanos(1)));
            full++;
        }
        assertEquals(SessionBuckets.Alignment.PARTIAL,SessionBuckets.check(session,TimeFrame.ONE_HOUR,
                first.plusSeconds(6*3600)));
        assertEquals(SessionBuckets.Alignment.OUTSIDE,SessionBuckets.check(session,MINUTE,first.plusSeconds(375*60)));
        assertEquals(SessionBuckets.Alignment.UNVERIFIED,SessionBuckets.check(session,TimeFrame.ONE_DAY,first));
        var special = window("18:00","19:00");
        assertEquals(SessionBuckets.Alignment.FULL,SessionBuckets.check(special,TimeFrame.ONE_HOUR,
                Instant.parse("2026-12-15T12:30:00Z")));
        for (var date : List.of("2026-12-19","2026-12-20","2026-12-25"))
            assertEquals(SessionBuckets.Alignment.CLOSED,SessionBuckets.check(
                    TradingSessionWindow.closed(LocalDate.parse(date),SEGMENT),MINUTE,Instant.parse(date+"T03:45:00Z")));
        System.out.println("D1 SESSION full="+full+" closed=3 special=1 hourTail=PARTIAL daily=UNVERIFIED");
    }

    @Test void preciselyScopedMappingAndSyntheticRowsCannotQualify() {
        offer(1,0,false);
        offer(2,0,false);
        drain(0);
        prove(1,0,0,Set.of());
        prove(2,0,0,Set.of());
        var actual = event(1,0,3);
        var gateway = mock(com.marketdata.connectivity.ownership.LiveGatewayOwnership.class);
        when(gateway.executionId()).thenReturn(OWNER);
        var reporter = new CaptureInterruption(ledger,gateway);
        var normalized = new com.marketdata.common.models.NormalizedTick(1, actual.receipt(), actual.price(),
                1, actual.cumulative(), null, actual.oi(), null, null, actual.exchange(), TimestampSource.EXCHANGE_WIRE,
                null, null, null, null, new WireObservation("KITE",MASTER,0,null,actual.delivery()));
        new TransactionTemplate(manager).executeWithoutResult(s -> {
            reporter.record(normalized, Reason.MAPPING_MISSING);
            reporter.record(normalized, Reason.MAPPING_MISSING);
        });
        assertEquals(3,count("candle_coverage_evidence"));
        assertEquals(actual.delivery().key(), db.queryForObject(
                "SELECT missing_delivery FROM candle_coverage_evidence WHERE canonical_id IS NULL",String.class));
        check("mappedGap",1,115,6,0,"MAPPING_MISSING",false);
        check("unaffected",2,115,6,0,"COMPLETE_LOCAL",true);
        db.update("UPDATE market_candles_1m SET is_synthetic=true WHERE instrument_token=2");
        assertFalse(query(2,MINUTE,Instant.now()).eligible());
        var unavailable = mock(CandleCoverageLedger.class);
        doThrow(new org.springframework.dao.DataAccessResourceFailureException("fixture"))
                .when(unavailable).gap(any(),any(),any(),any());
        new CaptureInterruption(unavailable,gateway).record(normalized,Reason.MAPPING_MISSING);
        verify(gateway).coverageLost(Reason.MAPPING_MISSING);
        System.out.println("D1 SCOPED retry=1 mapping=withheld unrelated=qualified synthetic=withheld outage=latched");
    }

    @Test void durableRefusalSurvivesPostgresRestart(@org.junit.jupiter.api.io.TempDir Path dir) throws Exception {
        var data = dir.resolve("db");
        for (int stage=0; stage<2; stage++) {
            try (var server = EmbeddedPostgres.builder().setDataDirectory(data).setCleanDataDirectory(false)
                    .setServerConfig("fsync","on").setServerConfig("synchronous_commit","on").start()) {
                var sql = new JdbcTemplate(server.getPostgresDatabase());
                var evidence = new CandleCoverageLedger(sql,JSON);
                if (stage == 0) {
                    for (var version : List.of("V45","V54","V60")) {
                        try (var files=Files.newDirectoryStream(Path.of("src/main/resources/db/migration"),version+"__*.sql")) {
                            sql.execute(Files.readString(files.iterator().next()));
                        }
                    }
                    sql.update("INSERT INTO gateway_execution(generation,owner_id) VALUES(1,?)", OWNER);
                    new TransactionTemplate(new DataSourceTransactionManager(sql.getDataSource()))
                            .executeWithoutResult(s -> evidence.gap(GAP,scope(1,0),Reason.ADMISSION_REFUSED,
                                    event(1,0,3).delivery()));
                }
                var entries = evidence.entries("KITE",id(1),1,OPEN,at(1),new UUID(1,1));
                assertEquals(1,entries.size());
                assertEquals(GAP,entries.getFirst().id());
                assertEquals(event(1,0,3).delivery().key(),entries.getFirst().missing());
                assertTrue(evidence.entries("KITE",id(1),1,at(1),at(2),new UUID(1,1)).isEmpty());
                System.out.printf("D1 REOPEN stage=%d exact=1 next=0%n",stage);
            }
        }
    }

    @Test void executionOnlyGapIsScopedToOverlappingOwnerWindows() {
        offer(1,0,false);
        drain(0);
        prove(1,0,0,Set.of());
        assertTrue(query(1,MINUTE,Instant.now()).eligible());
        new TransactionTemplate(manager).executeWithoutResult(s -> ledger.gap(GAP,
                new Scope(null,null,null,null,null,OWNER),Reason.TRANSPORT_INTERRUPTED,null));
        assertEquals(QualifiedCandleReader.Coverage.TRANSPORT_INTERRUPTED,
                query(1,MINUTE,Instant.now()).coverage());
        assertFalse(query(1,MINUTE,Instant.now()).eligible());
        assertTrue(ledger.entries("KITE",id(1),1,at(30),at(31),GAP).isEmpty());
        assertTrue(ledger.entries("KITE",id(1),1,at(-91),at(-90),GAP).isEmpty());
        System.out.println("D1 EXECUTION overlap=withheld before=0 after=0");
    }
}
