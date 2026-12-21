package com.marketdata.candle.correction;

import com.marketdata.candle.model.CandleKey;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.correction.outbox.JdbcCandleCorrectionOutboxRepository;
import com.marketdata.candle.correction.outbox.CandleCorrectionEvidenceController;
import com.marketdata.calendar.controller.VerifiedSessionController;
import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.candle.repository.JdbcCandleRepository;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.awaitility.Awaitility.await;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

class CandleCorrectionEnginePostgresTest {

    private static EmbeddedPostgres postgres;

    private JdbcTemplate jdbc;
    private CandleRepository repository;
    private CandleCorrectionEngine transactionalEngine;
    private CandleIntegrityValidator validator;
    private ApplicationEventPublisher eventPublisher;
    private final ObjectMapper wire = new ObjectMapper().findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @BeforeAll
    static void startPostgres() throws java.io.IOException {
        postgres = EmbeddedPostgres.builder().start();
        new JdbcTemplate(postgres.getPostgresDatabase()).execute(java.nio.file.Files.readString(
                java.nio.file.Path.of("src/main/resources/db/migration/V25__candle_correction_outbox.sql")));
        new JdbcTemplate(postgres.getPostgresDatabase()).execute(java.nio.file.Files.readString(
                java.nio.file.Path.of("src/main/resources/db/migration/V44__verified_trading_session_evidence.sql")));
        new JdbcTemplate(postgres.getPostgresDatabase()).execute(java.nio.file.Files.readString(
                java.nio.file.Path.of("src/main/resources/db/migration/V46__verified_index_contract_expiry_cutoff.sql")));
    }

    @AfterAll
    static void stopPostgres() throws java.io.IOException {
        if (postgres != null) {
            postgres.close();
        }
    }

    @BeforeEach
    void setUp() {
        DataSource dataSource = postgres.getPostgresDatabase();
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS market_candles_1m (
                    bucket TIMESTAMPTZ NOT NULL,
                    instrument_token BIGINT NOT NULL,
                    timeframe TEXT NOT NULL,
                    open_price NUMERIC NOT NULL,
                    high_price NUMERIC NOT NULL,
                    low_price NUMERIC NOT NULL,
                    close_price NUMERIC NOT NULL,
                    volume BIGINT NOT NULL,
                    open_interest BIGINT,
                    tick_count INTEGER NOT NULL,
                    is_closed BOOLEAN NOT NULL,
                    is_synthetic BOOLEAN NOT NULL,
                    data_source TEXT,
                    source_provider TEXT,
                    source_updated_at TIMESTAMPTZ,
                    canonical_instrument_id UUID,
                    correction_sequence INT NOT NULL DEFAULT 0,
                    PRIMARY KEY (bucket, instrument_token, timeframe)
                )
                """);
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS candle_corrections (
                    id UUID PRIMARY KEY,
                    instrument_token BIGINT NOT NULL,
                    bucket_start TIMESTAMPTZ NOT NULL,
                    timeframe TEXT NOT NULL,
                    old_close NUMERIC NOT NULL,
                    new_close NUMERIC NOT NULL,
                    reason TEXT NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL
                )
                """);
        jdbc.execute("TRUNCATE candle_corrections, market_candles_1m, candle_correction_outbox");
        jdbc.update("""
                INSERT INTO market_candles_1m (
                    bucket, instrument_token, timeframe, open_price, high_price, low_price,
                    close_price, volume, open_interest, tick_count, is_closed, is_synthetic
                ) VALUES (?, ?, ?, 10, 10, 10, 10, 100, 15, 10, TRUE, FALSE)
                """, Timestamp.from(Instant.parse("2026-11-11T06:59:00Z")),
                501L, TimeFrame.ONE_MINUTE.getCode());

        com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver canonicalIdResolver =
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver.class);
        repository = org.mockito.Mockito.spy(new JdbcCandleRepository(
                new NamedParameterJdbcTemplate(dataSource), canonicalIdResolver,
                new com.marketdata.instrument.canonical.LiveMarketDataProvider(),
                mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class)
        ));
        validator = mock(CandleIntegrityValidator.class);
        eventPublisher = mock(ApplicationEventPublisher.class);
        var outboxRepository = new JdbcCandleCorrectionOutboxRepository(new NamedParameterJdbcTemplate(dataSource), wire);
        CandleCorrectionEngine engine = new CandleCorrectionEngine(repository, validator, eventPublisher, outboxRepository);
        ProxyFactory proxyFactory = new ProxyFactory(engine);
        proxyFactory.setProxyTargetClass(true);
        proxyFactory.addAdvice(new TransactionInterceptor(
                new DataSourceTransactionManager(dataSource),
                new AnnotationTransactionAttributeSource()
        ));
        transactionalEngine = (CandleCorrectionEngine) proxyFactory.getProxy();
    }

    @Test
    void candleAuditAndOutboxRollbackAfterTheLastWrite() {
        Instant bucket = Instant.parse("2026-11-11T06:59:00Z");
        CandleKey key = new CandleKey(501, bucket, TimeFrame.ONE_MINUTE);
        NormalizedTick tick = NormalizedTick.withoutDepth(
                501, bucket.plusSeconds(30), new BigDecimal("11"),
                null, null, null, null, null, null,
                bucket.plusSeconds(30), TimestampSource.EXCHANGE_WIRE
        );
        doThrow(new IllegalStateException("injected failure after durable intent was written"))
                .when(eventPublisher).publishEvent(any(CandleCorrectionRecord.class));

        assertThrows(IllegalStateException.class, () -> transactionalEngine.handleLateArrivingTick(tick, key));

        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM candle_corrections", Integer.class));
        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM candle_correction_outbox", Integer.class));
        BigDecimal unchangedHigh = jdbc.queryForObject(
                "SELECT high_price FROM market_candles_1m WHERE instrument_token = 501", BigDecimal.class
        );
        assertEquals(0, unchangedHigh.compareTo(BigDecimal.TEN));
    }
    @Test
    void evidenceReturnsOnlyAnIdentityQualifiedContiguousCommittedPrefix() {
        Instant bucket = Instant.parse("2026-11-11T06:59:00Z");
        var canonical = UUID.randomUUID();
        jdbc.update("UPDATE market_candles_1m SET data_source='LIVE', canonical_instrument_id=?", canonical);
        var key = new CandleKey(501, bucket, TimeFrame.ONE_MINUTE);
        transactionalEngine.handleLateArrivingTick(tick(bucket, "12"), key).orElseThrow();
        transactionalEngine.handleLateArrivingTick(tick(bucket, "13"), key).orElseThrow();
        var repository = new JdbcCandleCorrectionOutboxRepository(
                new NamedParameterJdbcTemplate(postgres.getPostgresDatabase()), wire);
        var anchor = jdbc.queryForObject("""
                SELECT correction_id FROM candle_correction_outbox
                WHERE payload ->> 'correctionSequence' = '2'
                """, UUID.class);
        repository.markPublished(anchor);

        var api = new CandleCorrectionEvidenceController(jdbc, wire, new LiveMarketDataProvider());
        Instant known = Instant.now();
        var query = new CandleCorrectionEvidenceController.Request(canonical, ProviderName.KITE, 501L, TimeFrame.ONE_MINUTE,
                bucket, bucket.plusSeconds(60), 0, 2, anchor, known);
        var response = api.read(query);
        assertEquals("COMPLETE", response.status());
        assertEquals(2, response.revisions().size());
        assertEquals(1, response.revisions().getFirst().payload().path("correctionSequence").asInt());
        assertEquals(0, response.revisions().getFirst().payload().path("originalCandle").path("high").decimalValue().compareTo(BigDecimal.TEN));
        assertTrue(response.revisions().getLast().publishedAt() != null);
        assertEquals("UNAVAILABLE", api.read(new CandleCorrectionEvidenceController.Request(UUID.randomUUID(),
                ProviderName.KITE, 501L, TimeFrame.ONE_MINUTE, bucket, bucket.plusSeconds(60), 0, 2, anchor, known)).status());
        assertEquals("UNAVAILABLE", api.read(new CandleCorrectionEvidenceController.Request(canonical,
                ProviderName.KITE, 501L, TimeFrame.ONE_MINUTE, bucket, bucket.plusSeconds(60), 0, 2, anchor, bucket)).status());
        jdbc.update("""
                UPDATE candle_correction_outbox SET payload = payload - 'recoveryCanonicalId'
                WHERE payload ->> 'correctionSequence' = '1'
                """); // Simulates an older row without a persisted identity.
        assertEquals("UNAVAILABLE", api.read(query).status());
    }

    @Test
    void previousSessionRequiresObservedClosedDaysAndRetainsPriorRevision() {
        var calendar = new VerifiedSessionController(jdbc);
        var fri = LocalDate.parse("2026-08-07");
        var monday = fri.plusDays(3);
        var segment = MarketSegment.NSE_FNO;
        jdbc.update("TRUNCATE verified_trading_session_evidence");
        var fridayStart = fri.atTime(3, 45).toInstant(ZoneOffset.UTC);
        var mondayStart = monday.atTime(3, 45).toInstant(ZoneOffset.UTC);
        calendar.record(segment, List.of(
                new VerifiedSessionController.ImportDay(fri, VerifiedSessionController.Type.REGULAR,
                        fridayStart, fridayStart.plusSeconds(22500), "controlled evidence", null),
                new VerifiedSessionController.ImportDay(monday, VerifiedSessionController.Type.SPECIAL,
                        mondayStart, mondayStart.plusSeconds(3600), "controlled special session", null, mondayStart.plusSeconds(2700))));
        var unavailable = calendar.resolve(segment, monday, Instant.now(), 2);
        assertEquals("UNAVAILABLE", unavailable.status());
        calendar.record(segment, List.of(
                new VerifiedSessionController.ImportDay(fri.plusDays(1), VerifiedSessionController.Type.CLOSED,
                        null, null, "controlled closure", null),
                new VerifiedSessionController.ImportDay(fri.plusDays(2), VerifiedSessionController.Type.CLOSED,
                        null, null, "controlled closure", null)));
        var earlier = recordedCalendarCut();
        assertEquals("UNAVAILABLE", calendar.resolve(segment, monday, earlier.minusNanos(1_000), 2).status());
        var verified = calendar.resolve(segment, monday, earlier, 2);
        assertEquals("COMPLETE", verified.status());
        assertEquals(List.of(fri, monday), verified.sessions().stream().map(VerifiedSessionController.Day::date).toList());
        assertEquals(4, verified.coveredDays().size());
        assertEquals(mondayStart.plusSeconds(2700), verified.sessions().getLast().expiringIndexContractsEnd());
        calendar.record(segment, List.of(new VerifiedSessionController.ImportDay(monday, VerifiedSessionController.Type.SPECIAL,
                mondayStart, mondayStart.plusSeconds(1800), "controlled early closure revision", null)));
        var revisionCut = recordedCalendarCut();
        assertTrue(revisionCut.isAfter(earlier));
        var revised = calendar.resolve(segment, monday, revisionCut, 2);
        assertEquals(mondayStart.plusSeconds(1800), revised.sessions().getLast().end());
        assertEquals(verified.sessions(), calendar.resolve(segment, monday, earlier, 2).sessions());
        assertEquals("UNAVAILABLE", calendar.resolve(MarketSegment.NSE_EQUITY, monday, Instant.now(), 2).status());
    }

    private Instant recordedCalendarCut() {
        // PostgreSQL assigns recorded_at. Immediately sampling the JVM clock can predate the insert.
        var cut = jdbc.queryForObject("SELECT max(recorded_at) FROM verified_trading_session_evidence",
                Timestamp.class).toInstant();
        // resolve rejects future cuts. Also ensure the next revision can have a distinct database time.
        await().atMost(Duration.ofSeconds(10)).until(() -> !Instant.now().isBefore(cut)
                && Boolean.TRUE.equals(jdbc.queryForObject("SELECT clock_timestamp() > ?",
                        Boolean.class, Timestamp.from(cut))));
        return cut;
    }

    @Test
    void concurrentCorrectionsUseTheCommittedPredecessor() throws Exception {
        Instant bucket = Instant.parse("2026-11-11T06:59:00Z");
        CandleKey key = new CandleKey(501, bucket, TimeFrame.ONE_MINUTE);
        CountDownLatch firstRead = new CountDownLatch(1);
        CountDownLatch allowFirstWrite = new CountDownLatch(1);
        var first = new AtomicBoolean(true);
        doAnswer(invocation -> {
            if (first.getAndSet(false)) {
                firstRead.countDown();
                assertTrue(allowFirstWrite.await(15, TimeUnit.SECONDS));
            }
            return null;
        }).when(validator).validateOrThrow(any());

        try (var workers = Executors.newFixedThreadPool(2)) {
            var increase = workers.submit(() -> transactionalEngine.handleLateArrivingTick(tick(bucket, "12"), key));
            try {
                assertTrue(firstRead.await(10, TimeUnit.SECONDS));
                var decrease = workers.submit(() -> transactionalEngine.handleLateArrivingTick(tick(bucket, "8"), key));
                await().atMost(Duration.ofSeconds(10)).until(() -> jdbc.queryForObject("""
                        SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                            WHERE datname = current_database() AND pid <> pg_backend_pid()
                            AND wait_event_type = 'Lock' AND query LIKE '%market_candles_1m%')
                        """, Boolean.class));
                allowFirstWrite.countDown();
                var high = increase.get(10, TimeUnit.SECONDS).orElseThrow();
                var low = decrease.get(10, TimeUnit.SECONDS).orElseThrow();
                assertEquals(0, low.high().compareTo(high.high()));
                assertEquals(0, low.low().compareTo(new BigDecimal("8")));
                assertEquals(12, low.tickCount());

                assertEquals(2, jdbc.queryForObject("""
                        SELECT count(*) FROM candle_corrections c JOIN candle_correction_outbox o
                            ON o.correction_id = c.id AND o.status = 'PENDING'
                        """, Integer.class));
                var payloads = jdbc.queryForList("""
                        SELECT payload::text FROM candle_correction_outbox ORDER BY (payload->>'correctionSequence')::int
                        """, String.class);
                var predecessor = wire.readValue(payloads.getFirst(), CandleCorrectionRecord.class);
                var successor = wire.readValue(payloads.getLast(), CandleCorrectionRecord.class);
                assertEquals(1, predecessor.correctionSequence());
                assertEquals(2, successor.correctionSequence());
                assertEquals(0, predecessor.correctedCandle().high().compareTo(successor.originalCandle().high()));
                assertEquals(predecessor.correctedCandle().tickCount(), successor.originalCandle().tickCount());
            } finally {
                allowFirstWrite.countDown();
            }
        }
    }

    private static NormalizedTick tick(Instant bucket, String price) {
        return NormalizedTick.withoutDepth(501, bucket.plusSeconds(30), new BigDecimal(price), null, null,
                null, null, null, null, bucket.plusSeconds(30), TimestampSource.EXCHANGE_WIRE);
    }
}
