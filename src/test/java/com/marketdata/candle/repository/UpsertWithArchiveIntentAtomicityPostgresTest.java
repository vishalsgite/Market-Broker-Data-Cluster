package com.marketdata.candle.repository;

import com.marketdata.candle.metrics.CandleMetricsRecorder;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import com.marketdata.historical.archive.HistoricalArchiveOutboxDispatcher;
import com.marketdata.historical.archive.HistoricalArchiveOutboxRepository;
import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentStatus;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;

import javax.sql.DataSource;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * R1.10 real-Postgres evidence: {@link JdbcCandleRepository#upsertWithArchiveIntent} must
 * commit the closed candle's own row and its durable archival intent (the
 * {@code historical_archive_outbox} insert) as a single atomic unit. Uses the same
 * Docker-independent embedded-Postgres + real-Flyway-chain pattern as
 * {@code HistoricalArchiveOutboxPostgresTest}, plus the {@code ProxyFactory}/
 * {@code TransactionInterceptor} technique from {@code CandleCorrectionEnginePostgresTest} to
 * get genuine {@code @Transactional} semantics for a plain {@code new JdbcCandleRepository(...)}
 * instance called directly (no full Spring context required).
 */
class UpsertWithArchiveIntentAtomicityPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;

    private JdbcTemplate jdbc;

    @BeforeAll
    static void startPostgresAndMigrate() throws IOException {
        embeddedPostgres = EmbeddedPostgres.builder().start();
        dataSource = embeddedPostgres.getPostgresDatabase();

        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE historical_backfill_jobs (
                    job_id UUID NOT NULL PRIMARY KEY
                )
                """);
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE market_candles_1m (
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
                    PRIMARY KEY (bucket, instrument_token, timeframe)
                )
                """);
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE dataset_manifest_publications (
                    job_id UUID NOT NULL,
                    dataset_version INTEGER NOT NULL,
                    completeness_status VARCHAR(16) NOT NULL,
                    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (job_id, dataset_version, completeness_status)
                )
                """);

        // V41 (Batch 5, Task 2.8) FK-references canonical_instruments (created by V11, which
        // is skipped by this baseline like all pre-V19 migrations); stub matches V11's real
        // schema closely enough to satisfy the FK constraint.
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE canonical_instruments (
                    canonical_instrument_id UUID NOT NULL PRIMARY KEY,
                    instrument_class VARCHAR(16) NOT NULL,
                    underlying VARCHAR(64),
                    expiry_date DATE,
                    strike_price NUMERIC(18, 6),
                    option_type VARCHAR(2),
                    exchange VARCHAR(16) NOT NULL,
                    segment VARCHAR(16) NOT NULL,
                    lot_size INTEGER NOT NULL CONSTRAINT ck_canonical_lot_size CHECK (lot_size > 0),
                    tick_size NUMERIC(18, 6) NOT NULL CONSTRAINT ck_canonical_tick_size CHECK (tick_size > 0),
                    trading_symbol VARCHAR(64) NOT NULL,
                    status VARCHAR(16) NOT NULL
                )
                """);

        // V43 (Part 5, Prompt 5 of 5 / B3) ALTERs `archive_manifests` (created by V6, also
        // skipped by this baseline); stub matches V6's real schema closely enough to satisfy
        // that ALTER.
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE archive_manifests (
                    manifest_id UUID PRIMARY KEY,
                    trading_date DATE NOT NULL,
                    target_table VARCHAR(128) NOT NULL,
                    storage_uri TEXT NOT NULL,
                    record_count BIGINT NOT NULL DEFAULT 0,
                    compressed_size_bytes BIGINT NOT NULL DEFAULT 0,
                    checksum_sha256 VARCHAR(64) NOT NULL,
                    status VARCHAR(32) NOT NULL,
                    error_message TEXT,
                    started_at TIMESTAMPTZ NOT NULL,
                    completed_at TIMESTAMPTZ
                )
                """);

        com.marketdata.historical.coverage.CoverageSchemaFixture.install(dataSource);
        Flyway flyway = Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration")
                .baselineVersion("18")
                .baselineDescription("Pre-V19 schema not needed except the stubs above (now including archive_manifests)")
                .baselineOnMigrate(true)
                .load();
        com.marketdata.migration.MasterSchemaFixture.install(dataSource);
        flyway.baseline();
        flyway.migrate();
    }

    @AfterAll
    static void stopPostgres() throws IOException {
        if (embeddedPostgres != null) {
            embeddedPostgres.close();
        }
    }

    @BeforeEach
    void setUp() {
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("TRUNCATE TABLE market_candles_1m");
        jdbc.execute("TRUNCATE TABLE historical_archive_outbox");
    }

    private static CandleBar sampleCandle(long token, Instant bucketStart) {
        return new CandleBar(
                token, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("10"), new BigDecimal("11"), new BigDecimal("9"),
                new BigDecimal("10.5"), 100L, 15L, 10, true, false, bucketStart.plusSeconds(60)
        );
    }

    private JdbcCandleRepository buildRepositoryWithFailingArchivePublisher() {
        CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
        UUID canonicalId = UUID.randomUUID();
        when(mappingService.historicalCoverage(any(),org.mockito.ArgumentMatchers.anyLong(),any(),any()))
                .thenReturn(com.marketdata.instrument.canonical.MappingCoverageResult.fullyResolved(canonicalId));

        CanonicalInstrumentRepository canonicalInstrumentRepository = mock(CanonicalInstrumentRepository.class);
        CanonicalInstrument instrument = new CanonicalInstrument(
                canonicalId, InstrumentClass.EQUITY, "RELIANCE", null, null, null,
                "NSE", "EQ", 1, new BigDecimal("0.05"), "RELIANCE",
                CanonicalInstrumentStatus.ACTIVE, LocalDate.now(), null, Instant.now(), Instant.now()
        );
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));

        // The DB-level failure: the outbox insert itself throws, exactly as it would on a
        // genuine serialization/constraint/connection failure -- never caught by
        // publishNormalLiveCandleOrThrow, so it propagates into the enclosing transaction.
        HistoricalArchiveOutboxRepository failingOutbox = mock(HistoricalArchiveOutboxRepository.class);
        doThrow(new RuntimeException("injected durable-archival-intent failure"))
                .when(failingOutbox).insertPending(any());

        HistoricalArchiveOutboxDispatcher dispatcher = mock(HistoricalArchiveOutboxDispatcher.class);

        HistoricalArchiveEventPublisher archivePublisher = new HistoricalArchiveEventPublisher(
                mappingService, canonicalInstrumentRepository, new LiveMarketDataProvider(),
                failingOutbox, dispatcher
        );

        return new JdbcCandleRepository(
                new NamedParameterJdbcTemplate(dataSource),
                mapped(canonicalId),
                new LiveMarketDataProvider(),
                mock(CandleMetricsRecorder.class),
                null,
                archivePublisher
        );
    }

    private CandleRepository transactional(JdbcCandleRepository target) {
        ProxyFactory proxyFactory = new ProxyFactory(target);
        proxyFactory.setProxyTargetClass(true);
        proxyFactory.addAdvice(new TransactionInterceptor(
                new DataSourceTransactionManager(dataSource),
                new AnnotationTransactionAttributeSource()
        ));
        return (CandleRepository) proxyFactory.getProxy();
    }

    @Test
    void archivalIntentFailureRollsBackTheCandleRowTooWhenSharingOneTransaction() {
        JdbcCandleRepository target = buildRepositoryWithFailingArchivePublisher();
        CandleRepository proxy = transactional(target);
        long token = 501L;
        Instant bucketStart = Instant.parse("2026-11-11T06:59:00Z");
        CandleBar candle = sampleCandle(token, bucketStart);

        assertThrows(RuntimeException.class, () -> proxy.upsertWithArchiveIntent(candle));

        Integer candleRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM market_candles_1m WHERE instrument_token = ?", Integer.class, token);
        assertEquals(0, candleRows,
                "a failure recording durable archival intent must roll back the candle write too "
                        + "-- otherwise a successfully-persisted candle could be silently lost from "
                        + "the archival pipeline forever");

        Integer outboxRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM historical_archive_outbox", Integer.class);
        assertEquals(0, outboxRows, "no archival-intent row must survive a rolled-back transaction");
    }

    @Test
    void successfulArchivalIntentCommitsBothTheCandleAndTheOutboxRowTogether() {
        CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
        UUID canonicalId = UUID.randomUUID();
        when(mappingService.historicalCoverage(any(),org.mockito.ArgumentMatchers.anyLong(),any(),any()))
                .thenReturn(com.marketdata.instrument.canonical.MappingCoverageResult.fullyResolved(canonicalId));
        CanonicalInstrumentRepository canonicalInstrumentRepository = mock(CanonicalInstrumentRepository.class);
        CanonicalInstrument instrument = new CanonicalInstrument(
                canonicalId, InstrumentClass.EQUITY, "RELIANCE", null, null, null,
                "NSE", "EQ", 1, new BigDecimal("0.05"), "RELIANCE",
                CanonicalInstrumentStatus.ACTIVE, LocalDate.now(), null, Instant.now(), Instant.now()
        );
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));

        HistoricalArchiveOutboxDispatcher dispatcher = mock(HistoricalArchiveOutboxDispatcher.class);
        HistoricalArchiveEventPublisher archivePublisher = new HistoricalArchiveEventPublisher(
                mappingService, canonicalInstrumentRepository, new LiveMarketDataProvider(),
                new com.marketdata.historical.archive.JdbcHistoricalArchiveOutboxRepository(
                        new NamedParameterJdbcTemplate(dataSource), jacksonWithJavaTime()),
                dispatcher
        );

        JdbcCandleRepository target = new JdbcCandleRepository(
                new NamedParameterJdbcTemplate(dataSource),
                mapped(canonicalId),
                new LiveMarketDataProvider(),
                mock(CandleMetricsRecorder.class),
                null,
                archivePublisher
        );
        CandleRepository proxy = transactional(target);
        long token = 502L;
        Instant bucketStart = Instant.parse("2026-11-11T07:00:00Z");
        CandleBar candle = sampleCandle(token, bucketStart);

        var rollback = new org.springframework.transaction.support.TransactionTemplate(
                new DataSourceTransactionManager(dataSource));
        rollback.executeWithoutResult(transaction -> {
            proxy.upsertWithArchiveIntent(candle);
            transaction.setRollbackOnly();
        });
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM historical_archive_outbox", Integer.class));
        org.mockito.Mockito.verifyNoInteractions(dispatcher);

        proxy.upsertWithArchiveIntent(candle);

        Integer candleRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM market_candles_1m WHERE instrument_token = ?", Integer.class, token);
        assertEquals(1, candleRows, "successful persistence must produce the candle row");
        assertEquals(canonicalId,jdbc.queryForObject("SELECT canonical_instrument_id FROM market_candles_1m",UUID.class));
        assertEquals(canonicalId,jdbc.queryForObject("SELECT canonical_instrument_id FROM historical_archive_outbox",UUID.class));

        Integer outboxRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM historical_archive_outbox", Integer.class);
        assertEquals(1, outboxRows, "successful persistence must also produce a durable archival-intent row");
    }

    private static com.fasterxml.jackson.databind.ObjectMapper jacksonWithJavaTime() {
        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        mapper.registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule());
        return mapper;
    }

    private static CanonicalInstrumentIdResolver mapped(UUID id) {
        var resolver = mock(CanonicalInstrumentIdResolver.class);
        when(resolver.resolve(any(),org.mockito.ArgumentMatchers.anyLong()))
                .thenReturn(java.util.Optional.ofNullable(id).map(UUID::toString));
        return resolver;
    }

    @Test
    void changingIdentityBetweenSqlAndArchiveForcesRollback() {
        UUID other = UUID.randomUUID();
        var mappings = mock(CanonicalInstrumentMappingService.class);
        when(mappings.historicalCoverage(any(),org.mockito.ArgumentMatchers.anyLong(),any(),any()))
                .thenReturn(com.marketdata.instrument.canonical.MappingCoverageResult.fullyResolved(other));
        var outbox = mock(HistoricalArchiveOutboxRepository.class);
        var archive = new HistoricalArchiveEventPublisher(mappings,mock(CanonicalInstrumentRepository.class),
                new LiveMarketDataProvider(),outbox,mock(HistoricalArchiveOutboxDispatcher.class));
        for (var id : new UUID[]{null, UUID.randomUUID()}) {
            var repo = transactional(new JdbcCandleRepository(new NamedParameterJdbcTemplate(dataSource),mapped(id),
                    new LiveMarketDataProvider(),mock(CandleMetricsRecorder.class),null,archive));
            assertThrows(IllegalStateException.class,() -> repo.upsertWithArchiveIntent(
                    sampleCandle(50001L,Instant.parse("2026-11-11T04:30:00Z"))));
            assertEquals(0,jdbc.queryForObject("SELECT count(*) FROM market_candles_1m",Integer.class));
        }
        org.mockito.Mockito.verifyNoInteractions(outbox);
        System.out.println("A2 PIN MISSING_ROLLBACK,MISMATCH_ROLLBACK");
    }
}
