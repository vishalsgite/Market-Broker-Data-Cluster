package com.marketdata.candle.correction.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.model.TimeFrame;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import javax.sql.DataSource;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Validates {@code candle_correction_outbox} (V25, rem-4.1) against a real Postgres engine:
 * insert-then-claim round-tripping (including JSONB payload fidelity), the
 * PENDING -&gt; DISPATCHING -&gt; PUBLISHED/FAILED lifecycle, idempotent re-insertion for the
 * same {@code correction_id} (ON CONFLICT DO NOTHING -- a correction is never published
 * twice merely because {@code CandleCorrectionEngine} is retried), and the FOR UPDATE SKIP
 * LOCKED claim semantics that let {@link JdbcCandleCorrectionOutboxRepository#claimById}
 * and {@link JdbcCandleCorrectionOutboxRepository#claimBatch} safely race against each
 * other without double-dispatching the same row.
 *
 * <p>Uses the Docker-independent real-Postgres-engine pattern established by
 * {@code DatasetProcessingFoundationPostgresTest}: {@code io.zonky.test:embedded-postgres}
 * plus the real Flyway migration files from classpath, baselined at V18 (same as that test)
 * with manual {@code historical_backfill_jobs} and {@code market_candles_1m} stubs for the
 * external FK/ALTER targets V20 and V24 need from the pre-Phase-5 schema. V25 itself has no FK
 * dependency on any pre-Phase-5 table, but Batch 5.3's {@code
 * V27__stale_partition_reprocessing_jobs.sql} added a hard FK to {@code dataset_processing_jobs}
 * (V20), so baselining directly at V24 (as this test originally did) is no longer sufficient
 * once V27 is on the classpath -- V19/V20 (and therefore V24's pre-existing stub dependency)
 * must actually run.</p>
 */
class CandleCorrectionOutboxPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;

    private JdbcTemplate jdbc;
    private JdbcCandleCorrectionOutboxRepository repository;

    @BeforeAll
    static void startPostgresAndMigrate() throws IOException {
        embeddedPostgres = EmbeddedPostgres.builder().start();
        dataSource = embeddedPostgres.getPostgresDatabase();

        // The one external FK target V20 needs from the pre-Phase-5 schema (same stub used by
        // DatasetProcessingFoundationPostgresTest).
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE historical_backfill_jobs (
                    job_id UUID NOT NULL PRIMARY KEY
                )
                """);

        // V24 ALTERs the pre-Phase-5 `market_candles_1m` hypertable (created in V1-V18, not run
        // against this TimescaleDB-less engine -- see class javadoc); a minimal structural stub
        // gives that ALTER a target, same convention as DatasetProcessingFoundationPostgresTest.
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE market_candles_1m (
                    bucket TIMESTAMPTZ NOT NULL,
                    instrument_token BIGINT NOT NULL,
                    timeframe TEXT NOT NULL
                )
                """);

        // V18 creates `dataset_manifest_publications`, baselined out of this run like the other
        // pre-V19 tables above; Part 1 residual remediation item 2's V35 ALTERs that table, so it
        // now also needs a minimal structural stub as an ALTER target.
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
                .baselineDescription("Pre-V19 schema stubbed (historical_backfill_jobs, market_candles_1m, dataset_manifest_publications, canonical_instruments, archive_manifests; see above)")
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
        jdbc.execute("TRUNCATE TABLE candle_correction_outbox");

        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        repository = new JdbcCandleCorrectionOutboxRepository(new NamedParameterJdbcTemplate(dataSource), objectMapper);
    }

    private static CandleCorrectionRecord sampleRecord(UUID correctionId) {
        Instant bucketStart = Instant.parse("2026-11-11T06:59:00Z");
        CandleBar old = new CandleBar(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("10"), new BigDecimal("10"), new BigDecimal("10"),
                new BigDecimal("10"), 100L, 15L, 10, true, false, bucketStart.plusSeconds(60)
        );
        CandleBar corrected = new CandleBar(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("10"), new BigDecimal("11"), new BigDecimal("10"),
                new BigDecimal("10"), 100L, 15L, 11, true, false, bucketStart.plusSeconds(60)
        );
        return new CandleCorrectionRecord(
                correctionId, 501, bucketStart, TimeFrame.ONE_MINUTE,
                old, corrected, "LATE_EXCHANGE_TICK_INSERTION", Instant.parse("2026-11-11T07:00:00Z"), 1
        );
    }

    @Test
    void insertThenClaimBatchRoundTripsThePayloadFaithfully() {
        UUID correctionId = UUID.randomUUID();
        CandleCorrectionRecord record = sampleRecord(correctionId);

        repository.insertPending(record);

        List<CandleCorrectionOutboxEntry> claimed = repository.claimBatch(10);

        assertEquals(1, claimed.size());
        assertEquals(correctionId, claimed.getFirst().correctionId());
        assertEquals(record, claimed.getFirst().payload());
        assertEquals(0, claimed.getFirst().attemptCount());
        assertEquals("DISPATCHING", jdbc.queryForObject(
                "SELECT status FROM candle_correction_outbox WHERE correction_id = ?", String.class, correctionId));
    }

    @Test
    void reinsertingTheSameCorrectionIdIsANoOp() {
        UUID correctionId = UUID.randomUUID();
        CandleCorrectionRecord record = sampleRecord(correctionId);

        repository.insertPending(record);
        repository.insertPending(record);

        assertEquals(1, countRows());
    }

    @Test
    void claimBatchNeverReturnsAnAlreadyDispatchingOrPublishedRow() {
        UUID correctionId = UUID.randomUUID();
        repository.insertPending(sampleRecord(correctionId));

        List<CandleCorrectionOutboxEntry> firstClaim = repository.claimBatch(10);
        assertEquals(1, firstClaim.size());

        // Already DISPATCHING: a second sweep must not re-claim it.
        assertTrue(repository.claimBatch(10).isEmpty());

        repository.markPublished(correctionId);

        // Terminal PUBLISHED: never claimed again, even after the status changes.
        assertTrue(repository.claimBatch(10).isEmpty());
    }

    @Test
    void claimByIdIsANoOpWhenRowIsNotPending() {
        UUID correctionId = UUID.randomUUID();
        repository.insertPending(sampleRecord(correctionId));
        repository.claimBatch(10); // moves it to DISPATCHING

        Optional<CandleCorrectionOutboxEntry> result = repository.claimById(correctionId);

        assertTrue(result.isEmpty());
    }

    @Test
    void markFailedRevertsToPendingUntilMaxAttemptsThenGoesTerminal() {
        UUID correctionId = UUID.randomUUID();
        repository.insertPending(sampleRecord(correctionId));
        repository.claimBatch(10);

        repository.markFailed(correctionId, "broker unavailable", 3);
        assertEquals("PENDING", statusOf(correctionId));
        assertEquals(1, attemptCountOf(correctionId));

        repository.claimBatch(10);
        repository.markFailed(correctionId, "broker unavailable", 3);
        assertEquals("PENDING", statusOf(correctionId));
        assertEquals(2, attemptCountOf(correctionId));

        repository.claimBatch(10);
        repository.markFailed(correctionId, "broker unavailable", 3);
        assertEquals("FAILED", statusOf(correctionId));
        assertEquals(3, attemptCountOf(correctionId));
    }

    @Test
    void markPublishedIsTerminalAndSetsPublishedAt() {
        UUID correctionId = UUID.randomUUID();
        repository.insertPending(sampleRecord(correctionId));
        repository.claimBatch(10);

        repository.markPublished(correctionId);

        assertEquals("PUBLISHED", statusOf(correctionId));
        Instant publishedAt = jdbc.queryForObject(
                "SELECT published_at FROM candle_correction_outbox WHERE correction_id = ?",
                java.sql.Timestamp.class, correctionId).toInstant();
        assertNotNull(publishedAt);
    }

    private int countRows() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM candle_correction_outbox", Integer.class);
    }

    private String statusOf(UUID correctionId) {
        return jdbc.queryForObject(
                "SELECT status FROM candle_correction_outbox WHERE correction_id = ?", String.class, correctionId);
    }

    private int attemptCountOf(UUID correctionId) {
        return jdbc.queryForObject(
                "SELECT attempt_count FROM candle_correction_outbox WHERE correction_id = ?", Integer.class, correctionId);
    }

    @Test void claimMustRetainTheRecordedProvider() throws Exception {
        UUID id=UUID.randomUUID();
        repository.insertPending(sampleRecord(id),UUID.randomUUID(),"KITE");
        var entry=repository.claimById(id).orElseThrow();
        var components=java.util.Arrays.stream(entry.getClass().getRecordComponents())
                .filter(c->c.getName().equals("provider")).findFirst();
        Object value=components.isEmpty()?null:components.get().getAccessor().invoke(entry);
        System.out.println("A2 PROVIDER "+value);
        assertEquals("KITE",value);
    }
}
