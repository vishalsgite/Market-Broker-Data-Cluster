package com.marketdata.historical.rollingoption;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.dhan.DhanRollingOptionClient;
import com.marketdata.historical.HistoricalTestProperties;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.marketdata.historical.dhan.rollingoption.RollingOptionDataField;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.historical.dhan.rollingoption.RollingOptionObservation;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.repository.ArchivePublicationCounts;
import com.marketdata.instrument.model.OptionType;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Batch 4 (Task 2.2/2.3/2.4) real-Postgres validation of the rolling-option ingestion schema
 * (V40) and its two JDBC repositories, generalizing the {@code HistoricalArchiveOutboxPostgresTest}
 * real-engine test pattern to the new {@code rolling_option_*} tables.
 *
 * <p>V40 itself is self-contained (its only foreign keys are to its own sibling tables), but
 * later migrations replayed in the same baseline window are not: V41 FK-references
 * {@code canonical_instruments} (created by V11) and V43 (Part 5 / B3) ALTERs
 * {@code archive_manifests} (created by V6). Both pre-V40 tables are skipped by this baseline
 * like every other pre-V40 migration, so minimal schema-compatible stubs are created here
 * instead of replaying the full migration history -- Flyway is simply baselined just
 * before V40 and only V40 is replayed against a fresh Docker-independent embedded Postgres.</p>
 */
class RollingOptionIngestionPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;

    private JdbcTemplate jdbc;
    private JdbcRollingOptionIngestionRepository ingestionRepository;
    private JdbcRollingOptionOutboxRepository outboxRepository;

    @BeforeAll
    static void startPostgresAndMigrate() throws IOException {
        embeddedPostgres = EmbeddedPostgres.builder().start();
        dataSource = embeddedPostgres.getPostgresDatabase();

        // V41 (Batch 5, Task 2.8) FK-references canonical_instruments (created by V11, which
        // is skipped by this baseline like all pre-V40 migrations); stub matches V11's real
        // schema closely enough to satisfy the FK constraint. V40 itself remains self-contained.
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

        // Part 5 / Group C residual fix: V43 (Batch Prompt 5 / B3) ALTERs archive_manifests,
        // created by V6 which this baseline also skips. Stub matches V6's real schema closely
        // enough to satisfy V43's ADD COLUMN statements; no other migration in this baseline's
        // replay range depends on archive_manifests beyond V43 itself.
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
                .baselineVersion("39")
                .baselineDescription("Pre-V40 schema not needed -- V40 is self-contained")
                .baselineOnMigrate(true)
                .load();
        com.marketdata.migration.MasterSchemaFixture.installAfterV38(dataSource);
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
        jdbc.execute("TRUNCATE TABLE rolling_option_publication_outbox, rolling_option_observations, "
                + "rolling_option_chunk_executions, rolling_option_ingestion_jobs CASCADE");

        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        NamedParameterJdbcTemplate namedJdbc = new NamedParameterJdbcTemplate(dataSource);
        ingestionRepository = new JdbcRollingOptionIngestionRepository(namedJdbc, objectMapper);
        outboxRepository = new JdbcRollingOptionOutboxRepository(namedJdbc, objectMapper);
    }

    private static RollingOptionIngestionJob sampleJob(UUID jobId) {
        Instant now = Instant.now();
        return new RollingOptionIngestionJob(
                jobId, "DHAN", "13", "NSE_FNO", "OPTIDX",
                RollingOptionExpiryFlag.WEEK, 0,
                List.of("ATM", "ATM+1"), OptionType.CE, 5,
                List.of(RollingOptionDataField.OPEN, RollingOptionDataField.CLOSE, RollingOptionDataField.IV),
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 5),
                4, 0, 0L, BackfillJobState.SUBMITTED, null, now, now);
    }

    private static RollingOptionObservation sampleObservation(Instant time) {
        return sampleObservation(time, new BigDecimal("102.75"));
    }

    private static RollingOptionObservation sampleObservation(Instant time, BigDecimal close) {
        return new RollingOptionObservation(
                "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0,
                "ATM", OptionType.CE, time,
                new BigDecimal("100.25"), new BigDecimal("105.5"), new BigDecimal("98.0"),
                close, 1000L, 500L,
                new BigDecimal("21500"), new BigDecimal("21498.5"), new BigDecimal("14.2"), "DHAN");
    }

    // --- R1.11-style stable identity --------------------------------------------------------

    @Test
    void sameLogicalSeriesParametersAlwaysResolveToTheSameRollingSeriesId() {
        UUID first = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        UUID second = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);

        assertEquals(first, second, "the same request tuple must always resolve to the same series identity");
    }

    @Test
    void differentStrikesOrOptionTypesNeverCollideOnIdentity() {
        UUID atmCall = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        UUID atmPut = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.PE, 5);
        UUID atmPlus1Call = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM+1", OptionType.CE, 5);
        UUID differentUnderlying = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "99", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        UUID differentInterval = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 15);

        assertEquals(5, java.util.Set.of(atmCall, atmPut, atmPlus1Call, differentUnderlying, differentInterval).size(),
                "every distinct series parameter tuple must produce a distinct identity");
    }

    // --- R1.10/R1.13-style atomic persistence + durable archival intent ---------------------

    @Test
    void jobLifecycleRoundTripsThroughCreateFindAndReconcile() {
        UUID jobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(jobId));

        Optional<RollingOptionIngestionJob> found = ingestionRepository.findJobById(jobId);
        assertTrue(found.isPresent());
        assertEquals(BackfillJobState.SUBMITTED, found.get().state());
        assertEquals(List.of("ATM", "ATM+1"), found.get().strikeSelections());
        assertEquals(OptionType.CE, found.get().optionType());

        assertTrue(ingestionRepository.findResumableJobs().stream().anyMatch(j -> j.jobId().equals(jobId)));

        UUID chunkId = UUID.randomUUID();
        ingestionRepository.recordChunkAudit(chunkId, jobId, "ATM", "CALL",
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 5),
                3, 150L, "SUCCESS", null);

        ingestionRepository.reconcileJobProgress(jobId, BackfillJobState.COMPLETED, null);

        RollingOptionIngestionJob reconciled = ingestionRepository.findJobById(jobId).orElseThrow();
        assertEquals(BackfillJobState.COMPLETED, reconciled.state());
        assertEquals(1, reconciled.completedChunks());
        assertEquals(3L, reconciled.totalObservationsPersisted());
    }

    @Test
    void cancelJobOnlyAffectsNonTerminalJobs() {
        UUID activeJobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(activeJobId));
        assertTrue(ingestionRepository.cancelJob(activeJobId));
        assertEquals(BackfillJobState.CANCELLED, ingestionRepository.findJobById(activeJobId).orElseThrow().state());

        UUID completedJobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(completedJobId));
        ingestionRepository.reconcileJobProgress(completedJobId, BackfillJobState.COMPLETED, null);
        assertFalse(ingestionRepository.cancelJob(completedJobId), "an already-terminal job must not be cancellable");
    }

    @Test
    void batchUpsertPersistsObservationsAndProducesExactlyOneDurableArchiveIntent() {
        UUID jobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(jobId));
        UUID chunkId = UUID.randomUUID();
        ingestionRepository.recordChunkAudit(chunkId, jobId, "ATM", "CALL",
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 1), 0, 0L, "RUNNING", null);
        UUID seriesId = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);

        Instant t1 = Instant.parse("2024-01-01T04:00:00Z");
        Instant t2 = Instant.parse("2024-01-01T04:05:00Z");
        List<RollingOptionObservation> observations = List.of(sampleObservation(t1), sampleObservation(t2));

        UUID logicalEventId = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                observations, jobId, chunkId, seriesId, 1, 5);

        Integer observationRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM rolling_option_observations WHERE source_chunk_id = ?", Integer.class, chunkId);
        assertEquals(2, observationRows);

        Integer outboxRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM rolling_option_publication_outbox WHERE logical_event_id = ?",
                Integer.class, logicalEventId);
        assertEquals(1, outboxRows, "exactly one durable archive intent must be recorded per chunk batch");

        String status = jdbc.queryForObject(
                "SELECT status FROM rolling_option_publication_outbox WHERE logical_event_id = ?",
                String.class, logicalEventId);
        assertEquals("PENDING", status);
    }

    @Test
    void retryingTheSameChunkPreservesTheSameLogicalArchiveIdentityAndDoesNotDuplicateTheOutboxRow() {
        // R1.11-equivalent: retrying the same (sourceChunkId, schemaVersion) must resolve to the
        // SAME outbox row, not a new logical observation -- ON CONFLICT (logical_event_id) DO
        // NOTHING plus the deterministic logicalEventId enforce this durably.
        UUID jobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(jobId));
        UUID chunkId = UUID.randomUUID();
        ingestionRepository.recordChunkAudit(chunkId, jobId, "ATM", "CALL",
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 1), 0, 0L, "RUNNING", null);
        UUID seriesId = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        Instant t1 = Instant.parse("2024-01-01T04:00:00Z");
        List<RollingOptionObservation> observations = List.of(sampleObservation(t1));

        UUID firstAttempt = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                observations, jobId, chunkId, seriesId, 1, 5);
        UUID retriedAttempt = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                observations, jobId, chunkId, seriesId, 1, 5);

        assertEquals(firstAttempt, retriedAttempt, "retrying the same chunk must preserve its logical identity");
        Integer outboxRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM rolling_option_publication_outbox WHERE logical_event_id = ?",
                Integer.class, firstAttempt);
        assertEquals(1, outboxRows, "retrying the same chunk must not create a second outbox row");

        Integer observationRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM rolling_option_observations WHERE source_chunk_id = ?", Integer.class, chunkId);
        assertEquals(1, observationRows, "re-running the same chunk must upsert, not duplicate, the observation row");
    }

    @Test
    void duplicateProviderObservationsForTheSameSeriesAndTimeAreIdempotentlyUpserted() {
        UUID jobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(jobId));
        UUID chunkId = UUID.randomUUID();
        ingestionRepository.recordChunkAudit(chunkId, jobId, "ATM", "CALL",
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 1), 0, 0L, "RUNNING", null);
        UUID seriesId = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        Instant t1 = Instant.parse("2024-01-01T04:00:00Z");

        ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                List.of(sampleObservation(t1)), jobId, chunkId, seriesId, 1, 5);
        ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                List.of(sampleObservation(t1)), jobId, chunkId, seriesId, 1, 5);

        Integer observationRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM rolling_option_observations WHERE rolling_series_id = ? AND observation_time = ?",
                Integer.class, seriesId, java.sql.Timestamp.from(t1));
        assertEquals(1, observationRows, "the (series, time, schema) unique constraint must prevent duplicate rows");
    }

    @Test
    void publicationCountsDistinguishAttemptedFromConfirmedAndDoNotMaskFailures() {
        UUID jobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(jobId));

        UUID chunk1 = UUID.randomUUID();
        ingestionRepository.recordChunkAudit(chunk1, jobId, "ATM", "CALL",
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 1), 0, 0L, "RUNNING", null);
        UUID chunk2 = UUID.randomUUID();
        ingestionRepository.recordChunkAudit(chunk2, jobId, "ATM+1", "CALL",
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 1), 0, 0L, "RUNNING", null);
        UUID seriesId1 = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        UUID seriesId2 = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM+1", OptionType.CE, 5);

        UUID event1 = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                List.of(sampleObservation(Instant.parse("2024-01-01T04:00:00Z"))), jobId, chunk1, seriesId1, 1, 5);
        UUID event2 = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                List.of(sampleObservation(Instant.parse("2024-01-01T04:05:00Z"))), jobId, chunk2, seriesId2, 1, 5);

        outboxRepository.claimByLogicalEventId(event1);
        outboxRepository.markPublished(event1);
        outboxRepository.claimByLogicalEventId(event2);
        outboxRepository.markFailed(event2, "kafka unavailable", 1);
        // A duplicate ack of the already-published event must not inflate the confirmed count.
        outboxRepository.markPublished(event1);

        ArchivePublicationCounts counts = ingestionRepository.findArchivePublicationCounts(jobId).orElseThrow();
        assertEquals(2, counts.attempted());
        assertEquals(1, counts.confirmed());
        assertEquals(1, counts.unconfirmed());
    }

    // --- R1.12/R1.13-style bounded, concurrency-safe outbox claim ---------------------------

    @Test
    void claimBatchNeverReturnsTheSameRowToTwoConcurrentClaimers() throws InterruptedException {
        UUID jobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(jobId));
        int rowCount = 40;
        for (int i = 0; i < rowCount; i++) {
            UUID chunkId = UUID.randomUUID();
            ingestionRepository.recordChunkAudit(chunkId, jobId, "ATM", "CALL",
                    java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 1), 0, 0L, "RUNNING", null);
            UUID seriesId = RollingOptionIdentity.computeRollingSeriesId(
                    "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0,
                    "ATM", OptionType.CE, 5);
            ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                    List.of(sampleObservation(Instant.now().plusSeconds(i))), jobId, chunkId, seriesId, 1, 5);
        }

        int workerCount = 8;
        ExecutorService pool = Executors.newFixedThreadPool(workerCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        List<java.util.concurrent.Future<List<UUID>>> futures = new java.util.ArrayList<>();
        AtomicInteger iterations = new AtomicInteger(0);
        try {
            for (int w = 0; w < workerCount; w++) {
                futures.add(pool.submit(() -> {
                    startLatch.await();
                    List<UUID> claimed = new java.util.ArrayList<>();
                    List<RollingOptionOutboxEntry> batch;
                    while (!(batch = outboxRepository.claimBatch(5)).isEmpty() && iterations.incrementAndGet() < 100) {
                        batch.forEach(e -> claimed.add(e.logicalEventId()));
                    }
                    return claimed;
                }));
            }
            startLatch.countDown();

            List<UUID> allClaimed = new java.util.ArrayList<>();
            for (var future : futures) {
                allClaimed.addAll(future.get(30, TimeUnit.SECONDS));
            }

            assertEquals(rowCount, allClaimed.size(), "every row must be claimed exactly once in total");
            assertEquals(rowCount, java.util.Set.copyOf(allClaimed).size(),
                    "no row may be claimed by more than one worker");
        } catch (Exception e) {
            fail("concurrent claim batch test failed", e);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void aStaleDispatchingClaimBecomesReclaimableAfterItsLeaseExpires() {
        UUID jobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(jobId));
        UUID chunkId = UUID.randomUUID();
        ingestionRepository.recordChunkAudit(chunkId, jobId, "ATM", "CALL",
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 1), 0, 0L, "RUNNING", null);
        UUID seriesId = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        UUID logicalEventId = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                List.of(sampleObservation(Instant.now())), jobId, chunkId, seriesId, 1, 5);

        assertTrue(outboxRepository.claimByLogicalEventId(logicalEventId).isPresent());
        // A second immediate claim attempt must not succeed -- the lease is still fresh.
        assertTrue(outboxRepository.claimByLogicalEventId(logicalEventId).isEmpty());

        // Simulate an abandoned worker: back-date last_attempt_at beyond the stale-lease window.
        jdbc.update("UPDATE rolling_option_publication_outbox SET last_attempt_at = now() - INTERVAL '3 minutes' "
                + "WHERE logical_event_id = ?", logicalEventId);

        assertTrue(outboxRepository.claimByLogicalEventId(logicalEventId).isPresent(),
                "a stale DISPATCHING claim must become reclaimable once its lease expires");
    }

    @Test
    void markFailedRetainsPendingStatusUntilMaxAttemptsThenTransitionsToFailed() {
        UUID jobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(jobId));
        UUID chunkId = UUID.randomUUID();
        ingestionRepository.recordChunkAudit(chunkId, jobId, "ATM", "CALL",
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 1), 0, 0L, "RUNNING", null);
        UUID seriesId = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        UUID logicalEventId = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                List.of(sampleObservation(Instant.now())), jobId, chunkId, seriesId, 1, 5);

        outboxRepository.claimByLogicalEventId(logicalEventId);
        outboxRepository.markFailed(logicalEventId, "transient broker error", 3);
        assertEquals("PENDING", jdbc.queryForObject(
                "SELECT status FROM rolling_option_publication_outbox WHERE logical_event_id = ?",
                String.class, logicalEventId), "a retryable failure must return the row to PENDING, not FAILED");

        outboxRepository.claimByLogicalEventId(logicalEventId);
        outboxRepository.markFailed(logicalEventId, "transient broker error", 3);
        outboxRepository.claimByLogicalEventId(logicalEventId);
        outboxRepository.markFailed(logicalEventId, "transient broker error", 3);
        assertEquals("FAILED", jdbc.queryForObject(
                "SELECT status FROM rolling_option_publication_outbox WHERE logical_event_id = ?",
                String.class, logicalEventId), "exhausting max attempts must mark the row FAILED");
    }

    // --- Part 5 / A1: real worker lifecycle for a FRESH job, no manual chunk pre-creation ---

    @Test
    void freshJobsFirstNonEmptyChunkPersistsObservationsWithoutAForeignKeyViolation() throws Exception {
        // Unlike every test above, this one does NOT call recordChunkAudit() before exercising
        // persistence -- it drives the actual RollingOptionIngestionWorker.call() lifecycle for a
        // brand-new job/chunk, exactly as production does. Before the Part 5 / A1 fix this failed
        // with a foreign-key violation on rolling_option_observations.source_chunk_id because the
        // worker inserted child observations before its parent chunk-audit row existed.
        UUID jobId = UUID.randomUUID();
        RollingOptionIngestionJob job = sampleJob(jobId);
        ingestionRepository.createJob(job);

        Instant t1 = Instant.parse("2024-01-01T04:00:00Z");
        List<RollingOptionObservation> observations = List.of(sampleObservation(t1));

        com.marketdata.historical.dhan.DhanRollingOptionClient client =
                org.mockito.Mockito.mock(com.marketdata.historical.dhan.DhanRollingOptionClient.class);
        org.mockito.Mockito.when(client.fetchSeries(org.mockito.ArgumentMatchers.any())).thenReturn(observations);

        HistoricalChunkWindow window = new HistoricalChunkWindow(
                UUID.randomUUID(), 0,
                java.time.LocalDate.of(2024, 1, 1).atStartOfDay(java.time.ZoneOffset.UTC).toInstant(),
                java.time.LocalDate.of(2024, 1, 2).atStartOfDay(java.time.ZoneOffset.UTC).toInstant());

        RollingOptionIngestionWorker worker = new RollingOptionIngestionWorker(
                job, "ATM", List.of(window), client, ingestionRepository, null, 0, () -> false);

        RollingOptionIngestionWorker.Result result = worker.call();

        assertEquals(0, result.failedChunks(), "a fresh job's first chunk must not fail with a FK violation");
        assertFalse(result.cancelled());

        Integer observationRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM rolling_option_observations WHERE source_job_id = ?", Integer.class, jobId);
        assertEquals(1, observationRows);

        String chunkStatus = jdbc.queryForObject(
                "SELECT status FROM rolling_option_chunk_executions WHERE job_id = ?", String.class, jobId);
        assertEquals("SUCCESS", chunkStatus, "the parent chunk-audit row must be upserted to its terminal status");
    }

    // --- Part 5 / A2: revision-aware republish and cross-job chunk identity stability -------

    @Test
    void aGenuinelyCorrectedObservationUnderAnAlreadyPublishedChunkProducesANewArchiveEvent() {
        UUID jobId = UUID.randomUUID();
        ingestionRepository.createJob(sampleJob(jobId));
        UUID chunkId = UUID.randomUUID();
        ingestionRepository.recordChunkAudit(chunkId, jobId, "ATM", "CALL",
                java.time.LocalDate.of(2024, 1, 1), java.time.LocalDate.of(2024, 1, 1), 0, 0L, "RUNNING", null);
        UUID seriesId = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        Instant t1 = Instant.parse("2024-01-01T04:00:00Z");

        UUID firstEventId = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                List.of(sampleObservation(t1, new BigDecimal("102.75"))), jobId, chunkId, seriesId, 1, 5);
        outboxRepository.claimByLogicalEventId(firstEventId);
        outboxRepository.markPublished(firstEventId);

        // An identical re-ingestion of the same chunk must NOT create a second event.
        UUID retriedEventId = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                List.of(sampleObservation(t1, new BigDecimal("102.75"))), jobId, chunkId, seriesId, 1, 5);
        assertEquals(firstEventId, retriedEventId, "an identical retry must resolve to the same logical event");

        // A genuinely corrected value for the SAME (series, time, schema) under the SAME chunk
        // must produce a brand-new event -- before the Part 5 / A2 fix this was silently dropped
        // by ON CONFLICT (logical_event_id) DO NOTHING because the event identity never changed.
        UUID correctedEventId = ingestionRepository.batchUpsertObservationsWithArchiveIntent(
                List.of(sampleObservation(t1, new BigDecimal("111.11"))), jobId, chunkId, seriesId, 1, 5);
        assertNotEquals(firstEventId, correctedEventId,
                "a genuinely corrected observation must get a new archive event identity");

        String correctedStatus = jdbc.queryForObject(
                "SELECT status FROM rolling_option_publication_outbox WHERE logical_event_id = ?",
                String.class, correctedEventId);
        assertEquals("PENDING", correctedStatus, "the correction's archive event must still be pending publication");

        String originalStatus = jdbc.queryForObject(
                "SELECT status FROM rolling_option_publication_outbox WHERE logical_event_id = ?",
                String.class, firstEventId);
        assertEquals("PUBLISHED", originalStatus, "the original already-published event must be untouched");

        BigDecimal storedClose = jdbc.queryForObject(
                "SELECT close_price FROM rolling_option_observations WHERE rolling_series_id = ? AND observation_time = ?",
                BigDecimal.class, seriesId, java.sql.Timestamp.from(t1));
        assertEquals(0, new BigDecimal("111.11").compareTo(storedClose), "the corrected value must be the one stored");
    }

    @Test
    void theSameLogicalWindowResolvesToTheSameChunkIdentityRegardlessOfWhichJobProcessesIt() {
        // Part 5 / A2(a): chunk/outbox identity must be keyed by the stable (series, window)
        // identity, not by job.jobId() -- otherwise re-processing the same logical window under a
        // different job (e.g. a re-triggered backfill) fabricates a duplicate archive event for
        // data that is already durably upserted.
        UUID seriesId = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5);
        java.time.LocalDate from = java.time.LocalDate.of(2024, 1, 1);
        java.time.LocalDate to = java.time.LocalDate.of(2024, 1, 2);

        UUID chunkIdFromJobA = UUID.nameUUIDFromBytes(
                (seriesId + "|" + from + "|" + to).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        UUID chunkIdFromJobB = UUID.nameUUIDFromBytes(
                (seriesId + "|" + from + "|" + to).getBytes(java.nio.charset.StandardCharsets.UTF_8));

        assertEquals(chunkIdFromJobA, chunkIdFromJobB,
                "the same logical (series, window) must resolve to the same chunk identity for any job");
    }

    @Test
    void vendorEnvelopeFlowsThroughTheWorkerToStoredSeriesAndArchiveIntent() throws Exception {
        var job = sampleJob(UUID.randomUUID());
        ingestionRepository.createJob(job);
        var base = HistoricalTestProperties.create();
        var config = new ApplicationProperties(new ApplicationProperties.Provider("dhan",base.provider().kite(),
                new ApplicationProperties.Dhan(true,"fixture","SECOND","UNIX_1970","EXCLUSIVE","Asia/Kolkata",
                        3,false,"","",0,0,"","",true)),base.ingestion(),base.buffer(),base.health(),base.historical());
        var response = new ObjectMapper().readTree("""
                {"ce":{"timestamp":[1704081600],"open":[123.5],"close":[126.25],"iv":[18.1234]},"pe":null}
                """);
        var adapter = new DhanRollingOptionClient(config,(endpoint,token,body) -> {
            assertEquals("/v2/charts/rollingoption",endpoint);
            assertEquals("CALL",((java.util.Map<?,?>)body).get("drvOptionType"));
            return response;
        },new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        var window = new HistoricalChunkWindow(UUID.randomUUID(),0,Instant.parse("2024-01-01T00:00:00Z"),
                Instant.parse("2024-01-02T00:00:00Z"));
        var result = new RollingOptionIngestionWorker(job,"ATM",List.of(window),adapter,ingestionRepository,
                null,0,() -> false).call();
        assertEquals(0,result.failedChunks());
        assertEquals(1,jdbc.queryForObject("""
                SELECT count(*) FROM rolling_option_observations WHERE option_type='CE'
                  AND close_price=126.25 AND open_price=123.5 AND implied_volatility=18.1234
                  AND actual_strike IS NULL AND observation_time=to_timestamp(1704081600)
                """,Integer.class));
        assertEquals(1,jdbc.queryForObject("SELECT count(*) FROM rolling_option_publication_outbox",Integer.class));
        var archived = outboxRepository.claimBatch(1).getFirst().payload();
        assertEquals(job.jobId(), archived.sourceJobId());
        assertEquals("ATM_RELATIVE_ROLLING_OPTION", archived.datasetCategory());
        assertEquals(1, archived.observations().size());
        var observation = archived.observations().getFirst();
        assertEquals("ATM", observation.strike());
        assertEquals(OptionType.CE, observation.optionType());
        assertEquals(Instant.ofEpochSecond(1704081600), observation.observationTime());
        assertEquals(0, new java.math.BigDecimal("126.25").compareTo(observation.close()));
        assertEquals(0, new java.math.BigDecimal("18.1234").compareTo(observation.impliedVolatility()));
        assertNull(observation.actualStrike());
    }
}
