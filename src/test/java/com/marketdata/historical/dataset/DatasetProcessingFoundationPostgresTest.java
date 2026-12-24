package com.marketdata.historical.dataset;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Validates the real Postgres schema and transactional behavior of the Phase 5.1 Dataset
 * Processing Foundation (migrations {@code V19}-{@code V23}, plus {@code V26} for rem-4.5):
 * uniqueness constraints, idempotent job start/retry, lineage-before-completion, the
 * no-op-refresh rule (including the C2 schema-version axis), constituent dedup/supersede, the C1
 * revision-publish concurrency fix, and the H2 stale-partition generation/watermark mechanism
 * including durable, non-consecutive-redelivery-safe correction-event deduplication (rem-4.5).
 *
 * <h2>H3: Docker-independent execution</h2>
 * This test runs against a genuine PostgreSQL engine started in-process via
 * {@code io.zonky.test:embedded-postgres} (bundled native Postgres binaries, no Docker daemon
 * required) and applies the <b>actual</b> {@code V19}-{@code V26} Flyway migration files from
 * {@code src/main/resources/db/migration} — not hand-copied inline DDL.
 *
 * <p><b>Known, documented limitation:</b> {@code V1}-{@code V18} are <b>not</b> run against this
 * engine. {@code V1__initial_schema.sql} does {@code CREATE EXTENSION timescaledb} and
 * {@code SELECT create_hypertable(...)}, and {@code V2}/{@code V15} declare
 * {@code timescaledb.compress} table options — the embedded-postgres engine is a vanilla
 * PostgreSQL build without the TimescaleDB extension available, so it cannot execute those
 * scripts (this is also why the previous version of this test used hand-copied DDL instead of
 * real Flyway: the same constraint applies equally to a Testcontainers {@code postgres:16-alpine}
 * image, which also lacks TimescaleDB). Flyway is therefore configured with
 * {@code baselineVersion=18}, which marks {@code V1}-{@code V18} as already applied without
 * executing them, and {@code migrate()} then genuinely executes the real {@code V19}-{@code V24}
 * scripts from the classpath. The external foreign-key/column targets those scripts need from the
 * pre-V19 schema ({@code historical_backfill_jobs}, created in {@code V6}; {@code market_candles_1m},
 * created in {@code V1}) are created manually as minimal stubs (same convention the previous
 * inline-DDL version used) — this is the one remaining hand-authored DDL in this test, and it is
 * NOT part of the Phase 5.1/5.2 schema under test.
 *
 * <p>This means: V19-V24 constraints, indexes, and column definitions are verified against a real
 * Postgres engine exactly as Flyway would apply them in production. V1-V18 are not re-verified
 * here (they are unrelated to Phase 5.1/5.2 and already covered elsewhere -- see the separate,
 * Docker-dependent full-chain runtime verification recorded in
 * {@code docs/service-1-phase5/EXECUTION_TRACKER.md}); no claim is made about TimescaleDB-dependent
 * migration correctness from this test.
 *
 * <p>If a full {@code V1}-{@code V24} run against a TimescaleDB-capable engine is required (e.g.
 * to validate interaction with hypertable/compression DDL), use the Docker-enabled command:
 * {@code docker run --rm -e POSTGRES_PASSWORD=test -p 5432:5432 timescale/timescaledb:latest-pg16}
 * followed by {@code mvn -Dspring.datasource.url=jdbc:postgresql://localhost:5432/postgres ...}
 * or a Testcontainers image based on {@code timescale/timescaledb}.
 */
class DatasetProcessingFoundationPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;

    private JdbcTemplate jdbc;
    private TransactionTemplate transactionTemplate;
    private PlatformTransactionManager txManager;

    private JdbcResearchDatasetRepository datasetRepository;
    private JdbcDatasetProcessingJobRepository jobRepository;
    private JdbcResearchDatasetRevisionRepository revisionRepository;
    private JdbcResearchDatasetConstituentRepository constituentRepository;
    private JdbcStaleCandlePartitionRepository stalePartitionRepository;

    private ResearchDatasetService datasetService;
    private DatasetProcessingJobService jobService;
    private ResearchDatasetRevisionService revisionService;
    private StaleCandlePartitionService stalePartitionService;

    @BeforeAll
    static void startPostgresAndMigrate() throws IOException {
        embeddedPostgres = EmbeddedPostgres.builder().start();
        dataSource = embeddedPostgres.getPostgresDatabase();

        // The one external FK target V19-V23 need from the pre-Phase-5 schema (see class
        // javadoc for why V1-V18 are not run against this engine).
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE historical_backfill_jobs (
                    job_id UUID NOT NULL PRIMARY KEY
                )
                """);

        // Phase 5.2 (V24) added `correction_sequence` to the pre-Phase-5
        // `market_candles_1m` hypertable (created in V1-V18, not run against this
        // engine -- see class javadoc). A minimal structural stub is required so
        // V24's `ALTER TABLE market_candles_1m ADD COLUMN ...` has a target, same
        // convention as the `historical_backfill_jobs` stub above.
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
                .baselineDescription("Pre-Phase-5 schema represented by manual FK-target stubs "
                        + "(including archive_manifests); see DatasetProcessingFoundationPostgresTest javadoc")
                .baselineOnMigrate(true)
                .load();
        com.marketdata.migration.MasterSchemaFixture.install(dataSource);
        flyway.baseline();
        // Genuinely executes the real V19__research_datasets.sql .. V23__stale_candle_partitions.sql
        // files from src/main/resources/db/migration — not hand-copied DDL.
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
        // Reset all Phase 5.1 tables (and the FK-stub table) between tests; CASCADE handles the
        // FK ordering so a single statement suffices regardless of dependency direction.
        jdbc.execute("""
                TRUNCATE TABLE stale_candle_partitions, stale_candle_partition_correction_events,
                    research_dataset_constituents,
                    research_dataset_revisions, dataset_processing_jobs, research_datasets,
                    historical_backfill_jobs CASCADE
                """);

        NamedParameterJdbcTemplate namedJdbc = new NamedParameterJdbcTemplate(dataSource);
        ObjectMapper objectMapper = new ObjectMapper();

        datasetRepository = new JdbcResearchDatasetRepository(namedJdbc, objectMapper);
        jobRepository = new JdbcDatasetProcessingJobRepository(namedJdbc);
        revisionRepository = new JdbcResearchDatasetRevisionRepository(namedJdbc);
        constituentRepository = new JdbcResearchDatasetConstituentRepository(namedJdbc);
        stalePartitionRepository = new JdbcStaleCandlePartitionRepository(namedJdbc);

        datasetService = new ResearchDatasetService(datasetRepository, objectMapper);
        jobService = new DatasetProcessingJobService(jobRepository);
        revisionService = new ResearchDatasetRevisionService(datasetRepository, revisionRepository,
                constituentRepository, jobRepository);
        stalePartitionService = new StaleCandlePartitionService(stalePartitionRepository);

        txManager = new DataSourceTransactionManager(dataSource);
        transactionTemplate = new TransactionTemplate(txManager);
    }

    // --- research_datasets -------------------------------------------------------------

    @Test
    void getOrCreateIsIdempotentForTheSameDatasetKey() {
        ResearchDataset first = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        ResearchDataset second = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");

        assertEquals(first.id(), second.id());
        assertEquals(1, countRows("research_datasets"));
    }

    @Test
    void getOrCreateCreatesDistinctRowsForDifferentScopes() {
        ResearchDataset nifty = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        ResearchDataset bankNifty = datasetService.getOrCreate(Map.of("underlying", "BANKNIFTY"), List.of("1m"), "ZERODHA");

        assertFalse(nifty.id().equals(bankNifty.id()));
        assertEquals(2, countRows("research_datasets"));
    }

    // --- dataset_processing_jobs --------------------------------------------------------

    @Test
    void startOrResumeIsIdempotentForTheSameIdempotencyKey() {
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");

        DatasetProcessingJob first = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION,
                dataset.id(), "job-key-1");
        DatasetProcessingJob second = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION,
                dataset.id(), "job-key-1");

        assertEquals(first.id(), second.id());
        assertEquals(1, countRows("dataset_processing_jobs"));
    }

    @Test
    void failedJobCanBeRetriedViaStartOrResumeResettingToRunning() {
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        DatasetProcessingJob job = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-2");

        jobService.fail(job.id(), "transient I/O error");
        DatasetProcessingJob retried = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-2");

        assertEquals(job.id(), retried.id());
        assertEquals(ProcessingJobStatus.RUNNING, retried.status());
        assertEquals(1, countRows("dataset_processing_jobs"));
    }

    @Test
    void findStuckRunningWithoutFlinkJobIdFindsOnlyOldRunningRowsWithNoFlinkJobId() {
        // Task 1.10: a RUNNING row that crashed before recordFlinkJobId ever ran must be
        // reclaimable even though it never surfaces in findRunningWithFlinkJobId.
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        DatasetProcessingJob stuckNoFlinkJobId = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION,
                dataset.id(), "job-key-stuck");
        DatasetProcessingJob submitted = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION,
                dataset.id(), "job-key-submitted");
        jobService.recordFlinkJobId(submitted.id(), "flink-1");
        DatasetProcessingJob recentNoFlinkJobId = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION,
                dataset.id(), "job-key-recent");

        // Backdate only the first job's started_at to simulate it having been stuck for a while;
        // the third job (recentNoFlinkJobId) is left at "now" to prove the age threshold excludes it.
        jdbc.update("UPDATE dataset_processing_jobs SET started_at = now() - interval '20 minutes' WHERE id = ?",
                stuckNoFlinkJobId.id());

        List<DatasetProcessingJob> stuck = jobService.findStuckRunningWithoutFlinkJobId(
                ProcessingJobType.TIMEFRAME_DERIVATION, Instant.now().minusSeconds(600));

        assertEquals(1, stuck.size());
        assertEquals(stuckNoFlinkJobId.id(), stuck.get(0).id());
    }

    @Test
    void completedJobStatusIsIndependentOfIngestionJobStatus() {
        UUID ingestionJobId = UUID.randomUUID();
        jdbc.update("INSERT INTO historical_backfill_jobs (job_id) VALUES (?)", ingestionJobId);

        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        DatasetProcessingJob job = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-3");
        jobService.fail(job.id(), "derivation failed");

        Integer ingestionRowCount = jdbc.queryForObject(
                "SELECT COUNT(*) FROM historical_backfill_jobs WHERE job_id = ?", Integer.class, ingestionJobId);
        assertEquals(1, ingestionRowCount);
        assertEquals(ProcessingJobStatus.FAILED, jobRepository.findById(job.id()).orElseThrow().status());
    }

    @Test
    void completingAnInvalidJobIdFailsLoudlyInsteadOfSilentlyNoOpping() {
        // M3 regression: DatasetProcessingJobService.complete must never silently no-op for a
        // job id that does not reference a currently RUNNING row.
        UUID bogusJobId = UUID.randomUUID();
        IllegalStateException thrown = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> jobService.complete(bogusJobId));
        assertTrue(thrown.getMessage().contains(bogusJobId.toString()));
    }

    @Test
    void publishingARevisionAgainstAnAlreadyTerminalJobFailsLoudlyAndLeavesNoPartialState() {
        // M3 regression: a producedByJobId that exists but is no longer RUNNING (already
        // COMPLETED/FAILED) must fail the whole publish transaction loudly, not silently
        // complete nothing while still publishing a revision.
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        UUID sourceJob = insertIngestionJob();
        List<ConstituentContribution> contributions = List.of(
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 15),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375));

        DatasetProcessingJob job = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "already-terminal");
        jobService.complete(job.id());

        IllegalStateException thrown = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> transactionTemplate.execute(status ->
                        revisionService.publishRevision(dataset.id(), 1, Instant.parse("2024-01-15T00:00:00Z"),
                                Instant.parse("2024-01-16T00:00:00Z"), RevisionCompletenessStatus.COMPLETE,
                                contributions, job.id())));
        assertTrue(thrown.getMessage().contains(job.id().toString()));
        assertEquals(0, countRows("research_dataset_revisions"), "Failed transaction must leave no partial state");
    }

    // --- research_dataset_revisions + constituents (lineage-before-completion, no-op-refresh) --

    @Test
    void publishRevisionWritesConstituentsAndCompletesJobAtomically() {
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        DatasetProcessingJob job = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-4");
        UUID sourceJob = insertIngestionJob();

        List<ConstituentContribution> contributions = List.of(
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 15),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375));

        ResearchDatasetRevisionService.PublishResult result = transactionTemplate.execute(status ->
                revisionService.publishRevision(dataset.id(), 1, Instant.parse("2024-01-15T00:00:00Z"),
                        Instant.parse("2024-01-16T00:00:00Z"), RevisionCompletenessStatus.COMPLETE, contributions,
                        job.id()));

        assertTrue(result.created());
        assertEquals(1, result.revision().revisionNumber());
        assertEquals(RevisionStatus.PUBLISHED, result.revision().status());
        assertEquals(1, constituentRepository.findByRevision(result.revision().id()).size());
        assertEquals(ProcessingJobStatus.COMPLETED, jobRepository.findById(job.id()).orElseThrow().status());
        assertEquals(1, datasetRepository.findById(dataset.id()).orElseThrow().latestRevisionNumber());
    }

    @Test
    void noOpRefreshDoesNotCreateANewRevisionWhenContentIsIdentical() {
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        UUID sourceJob = insertIngestionJob();
        List<ConstituentContribution> contributions = List.of(
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 15),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375));

        DatasetProcessingJob job1 = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-5a");
        ResearchDatasetRevisionService.PublishResult first = transactionTemplate.execute(status ->
                revisionService.publishRevision(dataset.id(), 1, Instant.parse("2024-01-15T00:00:00Z"),
                        Instant.parse("2024-01-16T00:00:00Z"), RevisionCompletenessStatus.COMPLETE, contributions,
                        job1.id()));

        DatasetProcessingJob job2 = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-5b");
        ResearchDatasetRevisionService.PublishResult second = transactionTemplate.execute(status ->
                revisionService.publishRevision(dataset.id(), 1, Instant.parse("2024-01-15T00:00:00Z"),
                        Instant.parse("2024-01-16T00:00:00Z"), RevisionCompletenessStatus.COMPLETE, contributions,
                        job2.id()));

        assertTrue(first.created());
        assertFalse(second.created(), "Identical regeneration must not create a new revision row");
        assertEquals(first.revision().id(), second.revision().id());
        assertEquals(1, countRows("research_dataset_revisions"));
        assertEquals(ProcessingJobStatus.COMPLETED, jobRepository.findById(job2.id()).orElseThrow().status());
    }

    @Test
    void schemaVersionChangeCreatesANewRevisionEvenWhenContentIsIdentical() {
        // C2 regression: a datasetSchemaVersion change must never be silently discarded by the
        // no-op-refresh rule, even if the candle content hash is unchanged.
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        UUID sourceJob = insertIngestionJob();
        List<ConstituentContribution> contributions = List.of(
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 15),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375));

        DatasetProcessingJob job1 = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-schema-a");
        ResearchDatasetRevisionService.PublishResult first = transactionTemplate.execute(status ->
                revisionService.publishRevision(dataset.id(), 1, Instant.parse("2024-01-15T00:00:00Z"),
                        Instant.parse("2024-01-16T00:00:00Z"), RevisionCompletenessStatus.COMPLETE, contributions,
                        job1.id()));

        DatasetProcessingJob job2 = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-schema-b");
        ResearchDatasetRevisionService.PublishResult second = transactionTemplate.execute(status ->
                revisionService.publishRevision(dataset.id(), 2, Instant.parse("2024-01-15T00:00:00Z"),
                        Instant.parse("2024-01-16T00:00:00Z"), RevisionCompletenessStatus.COMPLETE, contributions,
                        job2.id()));

        assertTrue(first.created());
        assertTrue(second.created(), "A schema-version change must create a new revision even with identical content");
        assertEquals(1, first.revision().revisionNumber());
        assertEquals(2, second.revision().revisionNumber());
        assertEquals(2, countRows("research_dataset_revisions"));
        assertEquals(RevisionStatus.SUPERSEDED, revisionRepository.findAllByDataset(dataset.id()).stream()
                .filter(r -> r.id().equals(first.revision().id())).findFirst().orElseThrow().status());
    }

    @Test
    void newRevisionSupersedesThePreviousPublishedRevision() {
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        UUID sourceJob = insertIngestionJob();

        DatasetProcessingJob job1 = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-6a");
        List<ConstituentContribution> firstContributions = List.of(
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 15),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375));
        ResearchDatasetRevisionService.PublishResult first = transactionTemplate.execute(status ->
                revisionService.publishRevision(dataset.id(), 1, Instant.parse("2024-01-15T00:00:00Z"),
                        Instant.parse("2024-01-16T00:00:00Z"), RevisionCompletenessStatus.COMPLETE, firstContributions,
                        job1.id()));

        DatasetProcessingJob job2 = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "job-key-6b");
        List<ConstituentContribution> secondContributions = List.of(
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 15),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375),
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 16),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375));
        ResearchDatasetRevisionService.PublishResult second = transactionTemplate.execute(status ->
                revisionService.publishRevision(dataset.id(), 1, Instant.parse("2024-01-15T00:00:00Z"),
                        Instant.parse("2024-01-17T00:00:00Z"), RevisionCompletenessStatus.COMPLETE, secondContributions,
                        job2.id()));

        assertEquals(2, second.revision().revisionNumber());
        assertEquals(RevisionStatus.SUPERSEDED, revisionRepository.findAllByDataset(dataset.id()).stream()
                .filter(r -> r.id().equals(first.revision().id())).findFirst().orElseThrow().status());
        assertEquals(RevisionStatus.PUBLISHED, revisionRepository.findLatestPublished(dataset.id()).orElseThrow().status());
    }

    @Test
    void revisionNumberUniqueConstraintPreventsDuplicateNumbersForTheSameDataset() {
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        UUID job1 = insertProcessingJob(dataset.id());
        UUID job2 = insertProcessingJob(dataset.id());

        revisionRepository.insertPublished(dataset.id(), 1, 1, Instant.parse("2024-01-15T00:00:00Z"),
                Instant.parse("2024-01-16T00:00:00Z"), RevisionCompletenessStatus.COMPLETE, "hash-1", job1);

        org.springframework.dao.DataIntegrityViolationException thrown = org.junit.jupiter.api.Assertions.assertThrows(
                org.springframework.dao.DataIntegrityViolationException.class,
                () -> revisionRepository.insertPublished(dataset.id(), 1, 1, Instant.parse("2024-01-15T00:00:00Z"),
                        Instant.parse("2024-01-17T00:00:00Z"), RevisionCompletenessStatus.COMPLETE, "hash-2", job2));
        assertTrue(thrown.getMessage().toLowerCase().contains("research_dataset_revisions_revision_key")
                || thrown.getMessage().toLowerCase().contains("duplicate"));
    }

    @Test
    void constituentUniqueConstraintPreventsDuplicateRowsForTheSameKeyWithinARevision() {
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        UUID job = insertProcessingJob(dataset.id());
        UUID sourceJob = insertIngestionJob();
        ResearchDatasetRevision revision = revisionRepository.insertPublished(dataset.id(), 1, 1,
                Instant.parse("2024-01-15T00:00:00Z"), Instant.parse("2024-01-16T00:00:00Z"),
                RevisionCompletenessStatus.COMPLETE, "hash-1", job);

        ConstituentContribution contribution = new ConstituentContribution(256265, UUID.randomUUID(), "1m",
                LocalDate.of(2024, 1, 15), ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375);
        constituentRepository.insertAll(revision.id(), List.of(new ConstituentDeduplicator.Winner(contribution, null)));

        org.springframework.dao.DataIntegrityViolationException thrown = org.junit.jupiter.api.Assertions.assertThrows(
                org.springframework.dao.DataIntegrityViolationException.class,
                () -> constituentRepository.insertAll(revision.id(),
                        List.of(new ConstituentDeduplicator.Winner(contribution, null))));
        assertTrue(thrown.getMessage().toLowerCase().contains("research_dataset_constituents_key")
                || thrown.getMessage().toLowerCase().contains("duplicate"));
    }

    @Test
    void sourceJobRequiredCheckRejectsAnAvailableConstituentWithoutASourceJob() {
        // M1 regression: AVAILABLE/MISSING_RECOVERABLE rows must reference a source job.
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        UUID job = insertProcessingJob(dataset.id());
        ResearchDatasetRevision revision = revisionRepository.insertPublished(dataset.id(), 1, 1,
                Instant.parse("2024-01-15T00:00:00Z"), Instant.parse("2024-01-16T00:00:00Z"),
                RevisionCompletenessStatus.COMPLETE, "hash-1", job);

        ConstituentContribution missingSourceJob = new ConstituentContribution(256265, UUID.randomUUID(), "1m",
                LocalDate.of(2024, 1, 15), ConstituentAvailabilityStatus.AVAILABLE, null, Instant.now(), 0);

        org.springframework.dao.DataIntegrityViolationException thrown = org.junit.jupiter.api.Assertions.assertThrows(
                org.springframework.dao.DataIntegrityViolationException.class,
                () -> constituentRepository.insertAll(revision.id(),
                        List.of(new ConstituentDeduplicator.Winner(missingSourceJob, null))));
        assertTrue(thrown.getMessage().toLowerCase().contains("source_job_required")
                || thrown.getMessage().toLowerCase().contains("check"));
    }

    // --- C1: revision-supersede concurrency -----------------------------------------------

    @Test
    void concurrentPublishAttemptsForTheSameDatasetNeverLeaveTwoPublishedRevisions() throws Exception {
        ResearchDataset dataset = datasetService.getOrCreate(Map.of("underlying", "NIFTY"), List.of("1m"), "ZERODHA");
        UUID sourceJob = insertIngestionJob();

        DatasetProcessingJob jobA = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "concurrent-a");
        DatasetProcessingJob jobB = jobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, dataset.id(), "concurrent-b");

        List<ConstituentContribution> contributionsA = List.of(
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 15),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375));
        List<ConstituentContribution> contributionsB = List.of(
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 15),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375),
                new ConstituentContribution(256265, UUID.randomUUID(), "1m", LocalDate.of(2024, 1, 16),
                        ConstituentAvailabilityStatus.AVAILABLE, sourceJob, Instant.now(), 375));

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch startLatch = new CountDownLatch(1);
            Future<ResearchDatasetRevisionService.PublishResult> futureA = pool.submit(() -> {
                startLatch.await();
                TransactionTemplate tx = new TransactionTemplate(txManager);
                return tx.execute(status -> revisionService.publishRevision(dataset.id(), 1,
                        Instant.parse("2024-01-15T00:00:00Z"), Instant.parse("2024-01-16T00:00:00Z"),
                        RevisionCompletenessStatus.COMPLETE, contributionsA, jobA.id()));
            });
            Future<ResearchDatasetRevisionService.PublishResult> futureB = pool.submit(() -> {
                startLatch.await();
                TransactionTemplate tx = new TransactionTemplate(txManager);
                return tx.execute(status -> revisionService.publishRevision(dataset.id(), 1,
                        Instant.parse("2024-01-15T00:00:00Z"), Instant.parse("2024-01-17T00:00:00Z"),
                        RevisionCompletenessStatus.COMPLETE, contributionsB, jobB.id()));
            });
            startLatch.countDown();

            ResearchDatasetRevisionService.PublishResult resultA = futureA.get(30, TimeUnit.SECONDS);
            ResearchDatasetRevisionService.PublishResult resultB = futureB.get(30, TimeUnit.SECONDS);

            List<ResearchDatasetRevision> all = revisionRepository.findAllByDataset(dataset.id());
            long publishedCount = all.stream().filter(r -> r.status() == RevisionStatus.PUBLISHED).count();
            assertEquals(1, publishedCount, "Exactly one revision must remain PUBLISHED after the race");
            assertEquals(2, all.size(), "Both transactions must have committed a (now 1 published + 1 superseded) revision");

            // Revision numbers must be unique and ordered 1, 2 regardless of which goroutine won the race.
            List<Integer> numbers = all.stream().map(ResearchDatasetRevision::revisionNumber).sorted().toList();
            assertEquals(List.of(1, 2), numbers);

            ResearchDatasetRevision publishedRevision = revisionRepository.findLatestPublished(dataset.id()).orElseThrow();
            assertEquals(2, publishedRevision.revisionNumber());
            assertTrue(resultA.created() && resultB.created(), "Both concurrent publications produced distinct content and must both create a revision");
        } finally {
            pool.shutdownNow();
        }
    }

    // --- H1: recursive dataset-key canonicalization (DB-backed identity check) ------------

    @Test
    void equivalentNestedScopesResolveToTheSameDatasetRowViaGetOrCreate() {
        Map<String, Object> scopeA = Map.of("underlying", "NIFTY",
                "option", Map.of("strike", 19500, "expiry", "2024-01-25"));
        Map<String, Object> scopeB = Map.of("option", Map.of("expiry", "2024-01-25", "strike", 19500L),
                "underlying", "NIFTY");

        ResearchDataset first = datasetService.getOrCreate(scopeA, List.of("1m"), "ZERODHA");
        ResearchDataset second = datasetService.getOrCreate(scopeB, List.of("1m"), "ZERODHA");

        assertEquals(first.id(), second.id(), "Nested-map key order and int/long numeric type must not affect dataset identity");
        assertEquals(1, countRows("research_datasets"));
    }

    // --- stale_candle_partitions (H2 generation/watermark mechanism) ----------------------

    @Test
    void markStaleIsIdempotentAndIncrementsCorrectionCountOnDuplicateEvents() {
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-1");
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-2");
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-3");

        StaleCandlePartition partition = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();
        assertEquals(3, partition.correctionCount());
        assertEquals(3, partition.generation());
        assertEquals(StalePartitionStatus.PENDING_REPROCESS, partition.status());
        assertEquals(1, countRows("stale_candle_partitions"));
    }

    @Test
    void duplicateDeliveryOfTheSameCorrectionEventIsACompleteNoOp() {
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-1");
        StaleCandlePartition afterFirst = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();

        // Exact redelivery of the same correctionEventId.
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-1");
        StaleCandlePartition afterRedelivery = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();

        assertEquals(afterFirst.generation(), afterRedelivery.generation(), "Exact redelivery must not bump generation");
        assertEquals(afterFirst.correctionCount(), afterRedelivery.correctionCount(), "Exact redelivery must not bump correction_count");
        assertEquals(afterFirst.lastMarkedAt(), afterRedelivery.lastMarkedAt(), "Exact redelivery must be a true no-op");
    }

    @Test
    void nonConsecutiveDuplicateDeliveryABAIsCorrectlyRecognizedAsADuplicateOfA() {
        // rem-4.5: the specific regression this test guards against -- a prior design only
        // compared an incoming event id against the single most-recently-recorded one, so after
        // B was processed, a redelivered A would no longer match "last_correction_event_id"
        // (which was now B) and would be misread as a brand-new correction, double-counting it.
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-A");
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-B");
        StaleCandlePartition afterAB = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();
        assertEquals(2, afterAB.generation());
        assertEquals(2, afterAB.correctionCount());

        // Non-consecutive redelivery of A (A, B, A) must be recognized as a duplicate, not a
        // third distinct correction.
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-A");
        StaleCandlePartition afterABA = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();

        assertEquals(2, afterABA.generation(), "Non-consecutive redelivery of A must not bump generation a third time");
        assertEquals(2, afterABA.correctionCount(), "Non-consecutive redelivery of A must not bump correction_count a third time");
        assertEquals(afterAB.lastMarkedAt(), afterABA.lastMarkedAt(), "Redelivered A must be a true no-op even though B was processed in between");
        assertEquals(2, countRows("stale_candle_partition_correction_events"),
                "Exactly two distinct correction events (A, B) must be durably recorded in the ledger, not three");
    }

    @Test
    void concurrentCorrectionsArrivingDuringReprocessingAreAllDurablyDedupedWithoutLosingAGeneration() throws Exception {
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-seed");
        long claimed = stalePartitionService.beginReprocessing(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();

        // Two genuinely distinct corrections race in concurrently while this partition is being
        // reprocessed -- both must be durably recorded and both must advance the generation, with
        // no corruption/lost update even though they are concurrent writers against the same row.
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch startLatch = new CountDownLatch(1);
            Future<?> correctionX = pool.submit(() -> {
                try {
                    startLatch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-concurrent-x");
            });
            Future<?> correctionY = pool.submit(() -> {
                try {
                    startLatch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-concurrent-y");
            });
            startLatch.countDown();
            correctionX.get(30, TimeUnit.SECONDS);
            correctionY.get(30, TimeUnit.SECONDS);
        } finally {
            pool.shutdown();
        }

        StaleCandlePartition partition = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();
        assertEquals(3, partition.correctionCount(), "Both concurrent corrections plus the seed must all be counted");
        assertEquals(StalePartitionStatus.REPROCESSING, partition.status(), "Must still not regress REPROCESSING");
        assertTrue(partition.generation() > claimed + 1,
                "Both concurrent corrections must advance generation past what this job captured, by at least 2");

        // Reconciling against the stale captured generation must still correctly release the row
        // (not silently reconcile a partition that received newer corrections mid-flight).
        StaleCandlePartitionService.ReconcileOutcome outcome = stalePartitionService.reconcile(
                256265, LocalDate.of(2024, 1, 15), "1m", claimed, insertProcessingJob(null));
        assertEquals(StaleCandlePartitionService.ReconcileOutcome.STALE_RELEASED_FOR_REPROCESS, outcome);
    }

    @Test
    void distinctCorrectionArrivingDuringReprocessingAdvancesGenerationWithoutRegressingStatus() {
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-1");
        long claimed = stalePartitionService.beginReprocessing(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();

        // A distinct (not duplicate) correction arrives mid-flight.
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-2");

        StaleCandlePartition partition = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();
        assertEquals(StalePartitionStatus.REPROCESSING, partition.status(), "Must not regress REPROCESSING back to PENDING_REPROCESS");
        assertEquals(2, partition.correctionCount());
        assertTrue(partition.generation() > claimed, "A distinct correction must advance generation even mid-reprocess");
    }

    @Test
    void completionAfterANewerCorrectionArrivedReleasesThePartitionForReprocessingInsteadOfReconciling() {
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-1");
        long claimed = stalePartitionService.beginReprocessing(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();

        // Newer, distinct correction arrives after the job captured its generation.
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-2");

        StaleCandlePartitionService.ReconcileOutcome outcome = stalePartitionService.reconcile(
                256265, LocalDate.of(2024, 1, 15), "1m", claimed, insertProcessingJob(null));

        assertEquals(StaleCandlePartitionService.ReconcileOutcome.STALE_RELEASED_FOR_REPROCESS, outcome);
        StaleCandlePartition partition = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();
        assertEquals(StalePartitionStatus.PENDING_REPROCESS, partition.status(),
                "A completion attempt against a stale generation must release the row for reprocessing, not reconcile it");
    }

    @Test
    void twoConcurrentReprocessingClaimAttemptsOnlyOneSucceeds() throws Exception {
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-1");

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch startLatch = new CountDownLatch(1);
            Future<Optional<Long>> claimA = pool.submit(() -> {
                startLatch.await();
                return stalePartitionService.beginReprocessing(256265, LocalDate.of(2024, 1, 15), "1m");
            });
            Future<Optional<Long>> claimB = pool.submit(() -> {
                startLatch.await();
                return stalePartitionService.beginReprocessing(256265, LocalDate.of(2024, 1, 15), "1m");
            });
            startLatch.countDown();

            Optional<Long> resultA = claimA.get(30, TimeUnit.SECONDS);
            Optional<Long> resultB = claimB.get(30, TimeUnit.SECONDS);

            long successCount = java.util.stream.Stream.of(resultA, resultB).filter(Optional::isPresent).count();
            assertEquals(1, successCount, "Exactly one of two concurrent claim attempts must succeed");
            assertEquals(StalePartitionStatus.REPROCESSING,
                    stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow().status());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void recoveryAfterAFailedProcessingAttemptReleasesThePartitionBackToPendingReprocess() {
        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-1");
        stalePartitionService.beginReprocessing(256265, LocalDate.of(2024, 1, 15), "1m");

        // Simulated crash: the processing attempt never calls reconcile(); recovery abandons it.
        boolean released = stalePartitionService.abandonReprocessing(256265, LocalDate.of(2024, 1, 15), "1m");

        assertTrue(released);
        StaleCandlePartition partition = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();
        assertEquals(StalePartitionStatus.PENDING_REPROCESS, partition.status());
        assertTrue(stalePartitionService.beginReprocessing(256265, LocalDate.of(2024, 1, 15), "1m").isPresent(),
                "The released row must be claimable again");
    }

    @Test
    void fullStalePartitionLifecycleTransitionsThroughPendingReprocessingReconciled() {
        UUID reconcilingJob = insertProcessingJob(null);

        stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-1");
        long claimed = stalePartitionService.beginReprocessing(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();
        assertTrue(stalePartitionService.beginReprocessing(256265, LocalDate.of(2024, 1, 15), "1m").isEmpty(),
                "A second concurrent claim attempt must fail (already REPROCESSING)");

        assertEquals(StaleCandlePartitionService.ReconcileOutcome.RECONCILED,
                stalePartitionService.reconcile(256265, LocalDate.of(2024, 1, 15), "1m", claimed, reconcilingJob));

        StaleCandlePartition partition = stalePartitionService.find(256265, LocalDate.of(2024, 1, 15), "1m").orElseThrow();
        assertEquals(StalePartitionStatus.RECONCILED, partition.status());
        assertEquals(reconcilingJob, partition.reconciledByJobId());
    }

    // --- helpers ---------------------------------------------------------------------------

    private UUID insertIngestionJob() {
        UUID id = UUID.randomUUID();
        jdbc.update("INSERT INTO historical_backfill_jobs (job_id) VALUES (?)", id);
        return id;
    }

    private UUID insertProcessingJob(UUID researchDatasetId) {
        UUID id = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO dataset_processing_jobs (id, job_type, research_dataset_id, status, idempotency_key)
                VALUES (?, 'TIMEFRAME_DERIVATION', ?, 'RUNNING', ?)
                """, id, researchDatasetId, "helper-" + id);
        return id;
    }

    private int countRows(String table) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
        return count == null ? 0 : count;
    }
}
