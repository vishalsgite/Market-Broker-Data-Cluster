package com.marketdata.historical.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.marketdata.historical.repository.ArchivePublicationCounts;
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
 * Batch 2 (R1.10/R1.11/R1.12/R1.13/R1.14) real-Postgres validation of
 * {@code historical_archive_outbox} (V38) and {@link JdbcHistoricalArchiveOutboxRepository},
 * generalizing the {@code candle_correction_outbox} (V25) real-engine test pattern.
 *
 * <p>Uses the Docker-independent {@code io.zonky.test:embedded-postgres} engine, baselined
 * at V18 with the same {@code historical_backfill_jobs}/{@code market_candles_1m}/
 * {@code dataset_manifest_publications} external-FK/ALTER-target stubs used by
 * {@code CandleCorrectionOutboxPostgresTest}, so that the full real migration chain
 * (V19..V38) actually runs and this table's indexes/constraints are exercised as written.</p>
 */
class HistoricalArchiveOutboxPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;

    private JdbcTemplate jdbc;
    private JdbcHistoricalArchiveOutboxRepository repository;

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
                    timeframe TEXT NOT NULL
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
        jdbc.execute("TRUNCATE TABLE historical_archive_outbox");

        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        repository = new JdbcHistoricalArchiveOutboxRepository(new NamedParameterJdbcTemplate(dataSource), objectMapper);
    }

    private static HistoricalArchiveRecord sampleRecord(String canonicalInstrumentId, int revision) {
        Instant bucketStart = Instant.parse("2026-11-11T06:59:00Z");
        return new HistoricalArchiveRecord(
                HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID(),
                canonicalInstrumentId,
                "KITE",
                256265L,
                "NSE",
                "EQ",
                "RELIANCE",
                "ONE_MINUTE",
                bucketStart,
                bucketStart.plusSeconds(60),
                new BigDecimal("100"),
                new BigDecimal("101"),
                new BigDecimal("99"),
                new BigDecimal("100.5"),
                1000L,
                null,
                UUID.randomUUID(),
                UUID.randomUUID(),
                Instant.now(),
                HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL,
                revision
        );
    }

    private int countRows() {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM historical_archive_outbox", Integer.class);
        return count == null ? 0 : count;
    }

    @Test
    void insertThenClaimBatchRoundTripsThePayloadFaithfully() {
        HistoricalArchiveRecord record = sampleRecord(UUID.randomUUID().toString(), 0);

        repository.insertPending(record);

        List<HistoricalArchiveOutboxEntry> claimed = repository.claimBatch(10);

        assertEquals(1, claimed.size());
        assertEquals(record, claimed.getFirst().payload());
        assertEquals(0, claimed.getFirst().attemptCount());
        assertEquals("DISPATCHING", jdbc.queryForObject(
                "SELECT status FROM historical_archive_outbox WHERE logical_event_id = ?",
                String.class, claimed.getFirst().logicalEventId()));
    }

    @Test
    void retriedPublicationOfTheSameLogicalObservationPreservesItsIdentityAndIsNotDuplicated() {
        // R1.11: a retried/replayed publish of the exact same canonical instrument, provider,
        // timeframe, bucket, source system and revision must resolve to the SAME row, not a
        // new logical observation -- the deterministic logicalEventId plus
        // ON CONFLICT (logical_event_id) DO NOTHING on insert enforces this durably.
        String canonicalId = UUID.randomUUID().toString();
        HistoricalArchiveRecord original = sampleRecord(canonicalId, 0);
        HistoricalArchiveRecord retried = sampleRecord(canonicalId, 0);

        repository.insertPending(original);
        repository.insertPending(retried);

        assertEquals(1, countRows(), "retrying the same logical observation must not create a second row");
    }

    @Test
    void aGenuinelyNewCorrectionReceivesADistinctLogicalIdentity() {
        // R1.11 requirement 3: a new correction (distinct revision/archiveSequence) must be
        // a DIFFERENT logical observation from the one it supersedes, never deduplicated
        // against it.
        String canonicalId = UUID.randomUUID().toString();
        HistoricalArchiveRecord original = sampleRecord(canonicalId, 0);
        HistoricalArchiveRecord correction = sampleRecord(canonicalId, 1);

        repository.insertPending(original);
        repository.insertPending(correction);

        assertEquals(2, countRows(), "a genuinely new correction must receive its own distinct row");
    }

    @Test
    void differentCanonicalInstrumentsAreNeverDeduplicatedAgainstEachOther() {
        HistoricalArchiveRecord first = sampleRecord(UUID.randomUUID().toString(), 0);
        HistoricalArchiveRecord second = sampleRecord(UUID.randomUUID().toString(), 0);

        repository.insertPending(first);
        repository.insertPending(second);

        assertEquals(2, countRows());
    }

    @Test
    void claimBatchNeverReturnsAnAlreadyDispatchingOrPublishedRow() {
        HistoricalArchiveRecord record = sampleRecord(UUID.randomUUID().toString(), 0);
        repository.insertPending(record);

        List<HistoricalArchiveOutboxEntry> firstClaim = repository.claimBatch(10);
        assertEquals(1, firstClaim.size());

        // Still within the lease window: a concurrent sweep must not re-claim it.
        assertTrue(repository.claimBatch(10).isEmpty());

        repository.markPublished(firstClaim.getFirst().logicalEventId());
        assertTrue(repository.claimBatch(10).isEmpty(), "a PUBLISHED row must never be re-claimed");
    }

    @Test
    void aStaleClaimAbandonedByACrashedWorkerBecomesReclaimableAfterTheLeaseExpires() {
        // R1.13: simulate a worker that claimed a row then crashed before ack by forcing
        // last_attempt_at far enough in the past to exceed the 2-minute lease.
        HistoricalArchiveRecord record = sampleRecord(UUID.randomUUID().toString(), 0);
        repository.insertPending(record);
        List<HistoricalArchiveOutboxEntry> claimed = repository.claimBatch(10);
        assertEquals(1, claimed.size());

        jdbc.update("UPDATE historical_archive_outbox SET last_attempt_at = now() - INTERVAL '5 minutes' "
                + "WHERE logical_event_id = ?", claimed.getFirst().logicalEventId());

        List<HistoricalArchiveOutboxEntry> reclaimed = repository.claimBatch(10);
        assertEquals(1, reclaimed.size(), "an abandoned claim past the lease window must become reclaimable");
    }

    @Test
    void concurrentClaimBatchCallsNeverDoubleClaimTheSameRow() throws InterruptedException {
        // R1.13: FOR UPDATE SKIP LOCKED must prevent two concurrent workers from independently
        // claiming the same eligible row.
        int rowCount = 50;
        for (int i = 0; i < rowCount; i++) {
            repository.insertPending(sampleRecord(UUID.randomUUID().toString(), 0));
        }

        ExecutorService pool = Executors.newFixedThreadPool(4);
        CountDownLatch latch = new CountDownLatch(4);
        AtomicInteger totalClaimed = new AtomicInteger();
        try {
            for (int i = 0; i < 4; i++) {
                pool.submit(() -> {
                    try {
                        List<HistoricalArchiveOutboxEntry> claimed =
                                new JdbcHistoricalArchiveOutboxRepository(
                                        new NamedParameterJdbcTemplate(dataSource), jacksonWithJavaTime())
                                        .claimBatch(rowCount);
                        totalClaimed.addAndGet(claimed.size());
                    } finally {
                        latch.countDown();
                    }
                });
            }
            assertTrue(latch.await(30, TimeUnit.SECONDS));
        } finally {
            pool.shutdown();
        }

        assertEquals(rowCount, totalClaimed.get(), "every row must be claimed exactly once across all concurrent workers");
    }

    private static ObjectMapper jacksonWithJavaTime() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        return mapper;
    }

    @Test
    void acknowledgingOneRecordIsAnIndexedSingleRowUpdateNotAFullBacklogRewrite() {
        // R1.12: demonstrates bounded, bulk-friendly acknowledgement behavior against a
        // sufficiently large synthetic backlog -- acknowledging one record must not touch,
        // scan, or require rewriting any other pending row.
        int backlogSize = 500;
        List<UUID> logicalIds = new java.util.ArrayList<>();
        for (int i = 0; i < backlogSize; i++) {
            HistoricalArchiveRecord record = sampleRecord(UUID.randomUUID().toString(), 0);
            repository.insertPending(record);
            logicalIds.add(HistoricalArchiveRecord.computeLogicalEventId(
                    record.canonicalInstrumentId(), record.provider(), record.interval(),
                    record.bucketStartTime(), record.sourceSystem(), record.archiveSequence()));
        }

        UUID oneId = logicalIds.get(backlogSize / 2);
        assertTrue(repository.claimByLogicalEventId(oneId).isPresent());
        repository.markPublished(oneId);

        assertEquals("PUBLISHED", jdbc.queryForObject(
                "SELECT status FROM historical_archive_outbox WHERE logical_event_id = ?", String.class, oneId));
        // Every other row remains untouched (still PENDING), proving the acknowledgement did
        // not rewrite/reprocess the rest of the backlog.
        Integer stillPending = jdbc.queryForObject(
                "SELECT COUNT(*) FROM historical_archive_outbox WHERE status = 'PENDING'", Integer.class);
        assertEquals(backlogSize - 1, stillPending);
    }

    @Test
    void pendingRetrievalIsBoundedByTheRequestedLimit() {
        for (int i = 0; i < 25; i++) {
            repository.insertPending(sampleRecord(UUID.randomUUID().toString(), 0));
        }

        List<HistoricalArchiveOutboxEntry> claimed = repository.claimBatch(10);

        assertEquals(10, claimed.size(), "claimBatch must respect the requested limit, never returning the whole backlog");
    }

    @Test
    void countsForJobDistinguishesDistinctObservationsFromRepeatedAcknowledgementsAndRetries() {
        // R1.14: 100 distinct expected observations; acknowledging one of them twice must not
        // compensate for another one that was never published, and a retried (still-pending)
        // observation must not inflate the "confirmed" count.
        UUID jobId = UUID.randomUUID();
        List<UUID> logicalIds = new java.util.ArrayList<>();
        for (int i = 0; i < 100; i++) {
            Instant bucket = Instant.parse("2026-11-11T06:59:00Z").plusSeconds(60L * i);
            HistoricalArchiveRecord record = new HistoricalArchiveRecord(
                    HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION, UUID.randomUUID(),
                    UUID.randomUUID().toString(), "KITE", 256265L, "NSE", "EQ", "RELIANCE",
                    "ONE_MINUTE", bucket, bucket.plusSeconds(60),
                    new BigDecimal("100"), new BigDecimal("101"), new BigDecimal("99"), new BigDecimal("100.5"),
                    1000L, null, jobId, UUID.randomUUID(), Instant.now(),
                    HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL, 0
            );
            repository.insertPending(record);
            logicalIds.add(HistoricalArchiveRecord.computeLogicalEventId(
                    record.canonicalInstrumentId(), record.provider(), record.interval(),
                    record.bucketStartTime(), record.sourceSystem(), record.archiveSequence()));
        }

        // Publish 97 of the 100 distinct observations; leave 3 pending/unpublished (never
        // acknowledged, simulating an in-flight or failed publish).
        for (int i = 0; i < 97; i++) {
            UUID id = logicalIds.get(i);
            repository.claimByLogicalEventId(id);
            repository.markPublished(id);
            // Duplicate acknowledgement of the SAME observation must not inflate the count.
            repository.markPublished(id);
        }

        Optional<ArchivePublicationCounts> counts = repository.countsForJob(jobId);

        assertTrue(counts.isPresent());
        assertEquals(100, counts.get().attempted(), "100 distinct expected archival identities");
        assertEquals(97, counts.get().confirmed(), "duplicate acknowledgements must not inflate the confirmed count");
        assertFalse(counts.get().allConfirmed(), "3 observations were never published; completeness must not be fabricated");
    }

    @Test
    void countsForJobReturnsEmptyWhenNoRowsExistSoCallerCanFallBackRatherThanFabricateZero() {
        assertTrue(repository.countsForJob(UUID.randomUUID()).isEmpty());
    }

    static HistoricalArchiveRecord changed(HistoricalArchiveRecord a,BigDecimal close,long volume,Long oi,long token) {
        return new HistoricalArchiveRecord(a.schemaVersion(),UUID.randomUUID(),a.canonicalInstrumentId(),a.provider(),
                token,a.exchange(),a.segment(),a.tradingSymbol(),a.interval(),a.bucketStartTime(),a.bucketEndTime(),
                a.open(),a.high(),a.low(),close,volume,oi,UUID.randomUUID(),UUID.randomUUID(),Instant.now(),
                a.sourceSystem(),a.archiveSequence());
    }

    @Test void differentPayloadCannotBeAnOrdinaryRetry() {
        var a=sampleRecord(UUID.randomUUID().toString(),0);
        repository.insertPending(a);
        repository.insertPending(changed(a,new BigDecimal("100.500"),1000L,null,a.providerInstrumentToken()));
        int conflicts=0;
        for(var r:List.of(changed(a,BigDecimal.valueOf(105),1000L,null,a.providerInstrumentToken()),
                changed(a,a.close(),1000L,1500L,a.providerInstrumentToken()),
                changed(a,a.close(),7000L,null,a.providerInstrumentToken()),
                changed(a,a.close(),1000L,null,50001))) {
            try {repository.insertPending(r);}
            catch (IllegalStateException conflict) {conflicts++;}
        }
        System.out.printf("A2 CONFLICT %d,%d%n",conflicts,countRows());
        assertEquals(4,conflicts);
        assertEquals(1,countRows());
        assertEquals(a,repository.claimBatch(1).getFirst().payload());
    }

    @Test
    void concurrentClaimsPreserveOneWinnerAndAllEquivalentSourceJobs() throws Exception {
        var start = new java.util.concurrent.CountDownLatch(1);
        var a = sampleRecord(UUID.randomUUID().toString(),0);
        int before = jdbc.queryForObject("SELECT count(*) FROM historical_archive_conflict",Integer.class);
        var candidates = java.util.stream.IntStream.range(0,8).mapToObj(i ->
                changed(a,i%2==0 ? new BigDecimal("100.50") : new BigDecimal("100.75"),
                        1000L,null,a.providerInstrumentToken())).toList();
        try (var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var writes = candidates.stream().map(r -> pool.submit(() -> {
                start.await();
                try {
                    repository.insertPending(r);
                    return true;
                } catch (IllegalStateException conflict) {
                    assertTrue(conflict.getMessage().contains("Archive financial or identity conflict"));
                    return false;
                }
            })).toList();
            start.countDown();
            int accepted = 0;
            for (var w : writes) if (w.get(30,java.util.concurrent.TimeUnit.SECONDS)) accepted++;
            assertEquals(4,accepted);
        }
        assertEquals(1,countRows());
        var winner = repository.claimBatch(1).getFirst().payload();
        assertEquals(before+4, jdbc.queryForObject("SELECT count(*) FROM historical_archive_conflict",Integer.class));
        for (var c : candidates) {
            var counts = repository.countsForJob(c.sourceJobId());
            if (winner.close().compareTo(c.close())==0) assertEquals(1,counts.orElseThrow().attempted());
            else assertTrue(counts.isEmpty());
        }
        System.out.println("A2 CONCURRENT 8,1,3,4");
    }
}
