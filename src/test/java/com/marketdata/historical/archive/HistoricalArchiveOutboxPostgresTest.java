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
        jdbc.execute("TRUNCATE historical_archive_outbox, historical_archive_conflict, historical_archive_origin");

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

        assertTrue(repository.markPublished(firstClaim.getFirst()));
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
        assertTrue(repository.markPublished(repository.claimByLogicalEventId(oneId).orElseThrow()));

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
            var owner = repository.claimByLogicalEventId(id).orElseThrow();
            assertTrue(repository.markPublished(owner));
            // Duplicate acknowledgement of the SAME observation must not inflate the count.
            assertFalse(repository.markPublished(owner));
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

    private static HistoricalArchiveRecord timed(int revision, Instant known) {
        var r = ArchiveReplayTest.input(ArchiveReplayTest.fixtures().getFirst(), revision);
        return new HistoricalArchiveRecord(r.schemaVersion(), r.recordId(), r.canonicalInstrumentId(),
                r.provider(), r.providerInstrumentToken(), r.exchange(), r.segment(), r.tradingSymbol(),
                r.interval(), r.bucketStartTime(), r.bucketEndTime(), r.open(), r.high(), r.low(),
                r.close(), r.volume(), r.openInterest(), r.sourceJobId(), r.sourceChunkId(), r.ingestedAt(),
                r.sourceSystem(), revision, known);
    }

    private ArchiveRevisionHistory.View at(Instant cutoff) {
        return new ArchiveRevisionHistory(jdbc, new ObjectMapper().registerModule(new JavaTimeModule()))
                .liveAt(new UUID(2026,4), "KITE", "ONE_MINUTE", ArchiveReplayTest.EVENT, cutoff);
    }

    @Test
    void legacyCompletedCandleCannotLeak() throws Exception {
        Instant start = ArchiveReplayTest.EVENT;
        repository.insertPending(timed(0, start.plusSeconds(60)));
        var invalid = timed(0, start.plusSeconds(1));
        String json = new ObjectMapper().registerModule(new JavaTimeModule()).writeValueAsString(invalid);
        jdbc.update("UPDATE historical_archive_outbox SET payload=CAST(? AS jsonb)", json);
        var outcomes = java.util.stream.IntStream.of(0,1,59,60,120).mapToObj(s -> at(start.plusSeconds(s))).toList();
        System.out.println("C1 CLOCK " + outcomes.stream().map(v -> v.status()+"/"+
                (v.value()==null?"-":v.value().close())).toList());
        assertTrue(outcomes.stream().allMatch(v -> v.value()==null));
        assertThrows(IllegalArgumentException.class, () -> repository.insertPending(invalid));
    }

    @Test
    void staleClaimDoesNotChangeSuccessor() throws Exception {
        var results = new java.util.ArrayList<String>();
        for (int n : new int[]{0,9,2,3}) {
            jdbc.execute("TRUNCATE historical_archive_outbox");
            repository.insertPending(timed(0, ArchiveReplayTest.EVENT.plusSeconds(60)));
            var ready = new CountDownLatch(1);
            var resume = new CountDownLatch(1);
            try (var workers = Executors.newSingleThreadExecutor()) {
                var late = workers.submit(() -> {
                    var a = repository.claimBatch(1).getFirst();
                    ready.countDown();
                    if (!resume.await(15, TimeUnit.SECONDS)) throw new AssertionError("successor stalled");
                    assertFalse(repository.renew(a));
                    if (n==0 || n==9) assertFalse(repository.markFailed(a, "late",10));
                    else assertFalse(repository.markPublished(a));
                    return a;
                });
                try {
                    assertTrue(ready.await(15,TimeUnit.SECONDS));
                    var id = jdbc.queryForObject("UPDATE historical_archive_outbox SET attempt_count=?, "
                            +"last_attempt_at=clock_timestamp()-interval '1 day' RETURNING logical_event_id",UUID.class,n);
                    var b = repository.claimByLogicalEventId(id).orElseThrow();
                    assertEquals(2L,b.claimGeneration());
                    if (n==2) assertTrue(repository.markFailed(b,"successor",10));
                    else if (n!=3) assertTrue(repository.markPublished(b));
                } finally {
                    resume.countDown();
                }
                late.get(15,TimeUnit.SECONDS);
            }
            results.add(jdbc.queryForObject("SELECT status||'/'||attempt_count||'/'||coalesce(last_error,'-') "
                    +"FROM historical_archive_outbox",String.class));
        }
        System.out.println("C1 RACE "+results);
        assertEquals(List.of("PUBLISHED/0/-","PUBLISHED/9/-","PENDING/3/successor","DISPATCHING/3/-"),results);
    }

    @Test
    void chainRequiresPrefixAndMonotoneOriginalEvidence() {
        var end = ArchiveReplayTest.EVENT.plusSeconds(60);
        repository.insertPending(timed(0,end));
        assertNull(at(end.minusNanos(1)).value());
        assertEquals(100,at(end).value().close().intValueExact());
        repository.insertPending(timed(2,end.plusSeconds(20)));
        assertEquals(ArchiveRevisionHistory.Status.CONFLICT,at(end.plusSeconds(20)).status());
        repository.insertPending(timed(1,end.plusSeconds(20)));
        assertEquals(100,at(end.plusSeconds(20).minusNanos(1)).value().close().intValueExact());
        assertEquals(101,at(end.plusSeconds(20)).value().close().intValueExact());
        assertThrows(RuntimeException.class,()->repository.insertPending(timed(2,end.plusSeconds(21))));
        assertEquals(1,jdbc.queryForObject("SELECT count(*) FROM historical_archive_conflict WHERE original<>rejected",Integer.class));
        jdbc.execute("TRUNCATE historical_archive_outbox");
        repository.insertPending(timed(0,end.plusSeconds(10)));
        repository.insertPending(timed(1,end.plusSeconds(9)));
        for (var t:List.of(end.plusSeconds(9),end.plusSeconds(10),end.plusSeconds(11)))
            assertEquals(ArchiveRevisionHistory.Status.CONFLICT,at(t).status());
        jdbc.execute("TRUNCATE historical_archive_outbox");
        repository.insertPending(timed(0,null));
        assertEquals(ArchiveRevisionHistory.Status.UNKNOWN_KNOWLEDGE,at(end.plusSeconds(800)).status());
    }

    @Test
    void leaseExpiresBeforeSendAndBeforeBothCompletions() {
        repository.insertPending(timed(0,ArchiveReplayTest.EVENT.plusSeconds(61)));
        var a=repository.claimBatch(1).getFirst();
        assertTrue(repository.renew(a));
        jdbc.update("UPDATE historical_archive_outbox SET last_attempt_at=clock_timestamp()-interval '1 day'");
        assertFalse(repository.renew(a));
        assertFalse(repository.markPublished(a));
        assertFalse(repository.markFailed(a,"expired",1));
        var b=repository.claimBatch(1).getFirst();
        assertEquals(a.claimGeneration()+1,b.claimGeneration());
        assertTrue(repository.markFailed(b,"current",1));
        assertFalse(repository.markPublished(a));
        assertFalse(repository.markPublished(b));
        assertTrue(repository.claimByLogicalEventId(a.logicalEventId()).isEmpty());
        assertEquals("FAILED",jdbc.queryForObject("SELECT status FROM historical_archive_outbox",String.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void expiredBatchTailIsNotSent() {
        repository.insertPending(timed(0, ArchiveReplayTest.EVENT.plusSeconds(61)));
        var batch = repository.claimBatch(1);
        jdbc.update("UPDATE historical_archive_outbox SET last_attempt_at=clock_timestamp()-interval '1 hour'");
        var stale = org.mockito.Mockito.spy(repository);
        org.mockito.Mockito.doReturn(batch).when(stale).claimBatch(1);
        var kafka = org.mockito.Mockito.mock(org.springframework.kafka.core.KafkaTemplate.class);
        var config = new com.marketdata.config.kafka.KafkaTopicProperties("t","m","d","e");
        new HistoricalArchiveOutboxDispatcher(stale,kafka,config,3,1,2).sweepPending();
        org.mockito.Mockito.verifyNoInteractions(kafka);
        assertEquals(2L,repository.claimBatch(1).getFirst().claimGeneration());
    }

    private static HistoricalArchiveRecord shortBar(String interval, Instant known) {
        var r = timed(0, known);
        return new HistoricalArchiveRecord(2, r.recordId(), r.canonicalInstrumentId(), r.provider(),
                r.providerInstrumentToken(), r.exchange(), r.segment(), r.tradingSymbol(), interval,
                r.bucketStartTime(), r.bucketStartTime().plusSeconds(1), r.open(), r.high(), r.low(),
                r.close(), r.volume(), r.openInterest(), r.sourceJobId(), r.sourceChunkId(),
                r.ingestedAt(), r.sourceSystem(), 0, known);
    }

    private static boolean accepts(Runnable check) {
        try {
            check.run();
            return true;
        } catch (IllegalArgumentException rejected) {
            return false;
        }
    }

    @Test
    void declaredWidthsProtectBothNewAndImportedRows() throws Exception {
        var json = new ObjectMapper().registerModule(new JavaTimeModule());
        var history = new ArchiveRevisionHistory(jdbc, json);
        var start = ArchiveReplayTest.EVENT;
        var known = start.plusSeconds(2);
        var accepted = new java.util.ArrayList<String>();
        for (String name : List.of("ONE_MINUTE", "MINUTE", "SIXTY_MINUTE", "DAY", "UNKNOWN")) {
            var bar = shortBar(name, known);
            var id = HistoricalArchiveRecord.computeLogicalEventId(bar.canonicalInstrumentId(),
                    "KITE", name, start, bar.sourceSystem(), 0);
            boolean model = accepts(bar::checkCompletion);
            boolean outbox = accepts(() -> repository.insertPending(bar));
            if (!outbox) {
                // Deliberately bypass admission to emulate an old imported row.
                jdbc.update("""
                        INSERT INTO historical_archive_outbox(logical_event_id, canonical_instrument_id,
                            provider, instrument_token, timeframe, bucket_start_time, source_system, revision,
                            source_job_id, source_chunk_id, payload, status)
                        VALUES (?,?,'KITE',?,?,?,?,0,?,?,CAST(? AS jsonb),'PENDING')
                        """, id, UUID.fromString(bar.canonicalInstrumentId()), bar.providerInstrumentToken(),
                        name, java.sql.Timestamp.from(start), bar.sourceSystem(), bar.sourceJobId(),
                        bar.sourceChunkId(), json.writeValueAsString(bar));
            }
            var view = history.liveAt(UUID.fromString(bar.canonicalInstrumentId()), "KITE", name, start, known);
            System.out.printf("D1 WIDTH %s model=%s outbox=%s sql=%s%n", name, model, outbox, view.status());
            if (model || outbox || view.status() != ArchiveRevisionHistory.Status.CONFLICT
                    || view.value() != null) accepted.add(name);
        }
        assertEquals(List.of(), accepted);
    }

    @Test
    void absenceOfKnowledgeCannotRelaxHistoricalDuration() {
        var start = ArchiveReplayTest.EVENT;
        var one = BigDecimal.ONE;
        var failures = new java.util.ArrayList<String>();
        for (var interval : com.marketdata.historical.model.HistoricalInterval.values()) {
            var bar = shortBar(interval.name(), null);
            boolean archived = accepts(bar::checkCompletion);
            boolean built = false, completed = false;
            try {
                var candle = new com.marketdata.historical.model.HistoricalCandleRecord(
                        101, start, start.plusSeconds(1), interval, one, one, one, one, 0L, null);
                built = true;
                completed = accepts(() -> candle.requireCompletedAt(start.plusSeconds(86400)));
            } catch (IllegalArgumentException rejected) {
                // The constructor is the earliest possible refusal.
            }
            System.out.printf("D1 NULL %s dto=%s completed=%s archive=%s%n", interval, built, completed, archived);
            if (built || completed || archived) failures.add(interval.name());
        }
        assertEquals(List.of(), failures);
    }

    @org.junit.jupiter.api.Test
    void intervalV1Compatibility() {
        var start = java.time.Instant.parse("2026-12-14T18:30:00Z");
        int count = 0;
        for (var line : java.util.List.of(
                "60 ONE_MINUTE MINUTE minute 1m", "180 THREE_MINUTE 3minute 3m",
                "300 FIVE_MINUTE 5minute 5m", "600 TEN_MINUTE 10minute 10m",
                "900 FIFTEEN_MINUTE 15minute 15m", "1800 THIRTY_MINUTE 30minute 30m",
                "3600 ONE_HOUR SIXTY_MINUTE 60minute 1h", "86400 ONE_DAY DAY day 1d")) {
            var vector = line.split(" ");
            var end = start.plusSeconds(Long.parseLong(vector[0]));
            for (int i = 1; i < vector.length; i++) {
                var frame = com.marketdata.candle.model.TimeFrame.declared(vector[i], "KITE");
                org.junit.jupiter.api.Assertions.assertTrue(frame.spans(start, end));
                org.junit.jupiter.api.Assertions.assertFalse(frame.spans(start, end.minusNanos(1)));
                org.junit.jupiter.api.Assertions.assertFalse(frame.spans(start, end.plusNanos(1)));
                count++;
            }
        }
        for (int m : new int[]{1, 5, 15, 60}) {
            var frame = com.marketdata.candle.model.TimeFrame.declared(String.valueOf(m), "DHAN");
            org.junit.jupiter.api.Assertions.assertTrue(frame.spans(start, start.plusSeconds(m * 60L)));
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> com.marketdata.candle.model.TimeFrame.declared(String.valueOf(m), "KITE"));
        }
        for (String invalid : new String[]{null, "", " ", "1M", "3", "3600", "UNKNOWN", "minute "}) {
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> com.marketdata.candle.model.TimeFrame.declared(invalid, "DHAN"));
        }
        var day = com.marketdata.candle.model.TimeFrame.ONE_DAY;
        var open = java.time.Instant.parse("2026-12-15T03:45:00Z");
        var midnight = java.time.Instant.parse("2026-12-15T18:30:00Z");
        org.junit.jupiter.api.Assertions.assertTrue(day.spans(open, midnight, "DHAN"));
        org.junit.jupiter.api.Assertions.assertFalse(day.spans(open, midnight, "KITE"));
        org.junit.jupiter.api.Assertions.assertFalse(day.spans(midnight.minusSeconds(1), midnight, "DHAN"));
        System.out.println("D1 VECTORS aliases=" + count + " dhan=4 invalid=8");
    }
}
