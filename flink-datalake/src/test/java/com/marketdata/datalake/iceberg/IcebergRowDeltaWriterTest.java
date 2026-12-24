package com.marketdata.datalake.iceberg;

import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies {@link IcebergRowDeltaWriter#replace} commits exactly one new snapshot
 * containing both an equality-delete file and a data file, and that after the
 * commit a fresh table scan observes only the replacement rows -- never a
 * transient state with the old row deleted but the new row missing (or vice
 * versa), and never both old and new rows visible simultaneously.
 *
 * <p>Uses the same Docker-free H2-backed {@link JdbcCatalog} + local-filesystem
 * warehouse + {@link WindowsSafeLocalFileSystem} pattern as
 * {@code IcebergCompactionJobTest}, so it runs in any environment without a
 * running Docker daemon.</p>
 */
class IcebergRowDeltaWriterTest {

    @TempDir
    Path tempDir;

    private Table bootstrapTable() {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        IcebergBootstrapConfig icebergConfig =
                new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        return IcebergCatalogBootstrap.bootstrapTable(catalog);
    }

    private static Record newRow(
            Schema schema,
            String canonicalInstrumentId,
            String interval,
            OffsetDateTime bucketStart,
            BigDecimal close,
            int archiveSequence
    ) {
        return newRow(schema, canonicalInstrumentId, "KITE", interval, bucketStart, close, archiveSequence);
    }

    private static Record newRow(
            Schema schema,
            String canonicalInstrumentId,
            String provider,
            String interval,
            OffsetDateTime bucketStart,
            BigDecimal close,
            Integer archiveSequence
    ) {
        Record record = GenericRecord.create(schema);
        record.setField("record_id", UUID.randomUUID().toString());
        record.setField("canonical_instrument_id", canonicalInstrumentId);
        record.setField("provider", provider);
        record.setField("provider_instrument_token", 123L);
        record.setField("exchange", "NSE");
        record.setField("segment", "EQ");
        record.setField("trading_symbol", "RELIANCE");
        record.setField("candle_interval", interval);
        record.setField("bucket_start_time", bucketStart);
        record.setField("bucket_end_time", bucketStart.plusMinutes(1));
        record.setField("open", close);
        record.setField("high", close);
        record.setField("low", close);
        record.setField("close", close);
        record.setField("volume", 100L);
        record.setField("open_interest", null);
        record.setField("source_job_id", UUID.randomUUID().toString());
        record.setField("source_chunk_id", UUID.randomUUID().toString());
        record.setField("ingested_at", bucketStart);
        record.setField("schema_version", 2);
        record.setField("archive_sequence", archiveSequence);
        return record;
    }

    private static List<Record> scanAll(Table table) throws Exception {
        List<Record> results = new ArrayList<>();
        try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
            for (Record record : records) {
                results.add(record);
            }
        }
        return results;
    }

    @Test
    void replaceCommitsOneSnapshotAndMakesOnlyNewRowsVisible() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        Record originalRow = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("100.0000"), 0);
        IcebergRowDeltaWriter.replace(table, List.of(originalRow));

        table.refresh();
        assertThat(scanAll(table)).hasSize(1);
        long snapshotIdAfterAppend = table.currentSnapshot().snapshotId();

        Record correctedRow = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("101.5000"), 1);
        IcebergRowDeltaWriter.replace(table, List.of(correctedRow));

        table.refresh();
        long snapshotIdAfterReplace = table.currentSnapshot().snapshotId();
        assertThat(snapshotIdAfterReplace).isNotEqualTo(snapshotIdAfterAppend);

        List<Record> finalRows = scanAll(table);
        assertThat(finalRows).hasSize(1);
        Record onlyRow = finalRows.get(0);
        assertThat(onlyRow.getField("close")).isEqualTo(new BigDecimal("101.5000"));
        assertThat(onlyRow.getField("archive_sequence")).isEqualTo(1);
    }

    @Test
    void replaceRejectsRowsSpanningMultiplePartitions() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime day1 = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);
        OffsetDateTime day2 = OffsetDateTime.of(2024, 1, 3, 9, 15, 0, 0, ZoneOffset.UTC);

        Record row1 = newRow(table.schema(), "CANON-1", "1m", day1, new BigDecimal("100.0000"), 0);
        Record row2 = newRow(table.schema(), "CANON-1", "1m", day2, new BigDecimal("100.0000"), 0);

        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> IcebergRowDeltaWriter.replace(table, List.of(row1, row2)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("one partition");
    }

    @Test
    void replaceRejectsEmptyRows() {
        Table table = bootstrapTable();
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> IcebergRowDeltaWriter.replace(table, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ---- rem-4.3: authoritative candle selection ----------------------------------------

    @Test
    void replaceDeduplicatesIdenticalDuplicateRecordsInOneBatch() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        // Two independently-archived copies of the identical candle (e.g. redelivered
        // event): same key, same sequence, same values, different record_id/provenance.
        Record copyA = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("100.0000"), 3);
        Record copyB = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("100.0000"), 3);

        IcebergRowDeltaWriter.replace(table, List.of(copyA, copyB));

        table.refresh();
        assertThat(scanAll(table)).hasSize(1);
    }

    @Test
    void replaceSelectsHighestSequenceCandidateWithinOneBatch() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        Record older = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("100.0000"), 0);
        Record newer = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("102.2500"), 2);

        // Deliberately pass the lower-sequence candidate first to prove ordering in the
        // input list has no effect on which one wins.
        IcebergRowDeltaWriter.replace(table, List.of(older, newer));

        table.refresh();
        List<Record> rows = scanAll(table);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getField("close")).isEqualTo(new BigDecimal("102.2500"));
        assertThat(rows.get(0).getField("archive_sequence")).isEqualTo(2);
    }

    @Test
    void replaceThrowsAmbiguityExceptionForConflictingEqualSequenceRows() {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        // Same key, same sequence, DIFFERENT close -- a genuine concurrent-correction race;
        // must never be silently resolved by picking either one.
        Record candidateA = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("100.0000"), 5);
        Record candidateB = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("111.0000"), 5);

        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> IcebergRowDeltaWriter.replace(table, List.of(candidateA, candidateB)))
                .isInstanceOf(AuthoritativeCandleAmbiguityException.class)
                .hasMessageContaining("archive_sequence=5");
    }

    @Test
    void replaceThrowsAmbiguityExceptionForCrossProviderConflictAtSameSequence() {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        // Same canonical key resolved from two different providers, tied at the same
        // sequence -- must be classified ambiguous, not silently merged.
        Record fromKite = newRow(table.schema(), "CANON-1", "KITE", "1m", bucketStart, new BigDecimal("100.0000"), 1);
        Record fromOther = newRow(table.schema(), "CANON-1", "OTHER_BROKER", "1m", bucketStart, new BigDecimal("100.0000"), 1);

        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> IcebergRowDeltaWriter.replace(table, List.of(fromKite, fromOther)))
                .isInstanceOf(AuthoritativeCandleAmbiguityException.class);
    }

    @Test
    void replaceDropsStaleCandidateAgainstAlreadyCommittedAndIsANoOp() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        Record authoritative = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("105.0000"), 5);
        IcebergRowDeltaWriter.replace(table, List.of(authoritative));
        table.refresh();
        long snapshotAfterAuthoritative = table.currentSnapshot().snapshotId();

        // A late-arriving / re-delivered correction carrying an older sequence must never
        // regress the already-committed authoritative row.
        Record stale = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("1.0000"), 2);
        IcebergRowDeltaWriter.replace(table, List.of(stale));

        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotAfterAuthoritative);
        List<Record> rows = scanAll(table);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getField("close")).isEqualTo(new BigDecimal("105.0000"));
        assertThat(rows.get(0).getField("archive_sequence")).isEqualTo(5);
    }

    @Test
    void replaceAllowsSequencedRowToOverrideLegacyCommittedRowWithNullSequence() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        Record legacy = newRow(table.schema(), "CANON-1", "KITE", "1m", bucketStart, new BigDecimal("50.0000"), null);
        IcebergRowDeltaWriter.replace(table, List.of(legacy));
        table.refresh();

        // Any real sequence number is strictly better evidence than "unknown legacy", so it
        // must be allowed to override, even though it is numerically only sequence 0.
        Record sequenced = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("55.0000"), 0);
        IcebergRowDeltaWriter.replace(table, List.of(sequenced));

        table.refresh();
        List<Record> rows = scanAll(table);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getField("close")).isEqualTo(new BigDecimal("55.0000"));
    }

    @Test
    void replaceRejectsConflictWhenBothCommittedAndIncomingAreLegacyWithNoSequenceInfo() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        Record legacyOriginal = newRow(table.schema(), "CANON-1", "KITE", "1m", bucketStart, new BigDecimal("50.0000"), null);
        IcebergRowDeltaWriter.replace(table, List.of(legacyOriginal));
        table.refresh();

        // Missing revision evidence cannot authorize a financially different replacement.
        Record legacyReplacement = newRow(table.schema(), "CANON-1", "KITE", "1m", bucketStart, new BigDecimal("60.0000"), null);
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> IcebergRowDeltaWriter.replace(table, List.of(legacyReplacement)))
                .isInstanceOf(AuthoritativeCandleAmbiguityException.class);

        table.refresh();
        List<Record> rows = scanAll(table);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getField("close")).isEqualTo(new BigDecimal("50.0000"));
    }

    // ---- rem-4.4: durable operation identity / recovery / concurrent writer safety ------

    @Test
    void replaceRecordsOperationIdInSnapshotSummary() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);
        Record row = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("100.0000"), 0);

        IcebergRowDeltaWriter.replace(table, List.of(row), "op-durable-1");
        table.refresh();

        assertThat(IcebergRowDeltaWriter.isOperationAlreadyCommitted(table, "op-durable-1")).isTrue();
        assertThat(IcebergRowDeltaWriter.isOperationAlreadyCommitted(table, "op-never-happened")).isFalse();
    }

    @Test
    void replaceIsSafeNoOpWhenRetriedWithSameOperationIdAfterUncertainOutcome() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);
        Record row = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("100.0000"), 0);

        IcebergRowDeltaWriter.replace(table, List.of(row), "op-durable-2");
        table.refresh();
        long snapshotAfterFirstAttempt = table.currentSnapshot().snapshotId();

        // Simulates a caller that crashed/timed out right after the first commit and, not
        // knowing whether it succeeded, simply retries the exact same logical operation.
        IcebergRowDeltaWriter.replace(table, List.of(row), "op-durable-2");
        table.refresh();

        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotAfterFirstAttempt);
        assertThat(scanAll(table)).hasSize(1);
    }

    @Test
    void replaceUnderConcurrentWritersForTheSameKeyConvergesOnTheHighestSequenceWithoutCorruption() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        // Seed one committed row so both concurrent writers race against already-existing state,
        // not just each other's first-ever write.
        Record seed = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("1.0000"), 0);
        IcebergRowDeltaWriter.replace(table, List.of(seed));

        Record lowerSequenceCandidate = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("9.0000"), 1);
        Record higherSequenceCandidate = newRow(table.schema(), "CANON-1", "1m", bucketStart, new BigDecimal("99.0000"), 2);

        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        java.util.concurrent.CountDownLatch startLatch = new java.util.concurrent.CountDownLatch(1);
        try {
            java.util.concurrent.Callable<Void> writerA = () -> {
                startLatch.await();
                IcebergRowDeltaWriter.replace(table, List.of(lowerSequenceCandidate));
                return null;
            };
            java.util.concurrent.Callable<Void> writerB = () -> {
                startLatch.await();
                IcebergRowDeltaWriter.replace(table, List.of(higherSequenceCandidate));
                return null;
            };

            java.util.concurrent.Future<Void> futureA = pool.submit(writerA);
            java.util.concurrent.Future<Void> futureB = pool.submit(writerB);
            startLatch.countDown();

            // Neither concurrent writer may throw: a conflicting commit must be retried
            // transparently (rem-4.4), never surfaced as a failure for a resolvable race.
            futureA.get(30, java.util.concurrent.TimeUnit.SECONDS);
            futureB.get(30, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            pool.shutdown();
        }

        table.refresh();
        List<Record> rows = scanAll(table);
        // No duplicate/conflicting rows survive regardless of commit order.
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getField("archive_sequence")).isEqualTo(2);
        assertThat(rows.get(0).getField("close")).isEqualTo(new BigDecimal("99.0000"));
    }

    @Test
    void conflictingClocksAndLineageAreNeverRetries() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime start = OffsetDateTime.parse("2026-11-11T04:30:00Z");
        var fields = List.of("known_at_iso","source_system","provider","provider_instrument_token","close");
        var changes = List.of("2026-11-11T04:31:02.123456790Z","S1-LIVE-CORRECTION","DHAN",124L,new BigDecimal("101.0000"));
        var original = newRow(table.schema(),"C","1m",start,new BigDecimal("100.0000"),0);
        original.setField("known_at_iso","2026-11-11T04:31:02.123456789Z");
        original.setField("source_system","S1-LIVE-NORMAL");
        IcebergRowDeltaWriter.replace(table,List.of(original));
        var outcomes = new ArrayList<String>();
        for (int i=0; i<fields.size(); i++) {
            var other = original.copy();
            other.setField(fields.get(i),changes.get(i));
            for (var rows : List.of(List.of(original,other),List.of(other,original),List.of(other))) {
                try {
                    IcebergRowDeltaWriter.replace(table,rows);
                    outcomes.add("silent");
                } catch (AuthoritativeCandleAmbiguityException expected) {
                    outcomes.add("conflict");
                }
            }
        }
        System.out.println("C1 ICE "+outcomes);
        assertThat(outcomes).containsOnly("conflict");
        assertThat(scanAll(table)).hasSize(1);
    }

    @Test
    void hiddenRevisionCorrectionLineageAndReusedOperationMustAgree() throws Exception {
        Table table=bootstrapTable();
        var start=OffsetDateTime.parse("2026-11-11T04:30:00Z");
        var first=newRow(table.schema(),"Q","1m",start,new BigDecimal("100.0000"),1);
        first.setField("source_system","S1-LIVE-CORRECTION");
        first.setField("known_at_iso","2026-11-11T04:35:00Z");
        var retry=first.copy();
        retry.setField("known_at_iso","2026-11-11T10:05:00+05:30");
        var conflict=first.copy();
        conflict.setField("source_chunk_id",new UUID(8,3).toString());
        var next=first.copy();
        next.setField("archive_sequence",2);
        next.setField("known_at_iso","2026-11-11T04:36:00Z");
        IcebergRowDeltaWriter.replace(table,List.of(first),"op-1");
        IcebergRowDeltaWriter.replace(table,List.of(retry),"op-1");
        for (var candidate:List.of(List.of(conflict),List.of(conflict,next),List.of(next,first,conflict))) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> IcebergRowDeltaWriter.replace(table,candidate,"op-1"))
                    .isInstanceOf(AuthoritativeCandleAmbiguityException.class);
        }
        next.setField("known_at_iso","2026-11-11T04:34:00Z");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> IcebergRowDeltaWriter.replace(table,List.of(next)))
                .isInstanceOf(AuthoritativeCandleAmbiguityException.class);
        assertThat(scanAll(table)).hasSize(1);
    }

    @Test
    void malformedLegacyWidthCannotWinEvenWithoutKnowledge() throws Exception {
        var table = bootstrapTable();
        var at = OffsetDateTime.parse("2026-12-15T09:15:00+05:30");
        for (var name : List.of("MINUTE", "SIXTY_MINUTE", "DAY", "UNKNOWN")) {
            var row = newRow(table.schema(), "CANON-1", name, at, BigDecimal.TEN, 0);
            row.setField("bucket_end_time", at.plusSeconds(1));
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergRowDeltaWriter.selectAuthoritativeCandidates(List.of(row)));
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergRowDeltaWriter.replace(table, List.of(row)));
        }
    }

    @Test
    void sessionTailStaysInspectableButIsNotACompletedHour() throws Exception {
        var table = bootstrapTable();
        var start = OffsetDateTime.parse("2026-12-15T15:15:00+05:30");
        var row = newRow(table.schema(), "CANON-1", "1h", start, new BigDecimal("104.0000"), 0);
        row.setField("bucket_end_time", start.plusMinutes(15));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> IcebergRowDeltaWriter.replace(table, List.of(row)));
        row.setField("source_system","S1-DERIVED-PARTIAL-V1");
        IcebergRowDeltaWriter.replace(table, List.of(row));
        assertThat(scanAll(table)).hasSize(1);
        var spec = new com.marketdata.datalake.job.IcebergHistoricalQueryReader.QuerySpec(
                "CANON-1","1h",start.toInstant(),start.plusHours(1).toInstant(),null,null,10);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                com.marketdata.datalake.job.IcebergHistoricalQueryReader.query(table, spec))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Partial constituents");
    }
}
