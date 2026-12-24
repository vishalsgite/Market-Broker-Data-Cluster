package com.marketdata.datalake.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.OutputFileFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Phase 5.2 single-snapshot Iceberg replacement writer.
 *
 * <p>Writes an equality-delete file (keyed on {@code canonical_instrument_id},
 * {@code candle_interval}, {@code bucket_start_time} -- see
 * {@code docs/service-1-phase5/PHASE_5_2_DATA_CONSISTENCY_CORRECTIONS.md} section 2
 * for why this key, not {@code provider_instrument_token}, was chosen: both the
 * backfill and the live-correction archive-publishing paths resolve
 * {@code canonical_instrument_id} using the same "as of the candle's own
 * bucketStartTime" identity resolution, so it is stable across both sources, while
 * {@code provider_instrument_token} alone is ambiguous across providers) together
 * with the replacement rows in <b>one {@link RowDelta} commit</b> -- i.e. one Iceberg
 * snapshot. A reader using snapshot isolation can never observe a state where the old
 * row has been deleted but the new row is not yet visible, or vice versa; this is
 * deliberately NOT two sequential {@code overwrite()}/{@code append()} commits, which
 * the corrected design explicitly rejected as non-atomic.</p>
 *
 * <p><b>rem-4.3 authoritative candle selection (this class is the single place this
 * happens before anything is committed):</b></p>
 * <ul>
 *     <li><b>Duplicate records</b> for the same equality key with identical candle
 *     values are deduplicated to one row.</li>
 *     <li><b>Correction sequences</b>: when more than one candidate exists for a key,
 *     the row with the strictly highest {@code archive_sequence} wins (legacy rows
 *     with a {@code null} sequence are treated as the lowest possible precedence --
 *     see {@link #sequenceValue}).</li>
 *     <li><b>Conflicting equal-sequence / cross-provider records</b>: if two or more
 *     candidates tie at any sequence and are NOT value-identical (e.g. two
 *     providers' candles resolved to the same canonical instrument, or a genuine
 *     concurrent-correction race), this is never silently guessed -- {@link #replace}
 *     throws {@link AuthoritativeCandleAmbiguityException} so the caller can route the
 *     conflict for explicit resolution instead of corrupting the archive.</li>
 *     <li><b>Stale records cannot override authoritative corrections</b>: before
 *     committing, the currently-committed row (if any) for each selected key is read
 *     back from the table, and any incoming row whose sequence is not strictly newer
 *     than what is already committed is dropped as stale (concurrent-update safe: a
 *     late-arriving, already-superseded correction can never regress the archive).</li>
 *     <li><b>Empty-result handling</b>: if every candidate turns out to be stale (or
 *     {@code newRows} reduces to nothing to apply), {@link #replace} is a safe no-op --
 *     it does not commit an empty/meaningless snapshot.</li>
 * </ul>
 *
 * <p><b>rem-4.4 RowDelta writer production hardening:</b></p>
 * <ul>
 *     <li><b>Durable operation identity</b>: {@link #replace(Table, List, String)} records the
 *     caller-supplied {@code operationId} in the committed snapshot's summary
 *     ({@link #OPERATION_ID_PROPERTY}); {@link #isOperationAlreadyCommitted} lets a caller check
 *     whether a given operation already succeeded.</li>
 *     <li><b>Recovery after uncertain commit outcomes</b>: {@link #replace(Table, List, String)}
 *     checks {@link #isOperationAlreadyCommitted} before doing any work, so re-invoking it
 *     verbatim after a crash/timeout of unknown outcome is always safe.</li>
 *     <li><b>Concurrent writer conflict validation</b>: every commit attempt sets
 *     {@code conflictDetectionFilter}, {@code validateNoConflictingDataFiles} and
 *     {@code validateNoConflictingDeleteFiles}; a conflicting concurrent commit raises
 *     {@link org.apache.iceberg.exceptions.CommitFailedException} or
 *     {@link org.apache.iceberg.exceptions.ValidationException}, either of which is retried (up to
 *     {@value #MAX_COMMIT_RETRIES} attempts, re-reading fresh committed state and
 *     re-running rem-4.3 selection/staleness each time) before surfacing
 *     {@link IcebergConcurrentWriteConflictException}.</li>
 *     <li><b>Partition evolution compatibility</b>: schema/spec/partition-key are recomputed
 *     from a freshly-refreshed {@link Table} on every retry attempt, never cached, so a spec
 *     change between attempts is picked up automatically.</li>
 * </ul>
 *
 * <p><b>Known scope limitation (honestly documented, not silently assumed away):</b>
 * all rows passed to {@link #replace} must belong to a single Iceberg partition (i.e.
 * the same {@code day(bucket_start_time)} bucket under the current partition spec).
 * This covers the realistic Phase 5.2 use case -- replacing one instrument's
 * candle(s) for one trading day -- but a caller spanning multiple partitions in one
 * call must invoke {@link #replace} once per partition; it does not internally
 * fan out and will throw {@link IllegalArgumentException} if rows resolve to more
 * than one partition.</p>
 */
public final class IcebergRowDeltaWriter {

    private static final Logger log = LoggerFactory.getLogger(IcebergRowDeltaWriter.class);

    public static final String FIELD_CANONICAL_INSTRUMENT_ID = "canonical_instrument_id";
    public static final String FIELD_CANDLE_INTERVAL = "candle_interval";
    public static final String FIELD_BUCKET_START_TIME = "bucket_start_time";
    public static final String FIELD_ARCHIVE_SEQUENCE = "archive_sequence";

    // Candle-value fields compared to decide whether two candidates tied at the same
    // archive_sequence are a true duplicate (safe to dedup) vs. a genuine conflict
    // (must be classified ambiguous, never silently picked). Deliberately excludes
    // retry metadata (record_id, source_job_id, backfill source_chunk_id, ingested_at).
    // two independently-archived copies of the identical candle legitimately have
    // different provenance metadata and that alone must never make them "conflicting".
    private static final List<String> VALUE_COMPARISON_FIELDS = List.of(
            "provider", "provider_instrument_token", "exchange", "segment", "trading_symbol",
            "bucket_end_time", "open", "high", "low", "close", "volume", "open_interest",
            "schema_version", "source_system"
    );

    /**
     * Snapshot summary property under which {@link #replace(Table, List, String)} records the
     * caller-supplied operation id (rem-4.4 durable operation identity). A caller recovering
     * after an uncertain commit outcome (e.g. a network timeout where the commit may or may not
     * have actually reached the catalog) can call {@link #isOperationAlreadyCommitted} with the
     * same operation id instead of blindly retrying and risking a duplicate/conflicting commit.
     */
    public static final String OPERATION_ID_PROPERTY = "marketdata.row-delta-operation-id";

    private static final int MAX_COMMIT_RETRIES = 3;

    private IcebergRowDeltaWriter() {
    }

    /**
     * Convenience overload that generates a fresh random operation id. Prefer
     * {@link #replace(Table, List, String)} with a caller-supplied, durable (e.g.
     * correction-id-derived) operation id whenever the caller itself needs crash recovery /
     * idempotent-retry semantics across process restarts.
     */
    public static void replace(Table table, List<Record> newRows) {
        replace(table, newRows, java.util.UUID.randomUUID().toString());
    }

    /**
     * @param table       the bootstrapped {@code historical.candles} Iceberg table.
     * @param newRows     the candidate replacement rows (already {@link Record} instances built
     *                against {@code table.schema()}); rows need not already be deduplicated or
     *                pre-selected by equality key of {@code (canonical_instrument_id,
     *                candle_interval, bucket_start_time)} -- {@link #replace} itself performs
     *                authoritative selection (rem-4.3) before writing anything. A multi-row
     *                batch for several distinct buckets of the same instrument/day is supported
     *                as long as they share one partition.
     * @param operationId a caller-supplied, durable identity for this logical replace operation
     *                (rem-4.4). If a prior attempt with the same id already committed (checked via
     *                {@link #isOperationAlreadyCommitted}), this call is a safe no-op -- this is
     *                what makes recovery after an uncertain commit outcome (process crash /
     *                network timeout around the commit call) safe to simply retry verbatim.
     * @throws IllegalArgumentException if {@code newRows} is empty or spans more than one
     *                                  partition under the table's current partition spec.
     * @throws AuthoritativeCandleAmbiguityException if two or more candidates for the same
     *                                  equality key tie at the highest {@code archive_sequence}
     *                                  but are not value-identical -- a genuine, unresolved
     *                                  conflict that must never be silently guessed.
     * @throws IcebergConcurrentWriteConflictException if a concurrent writer keeps invalidating
     *                                  this commit after {@value #MAX_COMMIT_RETRIES} retries
     *                                  (rem-4.4 concurrent writer conflict validation).
     */
    public static void replace(Table table, List<Record> newRows, String operationId) {
        if (newRows == null || newRows.isEmpty()) {
            throw new IllegalArgumentException("newRows must not be null/empty: nothing to replace");
        }
        Objects.requireNonNull(operationId, "operationId must not be null");

        RuntimeException lastConflict = null;
        for (int attempt = 1; attempt <= MAX_COMMIT_RETRIES; attempt++) {
            // Partition evolution compatibility + concurrent-writer safety: schema/spec and the
            // staleness baseline are re-read from a freshly refreshed table on every attempt,
            // never cached across retries, so a concurrent spec change or a concurrent commit
            // that happened since the previous attempt is always seen before we try again.
            table.refresh();
            var baseSnapshot = table.currentSnapshot();
            Schema schema = table.schema();
            PartitionSpec spec = table.spec();

            // PartitionKey.partition() expects each field's *internal* Iceberg representation
            // (e.g. epoch-micros long for a timestamp), not the semantic Java type
            // (OffsetDateTime) that the generic data-model Record API stores.
            // InternalRecordWrapper bridges this.
            InternalRecordWrapper internalWrapper = new InternalRecordWrapper(schema.asStruct());
            Map<String, PartitionKey> distinctPartitions = new LinkedHashMap<>();
            for (Record row : newRows) {
                PartitionKey key = new PartitionKey(spec, schema);
                key.partition(internalWrapper.wrap(row));
                distinctPartitions.putIfAbsent(key.toPath(), key);
            }
            if (distinctPartitions.size() > 1) {
                throw new IllegalArgumentException(
                        "IcebergRowDeltaWriter.replace() requires all rows to share one partition; got "
                                + distinctPartitions.size() + " distinct partitions ("
                                + distinctPartitions.keySet() + "). Call once per partition instead.");
            }
            PartitionKey partitionKey = distinctPartitions.values().iterator().next();

            // rem-4.3 step 1: pick the single authoritative candidate per equality key out of
            // this batch (may throw AuthoritativeCandleAmbiguityException).
            List<Record> authoritativeRows = selectAuthoritative(newRows);

            // rem-4.3 step 2: never let a stale candidate (sequence not newer than what is
            // already committed) regress an already-archived correction. Re-evaluated against
            // fresh state on every retry attempt, so a conflicting concurrent commit that just
            // landed is picked up rather than fought against with stale information.
            List<Record> rowsToApply = dropStaleAgainstCommitted(table, newRows, authoritativeRows);
            // Recovery by operation ID cannot bypass payload conflict detection.
            if (isOperationAlreadyCommitted(table, operationId)) {
                if (!rowsToApply.isEmpty()) throw new IllegalStateException("Reused operation with new rows");
                return;
            }

            if (rowsToApply.isEmpty()) {
                log.info("IcebergRowDeltaWriter.replace(): every candidate for partition {} was stale "
                                + "(not newer than the already-committed row) or a no-op duplicate; skipping commit.",
                        partitionKey);
                return;
            }

            Schema equalityDeleteSchema = schema.select(
                    FIELD_CANONICAL_INSTRUMENT_ID, FIELD_CANDLE_INTERVAL, FIELD_BUCKET_START_TIME);
            int[] equalityFieldIds = equalityDeleteSchema.columns().stream()
                    .mapToInt(f -> f.fieldId())
                    .toArray();

            FileWriterFactory<Record> writerFactory = new GenericFileWriterFactory.Builder(table)
                    .dataFileFormat(FileFormat.PARQUET)
                    .dataSchema(schema)
                    .deleteFileFormat(FileFormat.PARQUET)
                    .equalityFieldIds(equalityFieldIds)
                    .equalityDeleteRowSchema(equalityDeleteSchema)
                    .build();

            // Unique per commit attempt so retried writes after a crash never collide on an
            // existing file path (Iceberg retried commits can safely leave orphaned unreferenced
            // files; collisions, not orphans, are what must never happen).
            OutputFileFactory outputFileFactory = OutputFileFactory.builderFor(
                            table, 0, System.nanoTime())
                    .format(FileFormat.PARQUET)
                    .build();

            try {
                DeleteFile deleteFile = writeEqualityDeletes(
                        writerFactory, outputFileFactory, spec, partitionKey, rowsToApply, equalityDeleteSchema);
                DataFile dataFile = writeDataFile(writerFactory, outputFileFactory, spec, partitionKey, rowsToApply);

                // rem-4.4 concurrent writer conflict validation: conservatively scope conflict
                // detection to the touched instrument/interval (same narrowing rationale as
                // dropStaleAgainstCommitted -- bucket_start_time can't be expressed as an Iceberg
                // literal from the generic Record's OffsetDateTime representation). A concurrent
                // commit touching an unrelated instrument/interval is correctly allowed to proceed
                // independently; one touching the same instrument/interval invalidates this commit
                // and forces a fresh retry against post-conflict state instead of silently
                // overwriting with stale information.
                RowDelta rowDelta = table.newRowDelta()
                        .addDeletes(deleteFile)
                        .addRows(dataFile)
                        .set(OPERATION_ID_PROPERTY, operationId)
                        .conflictDetectionFilter(conflictDetectionFilter(rowsToApply))
                        .validateNoConflictingDataFiles()
                        .validateNoConflictingDeleteFiles();
                if (baseSnapshot != null) {
                    rowDelta.validateFromSnapshot(baseSnapshot.snapshotId());
                }
                rowDelta.commit();

                log.info("Committed single-snapshot RowDelta replace: operationId={} partition={} rows={} "
                                + "deleteFile={} dataFile={} attempt={}",
                        operationId, partitionKey, rowsToApply.size(), deleteFile.path(), dataFile.path(), attempt);
                return;
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to write Iceberg RowDelta replace batch", e);
            } catch (CommitFailedException | ValidationException e) {
                lastConflict = e;
                log.warn("IcebergRowDeltaWriter.replace(): concurrent writer conflict on attempt {}/{} for "
                                + "operationId={}; refreshing and retrying with fresh committed state.",
                        attempt, MAX_COMMIT_RETRIES, operationId, e);
            }
        }

        throw new IcebergConcurrentWriteConflictException(operationId, MAX_COMMIT_RETRIES, lastConflict);
    }

    /**
     * Recovery helper (rem-4.4): returns {@code true} if a {@link #replace(Table, List, String)}
     * call with this exact {@code operationId} has already committed a snapshot on this table --
     * i.e. it is safe to treat a prior attempt as successful rather than retry it, even after an
     * uncertain outcome (process crash / timeout) around the original commit call.
     */
    public static boolean isOperationAlreadyCommitted(Table table, String operationId) {
        if (operationId == null) {
            return false;
        }
        table.refresh();
        for (org.apache.iceberg.Snapshot snapshot : table.snapshots()) {
            if (operationId.equals(snapshot.summary().get(OPERATION_ID_PROPERTY))) {
                return true;
            }
        }
        return false;
    }

    private static Expression conflictDetectionFilter(List<Record> rows) {
        Expression filter = Expressions.alwaysFalse();
        for (Record row : rows) {
            Expression rowFilter = Expressions.and(
                    Expressions.equal(FIELD_CANONICAL_INSTRUMENT_ID, row.getField(FIELD_CANONICAL_INSTRUMENT_ID)),
                    Expressions.equal(FIELD_CANDLE_INTERVAL, row.getField(FIELD_CANDLE_INTERVAL))
            );
            filter = Expressions.or(filter, rowFilter);
        }
        return filter;
    }

    /**
     * Public entry point reused by {@link com.marketdata.datalake.job.DatasetDerivationJob}
     * (Batch 5.2): applies the exact same rem-4.3 authoritative-candle-selection rules to an
     * arbitrary batch of scanned 1-minute rows (e.g. the bounded derivation job's read of a
     * pinned Iceberg snapshot) that {@link #replace(Table, List, String)} applies internally
     * before writing. Exposed as a separate static method (rather than requiring every caller to
     * go through a write) so the derivation job can select authoritative 1-minute candles purely
     * for read-side aggregation without performing an unrelated write of its own.
     */
    public static List<Record> selectAuthoritativeCandidates(List<Record> candidateRows) {
        return selectAuthoritative(candidateRows);
    }

    /**
     * Groups {@code newRows} by equality key and picks exactly one authoritative row per
     * key (rem-4.3). See class javadoc for the precedence rules.
     */
    private static List<Record> selectAuthoritative(List<Record> newRows) {
        Map<String, List<Record>> byKey = new LinkedHashMap<>();
        for (Record row : newRows) {
            byKey.computeIfAbsent(equalityKey(row), k -> new ArrayList<>()).add(row);
        }

        List<Record> result = new ArrayList<>(byKey.size());
        for (Map.Entry<String, List<Record>> entry : byKey.entrySet()) {
            result.add(selectAuthoritativeForKey(entry.getKey(), entry.getValue()));
        }
        return result;
    }

    private static Record selectAuthoritativeForKey(String key, List<Record> candidates) {
        var versions = new java.util.TreeMap<Integer, Record>();
        for (var candidate : candidates) {
            requireInterval(candidate);
            int seq = sequenceValue(candidate);
            Record prior = versions.putIfAbsent(seq, candidate);
            if (prior != null && !candleValuesEqual(prior, candidate))
                throw new AuthoritativeCandleAmbiguityException(key, seq, List.of(prior, candidate));
            // Independent acquisitions may have equivalent values but different retry IDs.
            if (prior != null && String.valueOf(candidate.getField("record_id"))
                    .compareTo(String.valueOf(prior.getField("record_id"))) < 0)
                versions.put(seq, candidate);
        }
        java.time.Instant floor = null;
        for (var version : versions.values()) {
            var known = knowledge(version);
            if (known == null) continue; // retrospective evidence only
            var end = ((java.time.OffsetDateTime) version.getField("bucket_end_time")).toInstant();
            if (known.isBefore(end) || (floor != null && known.isBefore(floor)))
                throw new AuthoritativeCandleAmbiguityException(key, sequenceValue(version), candidates);
            floor = known;
        }
        return versions.lastEntry().getValue();
    }

    // Called on every retained version, including hidden versions of an existing key.
    private static void requireInterval(Record row) {
        var frame = com.marketdata.datalake.derive.TimeFrame.declared(
                (String) row.getField(FIELD_CANDLE_INTERVAL), (String) row.getField("provider"));
        var start = ((java.time.OffsetDateTime) row.getField(FIELD_BUCKET_START_TIME)).toInstant();
        var end = ((java.time.OffsetDateTime) row.getField("bucket_end_time")).toInstant();
        if (frame.spans(start, end, (String) row.getField("provider"))) return;
        // Only the session-aware derivation writer creates capped, diagnostic rows.
        var width = java.time.Duration.between(start, end);
        if ("S1-DERIVED-PARTIAL-V1".equals(row.getField("source_system"))
                && knowledge(row) == null && width.toMinutes() > 0
                && width.equals(java.time.Duration.ofMinutes(width.toMinutes()))
                && width.compareTo(frame.getDuration()) < 0) return;
        throw new IllegalArgumentException("Invalid stored candle interval");
    }

    private static java.time.Instant knowledge(Record row) {
        Object value = row.getField("known_at_iso");
        return value == null ? null : java.time.Instant.parse(value.toString());
    }

    private static boolean candleValuesEqual(Record a, Record b) {
        if (!Objects.equals(knowledge(a), knowledge(b))) return false;
        if ("S1-LIVE-CORRECTION".equalsIgnoreCase((String) a.getField("source_system"))
                && !Objects.equals(a.getField("source_chunk_id"), b.getField("source_chunk_id"))) return false;
        for (String field : VALUE_COMPARISON_FIELDS) {
            if (a.getField(field) instanceof java.math.BigDecimal left
                    && b.getField(field) instanceof java.math.BigDecimal right
                    && left.compareTo(right)==0) continue;
            if (!Objects.equals(a.getField(field), b.getField(field))) {
                return false;
            }
        }
        return true;
    }

    /** {@code null} (legacy, schema-version-1) sequences sort as the lowest possible precedence. */
    private static int sequenceValue(Record row) {
        Object raw = row.getField(FIELD_ARCHIVE_SEQUENCE);
        return raw == null ? Integer.MIN_VALUE : (Integer) raw;
    }

    private static String equalityKey(Record row) {
        return Objects.toString(row.getField(FIELD_CANONICAL_INSTRUMENT_ID), "null") + '|'
                + Objects.toString(row.getField(FIELD_CANDLE_INTERVAL), "null") + '|'
                + Objects.toString(row.getField(FIELD_BUCKET_START_TIME), "null");
    }

    /** Validate equal revisions even below the high water mark. Null is one unknown vintage. */
    private static List<Record> dropStaleAgainstCommitted(Table table, List<Record> all, List<Record> winners) {
        Map<String, List<Record>> committed = readCommitted(table, winners);
        var combined = new LinkedHashMap<String, List<Record>>();
        for (var row : all) combined.computeIfAbsent(equalityKey(row), k -> new ArrayList<>()).add(row);
        List<Record> accepted = new ArrayList<>(winners.size());
        for (var candidate : winners) {
            String key = equalityKey(candidate);
            var previous = committed.get(key);
            if (previous != null) {
                var evidence = combined.get(key);
                evidence.addAll(previous);
                selectAuthoritativeForKey(key, evidence); // validate even hidden lower revisions
                int highest = previous.stream().mapToInt(IcebergRowDeltaWriter::sequenceValue).max().orElseThrow();
                if (sequenceValue(candidate) <= highest) continue;
            }
            accepted.add(candidate);
        }
        return accepted;
    }

    private static Map<String, List<Record>> readCommitted(Table table, List<Record> candidates) {
        Set<String> candidateKeys = new java.util.HashSet<>();
        Expression filter = Expressions.alwaysFalse();
        for (Record candidate : candidates) {
            candidateKeys.add(equalityKey(candidate));
            Expression keyFilter = Expressions.and(
                    Expressions.equal(FIELD_CANONICAL_INSTRUMENT_ID, candidate.getField(FIELD_CANONICAL_INSTRUMENT_ID)),
                    Expressions.equal(FIELD_CANDLE_INTERVAL, candidate.getField(FIELD_CANDLE_INTERVAL))
            );
            filter = Expressions.or(filter, keyFilter);
        }

        Map<String, List<Record>> result = new LinkedHashMap<>();
        try (CloseableIterable<Record> committed = IcebergGenerics.read(table).where(filter).build()) {
            for (Record row : committed) {
                String key = equalityKey(row);
                if (!candidateKeys.contains(key)) {
                    continue;
                }
                result.computeIfAbsent(key, k -> new ArrayList<>()).add(row.copy());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read currently-committed rows for staleness check", e);
        }
        return result;
    }

    private static DeleteFile writeEqualityDeletes(
            FileWriterFactory<Record> writerFactory,
            OutputFileFactory outputFileFactory,
            PartitionSpec spec,
            PartitionKey partitionKey,
            List<Record> newRows,
            Schema equalityDeleteSchema
    ) throws IOException {
        EncryptedOutputFile outputFile = outputFileFactory.newOutputFile(partitionKey);
        EqualityDeleteWriter<Record> deleteWriter = writerFactory.newEqualityDeleteWriter(
                outputFile, spec, partitionKey);
        try {
            // Deduplicate equality keys: writing the same key twice in one equality-delete
            // file is harmless to Iceberg's semantics but wasteful; de-dup defensively.
            Map<String, Record> dedupedKeys = new LinkedHashMap<>();
            for (Record row : newRows) {
                Record key = projectEqualityKey(row, equalityDeleteSchema);
                dedupedKeys.putIfAbsent(equalityKeyString(key, equalityDeleteSchema), key);
            }
            for (Record key : dedupedKeys.values()) {
                deleteWriter.write(key);
            }
        } finally {
            deleteWriter.close();
        }
        return deleteWriter.toDeleteFile();
    }

    private static DataFile writeDataFile(
            FileWriterFactory<Record> writerFactory,
            OutputFileFactory outputFileFactory,
            PartitionSpec spec,
            PartitionKey partitionKey,
            List<Record> newRows
    ) throws IOException {
        EncryptedOutputFile outputFile = outputFileFactory.newOutputFile(partitionKey);
        DataWriter<Record> dataWriter = writerFactory.newDataWriter(outputFile, spec, partitionKey);
        try {
            for (Record row : newRows) {
                dataWriter.write(row);
            }
        } finally {
            dataWriter.close();
        }
        return dataWriter.toDataFile();
    }

    private static Record projectEqualityKey(Record row, Schema equalityDeleteSchema) {
        Record key = org.apache.iceberg.data.GenericRecord.create(equalityDeleteSchema);
        for (org.apache.iceberg.types.Types.NestedField field : equalityDeleteSchema.columns()) {
            key.setField(field.name(), row.getField(field.name()));
        }
        return key;
    }

    private static String equalityKeyString(Record key, Schema equalityDeleteSchema) {
        StringBuilder sb = new StringBuilder();
        for (org.apache.iceberg.types.Types.NestedField field : equalityDeleteSchema.columns()) {
            sb.append(Objects.toString(key.getField(field.name()), "null")).append('|');
        }
        return sb.toString();
    }
}
