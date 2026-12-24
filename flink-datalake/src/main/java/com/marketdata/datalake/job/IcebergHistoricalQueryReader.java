package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.iceberg.IcebergRowDeltaWriter;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Batch 5.5 "bounded Iceberg query API" entrypoint: a tiny, Flink-free subprocess (same
 * architectural pattern as {@link SnapshotInspector}) invoked by {@code
 * com.marketdata.historical.query.IcebergHistoricalQueryClient} (main Spring module) to read a
 * bounded, snapshot-pinned slice of {@code historical.candles} without adding Iceberg/Hadoop/
 * AWS-SDK dependencies to that module's own classpath.
 *
 * <p>Deliberately pins to an explicit snapshot id ({@code QUERY_SNAPSHOT_ID}) when the caller
 * supplies one (the "revision-specific historical queries must return their corresponding
 * snapshot data, not silently substituted latest data" requirement) rather than always reading
 * the table's current HEAD; omitting it reads the table's current snapshot (used for
 * non-revision-pinned/live exploratory queries only).</p>
 *
 * <p>Scans are narrowed by an Iceberg {@link org.apache.iceberg.expressions.Expression} on
 * {@code canonical_instrument_id}/{@code candle_interval} (real partition/metadata pruning), then
 * exactly filtered in-memory on {@code bucket_start_time}/{@code provider} -- the same
 * Expression-then-in-memory-exactness pattern {@code IcebergRowDeltaWriter}/{@code
 * DerivationTaskProcessor} already use, since {@code bucket_start_time} cannot be expressed as an
 * Iceberg literal from the generic {@link Record} API.</p>
 *
 * <p>Part 5 (Prompt 5 of 5) / C1: matched scan results are run through {@link
 * IcebergRowDeltaWriter#selectAuthoritativeCandidates(List)} -- the exact same rem-4.3
 * authoritative-candle-selection rules the writer applies before ever committing a row -- before
 * being returned. Under normal operation the writer's own equality-key dedup already guarantees
 * at most one committed row per {@code (canonical_instrument_id, candle_interval,
 * bucket_start_time)}, so this is deliberate defense-in-depth: it protects every historical query
 * caller (Service 2/3 and this service's own export paths) from ever surfacing logical duplicates
 * to a downstream consumer if that invariant is ever violated (e.g. by a future writer path, a
 * manual data load, or an undiscovered edge case), and -- exactly like the write path -- raises
 * {@link com.marketdata.datalake.iceberg.AuthoritativeCandleAmbiguityException} rather than
 * silently picking a winner if a genuine, unresolved conflict is ever found in archived data.</p>
 *
 * <p>Output is deliberately line-based, not JSON (same rationale as {@link SnapshotInspector}:
 * avoids a Jackson version coupling between this module and the caller): one {@code ROW|...}
 * line per candle (ascending {@code bucket_start_time} order, deterministic), followed by {@code
 * COUNT=}, {@code TRUNCATED=} and {@code SNAPSHOT_ID=} summary lines.</p>
 */
public final class IcebergHistoricalQueryReader {

    private IcebergHistoricalQueryReader() {
    }

    public static void main(String[] args) {
        Map<String, String> env = System.getenv();
        IcebergBootstrapConfig icebergConfig = IcebergBootstrapConfig.fromEnv(env);
        QuerySpec spec = QuerySpec.fromEnv(env);

        JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig);
        Table table = catalog.loadTable(TableIdentifier.of(
                HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        QueryOutcome outcome = query(table, spec);
        for (QueryRow row : outcome.rows()) {
            System.out.println("ROW|" + row.bucketStartEpochMillis() + "|" + row.bucketEndEpochMillis()
                    + "|" + row.open() + "|" + row.high() + "|" + row.low() + "|" + row.close()
                    + "|" + row.volume() + "|" + (row.openInterest() == null ? "" : row.openInterest())
                    + "|" + row.provider() + "|" + row.timeframe());
        }
        System.out.println("COUNT=" + outcome.rows().size());
        System.out.println("TRUNCATED=" + outcome.truncated());
        System.out.println("SNAPSHOT_ID=" + (outcome.resolvedSnapshotId() == null ? "NONE" : outcome.resolvedSnapshotId()));
    }

    /** Extracted for direct unit testing without a subprocess or a built jar. */
    public static QueryOutcome query(Table table, QuerySpec spec) {
        // Part 5 (Prompt 5 of 5) / D2: push the requested date range down as a genuine Iceberg
        // Expression on bucket_start_time (expressed as a raw microseconds-since-epoch long,
        // which Iceberg's Literal#to(Types.TimestampType) binds directly against a timestamp
        // column without requiring an OffsetDateTime-specific Literal overload) so file/manifest
        // level column-stats pruning actually narrows the scan for a bounded date range, instead
        // of reading and materializing every file for the instrument/interval regardless of how
        // far outside [from, to) its rows fall. The exact in-memory check below is retained as a
        // correctness backstop (residual row-level filtering), not removed by this pushdown.
        long fromMicros = firstRepresentableMicros(spec.from());
        long toMicros = firstRepresentableMicros(spec.to());
        org.apache.iceberg.expressions.Expression filter = Expressions.and(
                Expressions.and(
                        Expressions.equal("canonical_instrument_id", spec.canonicalInstrumentId()),
                        Expressions.equal("candle_interval", spec.timeframe())),
                Expressions.and(
                        Expressions.greaterThanOrEqual("bucket_start_time", fromMicros),
                        Expressions.lessThan("bucket_start_time", toMicros)));

        IcebergGenerics.ScanBuilder scanBuilder = IcebergGenerics.read(table).where(filter);
        Long resolvedSnapshotId = spec.snapshotId();
        if (resolvedSnapshotId != null) {
            scanBuilder = scanBuilder.useSnapshot(resolvedSnapshotId);
        } else if (table.currentSnapshot() != null) {
            resolvedSnapshotId = table.currentSnapshot().snapshotId();
            scanBuilder = scanBuilder.useSnapshot(resolvedSnapshotId);
        }

        List<Record> matchedRecords = new ArrayList<>();
        boolean truncated = false;
        try (CloseableIterable<Record> scanned = scanBuilder.build()) {
            for (Record row : scanned) {
                OffsetDateTime bucketStart = (OffsetDateTime) row.getField("bucket_start_time");
                Instant instant = bucketStart.toInstant();
                if (instant.isBefore(spec.from()) || !instant.isBefore(spec.to())) {
                    continue;
                }
                if (spec.provider() != null && !spec.provider().equals(row.getField("provider"))) {
                    continue;
                }
                matchedRecords.add(row);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to scan historical candles for " + spec, e);
        }

        // Part 5 / C1: reuse the writer's own authoritative-candle-selection rules on the
        // read path -- see class javadoc.
        List<Record> authoritativeRecords = IcebergRowDeltaWriter.selectAuthoritativeCandidates(matchedRecords);
        List<QueryRow> matched = new ArrayList<>(authoritativeRecords.size());
        for (Record row : authoritativeRecords) {
            if ("S1-DERIVED-PARTIAL-V1".equals(row.getField("source_system")))
                throw new IllegalStateException("Partial constituents cannot be returned as a completed candle");
            matched.add(toQueryRow(row));
        }

        matched.sort(Comparator.comparingLong(QueryRow::bucketStartEpochMillis));
        if (matched.size() > spec.maxRows()) {
            matched = new ArrayList<>(matched.subList(0, spec.maxRows()));
            truncated = true;
        }
        return new QueryOutcome(matched, truncated, resolvedSnapshotId);
    }

    // For [from,to) on a microsecond grid both search bounds must round upward.
    private static long firstRepresentableMicros(Instant instant) {
        return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
                (instant.getNano() + 999L) / 1000L);
    }

    private static QueryRow toQueryRow(Record row) {
        OffsetDateTime bucketStart = (OffsetDateTime) row.getField("bucket_start_time");
        OffsetDateTime bucketEnd = (OffsetDateTime) row.getField("bucket_end_time");
        Object oi = row.getField("open_interest");
        return new QueryRow(
                bucketStart.toInstant().toEpochMilli(),
                bucketEnd.toInstant().toEpochMilli(),
                (BigDecimal) row.getField("open"),
                (BigDecimal) row.getField("high"),
                (BigDecimal) row.getField("low"),
                (BigDecimal) row.getField("close"),
                asLong(row.getField("volume")),
                oi == null ? null : asLong(oi),
                (String) row.getField("provider"),
                (String) row.getField("candle_interval"));
    }

    private static long asLong(Object field) {
        if (field instanceof Long l) {
            return l;
        }
        if (field instanceof Integer i) {
            return i;
        }
        throw new IllegalArgumentException("Expected numeric field, got: " + field);
    }

    /** Immutable scan scope parsed from env vars (subprocess) or built directly (tests). */
    public record QuerySpec(
            String canonicalInstrumentId, String timeframe, Instant from, Instant to,
            String provider, Long snapshotId, int maxRows
    ) {
        public static QuerySpec fromEnv(Map<String, String> env) {
            String snapshotRaw = env.get("QUERY_SNAPSHOT_ID");
            Long snapshotId = (snapshotRaw == null || snapshotRaw.isBlank() || "LATEST".equals(snapshotRaw))
                    ? null : Long.parseLong(snapshotRaw);
            String maxRowsRaw = env.get("QUERY_MAX_ROWS");
            int maxRows = (maxRowsRaw == null || maxRowsRaw.isBlank()) ? 5000 : Integer.parseInt(maxRowsRaw);
            return new QuerySpec(
                    require(env, "QUERY_CANONICAL_INSTRUMENT_ID"),
                    require(env, "QUERY_TIMEFRAME"),
                    Instant.parse(require(env, "QUERY_FROM")),
                    Instant.parse(require(env, "QUERY_TO")),
                    env.get("QUERY_PROVIDER"),
                    snapshotId,
                    maxRows);
        }

        private static String require(Map<String, String> env, String key) {
            String value = env.get(key);
            if (value == null || value.isBlank()) {
                throw new IllegalStateException("Missing required configuration: " + key);
            }
            return value;
        }
    }

    public record QueryRow(
            long bucketStartEpochMillis, long bucketEndEpochMillis, BigDecimal open, BigDecimal high,
            BigDecimal low, BigDecimal close, long volume, Long openInterest, String provider, String timeframe
    ) {
    }

    public record QueryOutcome(List<QueryRow> rows, boolean truncated, Long resolvedSnapshotId) {
    }
}
