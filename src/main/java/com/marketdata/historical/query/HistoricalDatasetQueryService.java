package com.marketdata.historical.query;

import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Batch 5.5 "bounded Iceberg query API": resolves a revision-specific, snapshot-pinned
 * historical candle query. The core correctness requirement this service exists to enforce is
 * that a query against a published {@link com.marketdata.historical.dataset.ResearchDatasetRevision}
 * always reads the exact Iceberg snapshot that revision's publishing job
 * actually produced — never the table's current HEAD — so a historical revision's data can
 * never silently drift as later, unrelated derivation runs commit new snapshots to the same
 * table. Scope/snapshot resolution itself lives in {@link RevisionSnapshotResolver}, shared
 * with Batch 5.6's export path.
 */
@Service
public class HistoricalDatasetQueryService {

    private static final Logger log = LoggerFactory.getLogger(HistoricalDatasetQueryService.class);

    private final RevisionSnapshotResolver snapshotResolver;
    private final IcebergHistoricalQueryClient queryClient;
    private final HistoricalProcessingMetrics metrics;
    private final int maxRowsCap;
    private final int maxDateRangeDays;

    public HistoricalDatasetQueryService(
            RevisionSnapshotResolver snapshotResolver,
            IcebergHistoricalQueryClient queryClient,
            HistoricalProcessingMetrics metrics,
            @Value("${marketdata.historical.query.max-rows:10000}") int maxRowsCap,
            @Value("${marketdata.historical.query.max-date-range-days:400}") int maxDateRangeDays
    ) {
        this.snapshotResolver = snapshotResolver;
        this.queryClient = queryClient;
        this.metrics = metrics;
        this.maxRowsCap = maxRowsCap;
        this.maxDateRangeDays = maxDateRangeDays;
    }

    public HistoricalCandleQueryOutcome query(
            UUID datasetId, UUID revisionId, UUID canonicalInstrumentId, String timeframe,
            Instant from, Instant to, int maxRows
    ) {
        long startNanos = System.nanoTime();
        try {
            HistoricalCandleQueryOutcome outcome = doQuery(datasetId, revisionId, canonicalInstrumentId, timeframe, from, to, maxRows);
            metrics.recordQueryCompleted(System.nanoTime() - startNanos, outcome.rows().size());
            return outcome;
        } catch (RuntimeException e) {
            metrics.recordQueryFailed(System.nanoTime() - startNanos);
            throw e;
        }
    }

    private HistoricalCandleQueryOutcome doQuery(
            UUID datasetId, UUID revisionId, UUID canonicalInstrumentId, String timeframe,
            Instant from, Instant to, int maxRows
    ) {
        validateRequest(from, to, maxRows);

        RevisionSnapshotResolver.Resolution resolution = snapshotResolver.resolve(
                datasetId, revisionId, canonicalInstrumentId, timeframe, from, to);
        if (resolution.isEmpty()) {
            log.info("HistoricalDatasetQueryService: empty scope for revision={} instrument={} timeframe={}; "
                    + "returning an empty (not substituted-latest) result.", revisionId, canonicalInstrumentId, timeframe);
            return new HistoricalCandleQueryOutcome(List.of(), false, null);
        }

        Long pinnedSnapshotId = resolution.pinnedSnapshotId();
        int cappedMaxRows = Math.min(maxRows, maxRowsCap);
        HistoricalCandleQueryOutcome outcome = queryClient.query(
                canonicalInstrumentId.toString(), timeframe, from, to, pinnedSnapshotId, cappedMaxRows);

        if (pinnedSnapshotId != null && outcome.resolvedSnapshotId() != null
                && !pinnedSnapshotId.equals(outcome.resolvedSnapshotId())) {
            // Defensive: the subprocess must have honored the pin; if it silently didn't, fail
            // loudly rather than risk returning data the revision never actually produced.
            throw new IcebergQueryFailedException(
                    "Iceberg query reader did not honor the pinned snapshot id (requested="
                            + pinnedSnapshotId + ", resolved=" + outcome.resolvedSnapshotId() + ")");
        }
        return outcome;
    }

    private void validateRequest(Instant from, Instant to, int maxRows) {
        if (from == null || to == null) {
            throw new InvalidHistoricalRequestException("from/to are required");
        }
        if (!from.isBefore(to)) {
            throw new InvalidHistoricalRequestException("from must be strictly before to");
        }
        long days = Duration.between(from, to).toDays();
        if (days > maxDateRangeDays) {
            throw new InvalidHistoricalRequestException(
                    "Requested date range (" + days + " days) exceeds the maximum of " + maxDateRangeDays + " days");
        }
        if (maxRows <= 0) {
            throw new InvalidHistoricalRequestException("maxRows must be positive, got " + maxRows);
        }
    }
}
