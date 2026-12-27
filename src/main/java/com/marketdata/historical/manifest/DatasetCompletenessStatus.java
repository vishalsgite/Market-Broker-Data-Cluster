package com.marketdata.historical.manifest;

/**
 * Initial status from chunk counters. A production {@link DatasetManifestService} also
 * requires successful coordinate reconciliation before retaining {@link #COMPLETE}.
 * <ul>
 *   <li>{@link #COMPLETE} iff {@code chunksFailed == 0 && chunksPending == 0}.</li>
 *   <li>{@link #PARTIAL} iff {@code chunksSucceeded > 0} and
 *       ({@code chunksFailed > 0} or {@code chunksPending > 0}).</li>
 *   <li>{@link #FAILED} iff {@code chunksSucceeded == 0}.</li>
 * </ul>
 */
public enum DatasetCompletenessStatus {
    COMPLETE,
    PARTIAL,
    FAILED;

    public static DatasetCompletenessStatus fromChunkCounts(int chunksSucceeded, int chunksFailed, int chunksPending) {
        if (chunksSucceeded == 0) {
            return FAILED;
        }
        if (chunksFailed == 0 && chunksPending == 0) {
            return COMPLETE;
        }
        return PARTIAL;
    }
}
