package com.marketdata.historical.archive;

import java.util.UUID;

/**
 * A single claimed row from {@code historical_archive_outbox}, ready for
 * {@link HistoricalArchiveOutboxDispatcher} to attempt publication.
 */
public record HistoricalArchiveOutboxEntry(
        UUID logicalEventId,
        HistoricalArchiveRecord payload,
        int attemptCount,
        long claimGeneration
) {
}
