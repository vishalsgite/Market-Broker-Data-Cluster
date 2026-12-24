package com.marketdata.historical.archive;

import com.marketdata.historical.repository.ArchivePublicationCounts;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Durable transactional-outbox persistence for ALL data-lake archive publication
 * (historical backfill, live-correction, live-normal-close) -- Batch 2 (R1.10/R1.11/R1.12/
 * R1.13), generalizing the proven {@code candle_correction_outbox} pattern (which only ever
 * covered a correction's own Kafka topic, never the separate archive-topic publish).
 *
 * <p>{@link #insertPending(HistoricalArchiveRecord)} is idempotent (unique on the record's
 * deterministic {@link HistoricalArchiveRecord#computeLogicalEventId}) and, for the
 * historical-backfill and live-normal-close paths, is called from inside the SAME database
 * transaction that persists the candle itself -- a rollback removes both together, and a
 * crash after commit always leaves a recoverable {@code PENDING} row behind for
 * {@link HistoricalArchiveOutboxDispatcher} to find and publish.</p>
 */
public interface HistoricalArchiveOutboxRepository {

    /**
     * Durably records the intent to publish {@code record}, keyed by its deterministic
     * logical event id so a retried/duplicate call for the exact same logical observation is
     * a no-op, never a second row. Must run inside the caller's existing transaction (default
     * Spring proxy-based propagation) when atomicity with a candle write is required.
     *
     * @throws RuntimeException if the record cannot be durably recorded (serialization or DB
     *         failure) -- propagated deliberately so a caller relying on same-transaction
     *         atomicity with its own candle write rolls back consistently rather than silently
     *         losing archival intent for a row it believes succeeded.
     */
    void insertPending(HistoricalArchiveRecord record);

    /**
     * Atomically claims up to {@code limit} not-yet-published rows (oldest first), moving
     * them from {@code PENDING} (or a stale abandoned {@code DISPATCHING}) to
     * {@code DISPATCHING}. Uses {@code FOR UPDATE SKIP LOCKED} for safe concurrent claiming
     * across workers/instances.
     */
    List<HistoricalArchiveOutboxEntry> claimBatch(int limit);

    /**
     * Attempts to claim exactly one row by id for a low-latency "fast path" nudge. Returns
     * empty if the row is missing or already claimed/published by someone else.
     */
    Optional<HistoricalArchiveOutboxEntry> claimByLogicalEventId(UUID logicalEventId);

    /** False means lost or expired ownership. Never send after a failed renewal. */
    boolean renew(HistoricalArchiveOutboxEntry claim);

    /** Terminal on success. False means a stale completion, including a repeated acknowledgement. */
    boolean markPublished(HistoricalArchiveOutboxEntry claim);

    /**
     * Records a failed dispatch attempt. Reverts to {@code PENDING} for retry unless
     * {@code attemptCount + 1 >= maxAttempts}, in which case the row becomes terminal
     * {@code FAILED} (kept for operator visibility -- never silently dropped).
     */
    boolean markFailed(HistoricalArchiveOutboxEntry claim, String error, int maxAttempts);

    /**
     * R1.14: accurate, distinct-logical-identity publication reconciliation for one
     * historical-backfill job -- {@code attempted} is the number of distinct logical archive
     * identities ever durably recorded for this job (never inflated by retries, since
     * {@link #insertPending} is idempotent per logical id), {@code confirmed} is the subset
     * with a confirmed Kafka ack, {@code unconfirmed} is the subset that reached terminal
     * {@code FAILED} after exhausting retries. Rows still {@code PENDING}/{@code DISPATCHING}
     * are neither -- they simply keep {@code confirmed < attempted}, correctly reporting "not
     * yet ready" without being misclassified as a failure.
     */
    Optional<ArchivePublicationCounts> countsForJob(UUID sourceJobId);
}
