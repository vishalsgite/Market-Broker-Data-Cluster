package com.marketdata.candle.repository;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.model.TimeFrame;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface CandleRepository {
    void upsert(CandleBar candle);
    void upsertBatch(Collection<CandleBar> candles);

    /**
     * R1.10: atomic variant of {@link #upsert} for a single closed 1-minute candle that
     * additionally records durable archival intent in the SAME database transaction as the
     * candle persistence itself. Unlike historical backfill (which has an existing chunk-retry
     * loop to fall back on), the live-normal-candle path has no retry wrapper -- losing the
     * in-memory {@code CandleBar} on any failure here means the information is gone forever --
     * so true same-transaction atomicity (not just idempotent retry) is required.
     *
     * <p>The default implementation (for any non-JDBC implementor/test double that does not
     * override it) simply delegates to {@link #upsert}, preserving prior behavior exactly -- no
     * archival intent is recorded, matching what would have happened before this method
     * existed.</p>
     */
    default void upsertWithArchiveIntent(CandleBar candle) {
        upsert(candle);
    }

    /** Locks the persisted predecessor for the lifetime of the caller's correction transaction. */
    Optional<CandleBar> findForCorrection(long instrumentToken, Instant bucket, TimeFrame timeFrame);
    default Optional<java.util.UUID> liveCorrectionIdentity(CandleBar candle) { return Optional.empty(); }
    List<CandleBar> findHistoricalRange(long instrumentToken, Instant from, Instant to, TimeFrame timeFrame);
    void saveCorrection(CandleCorrectionRecord correctionRecord);

    /**
     * Applies a correction to an existing persisted candle, incrementing its
     * {@code correction_sequence} ordinal atomically in the same statement (Phase 5.2:
     * the minimum backward-compatible metadata needed for deterministic authoritative-row
     * selection downstream in the Iceberg archive -- see
     * {@code docs/service-1-phase5/PHASE_5_2_DATA_CONSISTENCY_CORRECTIONS.md} section 3).
     * Unlike {@link #upsert}/{@link #upsertBatch} (the normal live-build path, which never
     * touches this column), this method must only be called for a row that is already
     * known to exist (the caller -- {@code CandleCorrectionEngine} -- already verified this).
     *
     * @return the new {@code correction_sequence} value after the increment.
     * @throws IllegalStateException if no matching row exists to correct.
     */
    int applyCorrection(CandleBar correctedCandle);

    /** Evidence for a historical projection onto the existing single-provider candle stream. */
    record ReplayBinding(java.util.UUID canonical, java.time.Instant storedAt) {}
    default Optional<ReplayBinding> replayBinding(CandleBar candle) { return Optional.empty(); }
}
