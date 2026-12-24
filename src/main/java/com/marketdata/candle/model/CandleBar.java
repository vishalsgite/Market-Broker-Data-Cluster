package com.marketdata.candle.model;

import java.math.BigDecimal;
import java.time.Instant;

public record CandleBar(
        long instrumentToken,
        Instant bucketStartTime,
        Instant bucketEndTime,
        TimeFrame timeFrame,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        Long openInterest,
        int tickCount,
        boolean isClosed,
        boolean isSynthetic,
        Instant generatedAt
) {
    public static CandleBar createSyntheticGap(
            long instrumentToken,
            Instant bucketStart,
            Instant bucketEnd,
            TimeFrame timeFrame,
            BigDecimal lastPrice,
            Long currentOi
    ) {
        return new CandleBar(
                instrumentToken,
                bucketStart,
                bucketEnd,
                timeFrame,
                lastPrice,
                lastPrice,
                lastPrice,
                lastPrice,
                0L,
                currentOi,
                0,
                true,
                true,
                Instant.now()
        );
    }

    /** Provisional bars stay distinct. Only closed bars can supply final values. */
    public boolean hasCompletionEvidence() {
        return isClosed && generatedAt != null && bucketStartTime != null && bucketEndTime != null
                && timeFrame != null && bucketEndTime.equals(bucketStartTime.plus(timeFrame.getDuration()))
                && !generatedAt.isBefore(bucketEndTime);
    }
}
