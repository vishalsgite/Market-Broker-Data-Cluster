package com.marketdata.historical.model;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

public record HistoricalCandleRecord(
        long instrumentToken,
        Instant bucketStartTime,
        Instant bucketEndTime,
        HistoricalInterval interval,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        Long openInterest,
        String sourceProvider
) {
    public HistoricalCandleRecord(
            long instrumentToken,
            Instant bucketStartTime,
            Instant bucketEndTime,
            HistoricalInterval interval,
            BigDecimal open,
            BigDecimal high,
            BigDecimal low,
            BigDecimal close,
            long volume,
            Long openInterest
    ) {
        this(instrumentToken, bucketStartTime, bucketEndTime, interval, open, high, low, close,
                volume, openInterest, "KITE");
    }

    public HistoricalCandleRecord {
        Objects.requireNonNull(bucketStartTime, "bucketStartTime cannot be null");
        Objects.requireNonNull(bucketEndTime, "bucketEndTime cannot be null");
        Objects.requireNonNull(interval, "interval cannot be null");
        Objects.requireNonNull(open, "open price cannot be null");
        Objects.requireNonNull(high, "high price cannot be null");
        Objects.requireNonNull(low, "low price cannot be null");
        Objects.requireNonNull(close, "close price cannot be null");
        Objects.requireNonNull(sourceProvider, "sourceProvider cannot be null");
        if (sourceProvider.isBlank() || sourceProvider.length() > 32) {
            throw new IllegalArgumentException("sourceProvider must be nonblank and at most 32 characters");
        }
        if (instrumentToken <= 0) {
            throw new IllegalArgumentException("instrumentToken must be positive");
        }
        if (!com.marketdata.candle.model.TimeFrame.declared(interval.name(), sourceProvider)
                .spans(bucketStartTime, bucketEndTime, sourceProvider)) {
            throw new IllegalArgumentException("Invalid historical interval width");
        }
        if (volume < 0 || (openInterest != null && openInterest < 0)) {
            throw new IllegalArgumentException("volume and open interest cannot be negative");
        }
        // V2 market_candles prices are NUMERIC(18,6). Reject before a writer or
        // archive could disagree with PostgreSQL's implicit rounding.
        for (var price : java.util.List.of(open, high, low, close)) {
            var exact = price.stripTrailingZeros();
            if (exact.scale() > 6 || (long) exact.precision() - exact.scale() > 12)
                throw new IllegalArgumentException("Historical price exceeds NUMERIC(18,6)");
        }
        if (open.signum() < 0 || high.signum() < 0 || low.signum() < 0 || close.signum() < 0
                || high.compareTo(open) < 0 || high.compareTo(close) < 0 || high.compareTo(low) < 0
                || low.compareTo(open) > 0 || low.compareTo(close) > 0) {
            throw new IllegalArgumentException("Invalid historical OHLC values");
        }
    }

    /** Acquisition time bounds completion. It does not prove original source availability. */
    public void requireCompletedAt(Instant received) {
        if (bucketEndTime.isAfter(received)) {
            throw new IllegalArgumentException("Historical candle still in progress");
        }
    }
}
