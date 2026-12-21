package com.marketdata.quality.model;

import com.marketdata.normalization.model.TimestampSource;

import java.math.BigDecimal;
import java.time.Instant;

public record TickSanityState(
        long instrumentToken,
        BigDecimal lastPrice,
        Long totalVolume,
        Long openInterest,
        Instant lastExchangeTimestamp,
        Instant lastReliableExchangeTimestamp,
        Instant lastIngressTimestamp,
        TimestampSource timestampSource,
        long tickSequenceNumber
) {
    public static TickSanityState initial(long token) {
        return new TickSanityState(token, BigDecimal.ZERO, null, null, null, null, null, null, 0L);
    }

    public TickSanityState next(BigDecimal newPrice, Long newVolume, Long newOi, Instant newTimestamp,
                                Instant ingressTimestamp, TimestampSource source) {
        return new TickSanityState(
                this.instrumentToken,
                newPrice,
                newVolume,
                newOi,
                newTimestamp,
                source == TimestampSource.EXCHANGE_WIRE && newTimestamp != null
                        ? newTimestamp : this.lastReliableExchangeTimestamp,
                ingressTimestamp,
                source,
                this.tickSequenceNumber + 1
        );
    }
}