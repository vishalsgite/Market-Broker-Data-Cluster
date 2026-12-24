package com.marketdata.persistence.entity;

import com.marketdata.common.models.WireObservation;
import com.marketdata.normalization.model.TimestampSource;

import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;

/** PostgreSQL timestamptz rounds to microseconds. Retain exact Java times alongside query columns. */
public record TickProvenance(Instant receipt, Instant effectiveExchange, TimestampSource source,
                             WireObservation wire,
                             @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                             Instant exactLastTrade) implements Serializable {
    // Keep historical JSON equality for clocks already lossless in PostgreSQL.
    public TickProvenance(Instant receipt, Instant effectiveExchange, TimestampSource source, WireObservation wire) {
        this(receipt, effectiveExchange, source, wire, null);
    }

    public TickProvenance withTradeClock(Instant trade) {
        if (exactLastTrade != null && !exactLastTrade.equals(trade))
            throw new IllegalArgumentException("Conflicting trade clock evidence");
        if (trade == null || trade.getNano() % 1_000 == 0 || exactLastTrade != null) return this;
        return new TickProvenance(receipt, effectiveExchange, source, wire, trade);
    }

    public TickProvenance {
        Objects.requireNonNull(receipt);
        Objects.requireNonNull(source);
    }
}
