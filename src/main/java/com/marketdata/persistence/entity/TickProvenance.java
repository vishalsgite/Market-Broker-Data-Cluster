package com.marketdata.persistence.entity;

import com.marketdata.common.models.WireObservation;
import com.marketdata.normalization.model.TimestampSource;

import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;

/** PostgreSQL timestamptz rounds to microseconds. Retain exact Java times alongside query columns. */
public record TickProvenance(Instant receipt, Instant effectiveExchange, TimestampSource source,
                             WireObservation wire) implements Serializable {
    public TickProvenance {
        Objects.requireNonNull(receipt);
        Objects.requireNonNull(source);
    }
}
