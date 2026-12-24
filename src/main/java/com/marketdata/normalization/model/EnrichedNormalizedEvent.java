package com.marketdata.normalization.model;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.ingestion.model.RawTickType;

import java.math.BigDecimal;
import java.util.Objects;

public record EnrichedNormalizedEvent(
        NormalizedTick tick,
        RawTickType sourceTickType,
        BigDecimal dayOpen,
        BigDecimal dayHigh,
        BigDecimal dayLow,
        BigDecimal previousClose,
        Integer totalBuyQuantity,
        Integer totalSellQuantity,
        OrderBookDepth orderBookDepth,
        NormalizationContext context,
        @com.fasterxml.jackson.annotation.JsonIgnore com.marketdata.publishing.service.TickCustody.Binding admission
) {
    public EnrichedNormalizedEvent(NormalizedTick tick, RawTickType sourceTickType, BigDecimal dayOpen,
            BigDecimal dayHigh, BigDecimal dayLow, BigDecimal previousClose, Integer totalBuyQuantity,
            Integer totalSellQuantity, OrderBookDepth orderBookDepth, NormalizationContext context) {
        this(tick, sourceTickType, dayOpen, dayHigh, dayLow, previousClose, totalBuyQuantity,
                totalSellQuantity, orderBookDepth, context, null);
    }

    public EnrichedNormalizedEvent admitted(com.marketdata.publishing.service.TickCustody.Ticket ticket) {
        return new EnrichedNormalizedEvent(tick, sourceTickType, dayOpen, dayHigh, dayLow, previousClose,
                totalBuyQuantity, totalSellQuantity, orderBookDepth, context, ticket.binding());
    }

    public String admittedCanonical() {
        return admission==null ? null : admission.canonicalFor(tick);
    }

    public com.marketdata.observation.MarketObservation observation(
            com.marketdata.observation.MarketObservation.Scope scope, java.time.Instant knownAt) {
        var instrument = Objects.requireNonNull(context.instrument(), "Unresolved instrument");
        if (!scope.segment().equals(instrument.segment()) || !scope.venue().equals(instrument.exchange()))
            throw new IllegalArgumentException("Venue mismatch");
        return com.marketdata.observation.TickObservationAdapter.project(tick, scope, knownAt);
    }

    public EnrichedNormalizedEvent {
        Objects.requireNonNull(tick, "tick cannot be null");
        Objects.requireNonNull(sourceTickType, "sourceTickType cannot be null");
        Objects.requireNonNull(context, "context cannot be null");
    }
}