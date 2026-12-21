package com.marketdata.subscription.selection;

import com.marketdata.common.models.DepthEntry;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.OrderBookDepth;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
public class InMemoryMarketObservationProvider implements MarketObservationProvider {

    private record Entry(LiquidityObservation quote, com.marketdata.observation.Delivery delivery,
                         java.util.UUID master) {
        Entry select(Entry next) {
            if (!quote.source().equals(next.quote.source()) || next.quote.observedAt().isBefore(quote.observedAt()))
                return this;
            if (delivery == null) return next;
            return next.delivery != null && delivery.generation().equals(next.delivery.generation())
                    && java.util.Objects.equals(master, next.master)
                    && next.delivery.comparePosition(delivery) > 0 ? next : this;
        }
    }

    private final ConcurrentMap<Long, Entry> latest = new ConcurrentHashMap<>();

    // Normalization publishes the enriched event after validation. A partial quote cannot
    // replace a book or refresh its age. Do not promote fallback clocks to exchange evidence.
    @EventListener
    public void onAccepted(com.marketdata.normalization.model.EnrichedNormalizedEvent event) {
        NormalizedTick tick = event.tick();
        if (tick.marketDepth() != null && tick.exchangeTimestamp() != null
                && tick.timestampSource() == com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE) {
            onTick(tick);
        }
    }

    public void onTick(NormalizedTick tick) {
        if (tick == null) return;
        var wire = tick.wireObservation();
        if (wire != null && wire.delivery() != null && (tick.exchangeTimestamp() == null
                || tick.timestampSource() != com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE
                || tick.exchangeTimestamp().isAfter(tick.systemIngressTimestamp()))) return;
        OrderBookDepth depth = tick.marketDepth();
        DepthEntry bid = firstUsable(depth == null ? null : depth.bids());
        DepthEntry ask = firstUsable(depth == null ? null : depth.asks());
        LiquidityObservation observation = new LiquidityObservation(
                nonNegative(tick.totalVolume()),
                nonNegative(tick.openInterest()),
                nonNegative(tick.oiDayHigh()),
                nonNegative(tick.oiDayLow()),
                tick.totalBuyQuantity() == null ? null : nonNegative(tick.totalBuyQuantity().longValue()),
                tick.totalSellQuantity() == null ? null : nonNegative(tick.totalSellQuantity().longValue()),
                bid == null ? null : positive(bid.price()),
                bid == null ? null : nonNegative((long) bid.quantity()),
                ask == null ? null : positive(ask.price()),
                ask == null ? null : nonNegative((long) ask.quantity()),
                tick.exchangeTimestamp() != null && tick.exchangeTimestamp().isBefore(tick.systemIngressTimestamp())
                        ? tick.exchangeTimestamp() : tick.systemIngressTimestamp(),
                tick.exchangeTimestamp(),
                tick.wireObservation() != null && tick.wireObservation().delivery() != null
                        ? tick.wireObservation().delivery().provider() + "_WEBSOCKET" : "KITE_WEBSOCKET",
                depth != null
        );
        latest.merge(tick.instrumentToken(), new Entry(observation, wire == null ? null : wire.delivery(),
                wire == null ? null : wire.masterVersion()), Entry::select);
    }

    @Override
    public Optional<LiquidityObservation> latest(long instrumentToken) {
        return Optional.ofNullable(latest.get(instrumentToken)).map(Entry::quote);
    }

    private static DepthEntry firstUsable(DepthEntry[] entries) {
        if (entries == null) return null;
        for (DepthEntry entry : entries) {
            if (entry != null && entry.quantity() > 0 && positive(entry.price()) != null) return entry;
        }
        return null;
    }

    private static Long nonNegative(Long value) {
        return value != null && value >= 0 ? value : null;
    }

    private static BigDecimal positive(BigDecimal value) {
        return value != null && value.compareTo(BigDecimal.ZERO) > 0 ? value : null;
    }
}
