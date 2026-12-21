package com.marketdata.quality.deduplication;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.WireObservation;
import com.marketdata.common.models.OrderBookDepth;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class MemoryBoundedTickDeduplicator implements TickDeduplicator {

    // One exact snapshot per admitted instrument. Ingress time belongs to delivery.
    private final ConcurrentHashMap<Long, NormalizedTick> lastAccepted = new ConcurrentHashMap<>(4096);
    private final int maxTrackedInstruments;

    @Autowired
    public MemoryBoundedTickDeduplicator(
            @Value("${marketdata.quality.max-tracked-instruments:262144}") int maxTrackedInstruments) {
        if (maxTrackedInstruments <= 0) {
            throw new IllegalArgumentException("marketdata.quality.max-tracked-instruments must be positive");
        }
        this.maxTrackedInstruments = maxTrackedInstruments;
    }

    public MemoryBoundedTickDeduplicator() {
        this(262144);
    }

    @Override
    public boolean isDuplicate(NormalizedTick tick) {
        NormalizedTick previous = lastAccepted.get(tick.instrumentToken());
        return sameBusiness(previous, tick);
    }

    public static boolean sameDelivery(NormalizedTick previous, NormalizedTick tick) {
        return previous.instrumentToken() == tick.instrumentToken()
                && previous.systemIngressTimestamp().equals(tick.systemIngressTimestamp())
                && Objects.equals(previous.wireObservation(), tick.wireObservation()) && sameBusiness(previous, tick);
    }

    private static boolean sameBusiness(NormalizedTick previous, NormalizedTick tick) {
        return previous != null
                && Objects.equals(previous.lastPrice(), tick.lastPrice())
                && Objects.equals(previous.lastTradedQuantity(), tick.lastTradedQuantity())
                && Objects.equals(previous.totalVolume(), tick.totalVolume())
                && Objects.equals(previous.averagePrice(), tick.averagePrice())
                && Objects.equals(previous.openInterest(), tick.openInterest())
                && Objects.equals(previous.oiDayHigh(), tick.oiDayHigh())
                && Objects.equals(previous.oiDayLow(), tick.oiDayLow())
                && Objects.equals(previous.totalBuyQuantity(), tick.totalBuyQuantity())
                && Objects.equals(previous.totalSellQuantity(), tick.totalSellQuantity())
                && previous.timestampSource() == tick.timestampSource()
                && Objects.equals(previous.exchangeTimestamp(), tick.exchangeTimestamp())
                && Objects.equals(previous.lastTradedTimestamp(), tick.lastTradedTimestamp())
                && sameWire(previous.wireObservation(), tick.wireObservation())
                && sameDepth(previous.marketDepth(), tick.marketDepth());
    }

    @Override
    public void recordAccepted(NormalizedTick tick) {
        long token = tick.instrumentToken();
        NormalizedTick snapshot = tick; // immutable through nested depth
        if (lastAccepted.replace(token, snapshot) != null) {
            return;
        }
        synchronized (lastAccepted) {
            if (!lastAccepted.containsKey(token) && lastAccepted.size() >= maxTrackedInstruments) {
                throw new IllegalStateException("Deduplication state capacity reached");
            }
            lastAccepted.put(token, snapshot);
        }
    }

    @Override
    public void clear() {
        synchronized (lastAccepted) {
            lastAccepted.clear();
        }
    }

    // Packet position, transport and receipt are not business fields.
    private static boolean sameWire(WireObservation previous, WireObservation current) {
        return previous == current || (previous != null && current != null
                && Objects.equals(previous.protocol(), current.protocol())
                && sameSource(previous.delivery(), current.delivery())
                && Objects.equals(previous.masterVersion(), current.masterVersion())
                && Objects.equals(previous.fields(), current.fields()));
    }

    private static boolean sameSource(com.marketdata.observation.Delivery a,
                                      com.marketdata.observation.Delivery b) {
        return a == b || (a != null && b != null && a.provider().equals(b.provider())
                && a.generation().equals(b.generation()));
    }

    private static boolean sameDepth(OrderBookDepth previous, OrderBookDepth current) {
        return previous == current || (previous != null && previous.sameLevels(current));
    }
}
