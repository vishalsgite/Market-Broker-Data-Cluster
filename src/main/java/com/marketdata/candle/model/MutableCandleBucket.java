package com.marketdata.candle.model;

import com.marketdata.observation.DeliveryWindow;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.NavigableMap;
import java.util.TreeMap;

public class MutableCandleBucket {

    private final long instrumentToken;
    private final Instant bucketStartTime;
    private final Instant bucketEndTime;
    private final TimeFrame timeFrame;

    private BigDecimal open;
    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal close;

    private record ObservationOrder(Instant eventAt, Instant ingressAt,
                                    com.marketdata.observation.Delivery delivery, int admittedIndex)
            implements Comparable<ObservationOrder> {
        @Override
        public int compareTo(ObservationOrder other) {
            int eventComparison = eventAt.compareTo(other.eventAt);
            if (eventComparison != 0) return eventComparison;
            int ingressComparison = ingressAt.compareTo(other.ingressAt);
            if (ingressComparison != 0) return ingressComparison;
            if (delivery != null || other.delivery != null) {
                if (delivery == null) return -1;
                if (other.delivery == null) return 1;
                int provider = delivery.provider().compareTo(other.delivery.provider());
                if (provider != 0) return provider;
                int generation = delivery.generation().toString().compareTo(other.delivery.generation().toString());
                if (generation != 0) return generation;
                int position = delivery.comparePosition(other.delivery);
                if (position != 0) return position;
            }
            return Integer.compare(admittedIndex, other.admittedIndex);
        }
    }

    private ObservationOrder firstPrice;
    private ObservationOrder lastPrice;
    private ObservationOrder lastOpenInterest;
    private final NavigableMap<ObservationOrder, Long> cumulativeVolumes = new TreeMap<>();
    private Long baselineVolume;
    private long barVolume = 0L;
    private Long latestOpenInterest;
    private int tickCount = 0;

    private record Contribution(BigDecimal price, Long volume, Long oi, Instant event, Instant receipt) {}
    private final DeliveryWindow<Contribution> deliveries;
    private boolean closed = false;
    private boolean tradeRequired;
    private boolean incomplete;
    private Instant lastTrade;
    private Long observedCounter;

    public MutableCandleBucket(long instrumentToken, Instant bucketStartTime, Instant bucketEndTime, TimeFrame timeFrame) {
        this(instrumentToken, bucketStartTime, bucketEndTime, timeFrame, DeliveryWindow.DEFAULT_LIMIT);
    }

    public MutableCandleBucket(long instrumentToken, Instant bucketStartTime, Instant bucketEndTime,
                               TimeFrame timeFrame, int deliveryWindow) {
        deliveries = new DeliveryWindow<>(deliveryWindow);
        this.instrumentToken = instrumentToken;
        this.bucketStartTime = bucketStartTime;
        this.bucketEndTime = bucketEndTime;
        this.timeFrame = timeFrame;
    }

    /**
     * Optional baseline seeding from previous bucket's closing cumulative volume
     * so volume traded between bucket boundary and first tick is not lost.
     */
    public synchronized void seedBaselineVolume(long previousCumulativeVolume) {
        if (this.baselineVolume == null && previousCumulativeVolume >= 0L) {
            replaceBaselineVolume(previousCumulativeVolume);
        }
    }

    public synchronized void replaceBaselineVolume(long previousCumulativeVolume) {
        if (closed || previousCumulativeVolume < 0L) return;
        if (!cumulativeVolumes.isEmpty()) {
            Long firstVolume = cumulativeVolumes.firstEntry().getValue();
            barVolume += positiveDelta(previousCumulativeVolume, firstVolume)
                    - positiveDelta(baselineVolume, firstVolume);
        }
        baselineVolume = previousCumulativeVolume;
    }

    /** The serialized live lane owns event ordering. Unknown order or baseline
     * is never retroactively guessed. A later complete minute may use the
     * separately observed closing counter even when this minute is withheld. */
    public synchronized boolean recordTradeEvidence(com.marketdata.common.models.NormalizedTick tick,
                                                     Instant eventAt) {
        if (closed) return false;
        tradeRequired = true;
        var step = TradeStep.classify(bucketStartTime,eventAt,tick.lastTradedTimestamp(),tick.lastPrice(),
                tick.totalVolume(),tick.lastTradedQuantity(),lastTrade,close,
                observedCounter == null ? baselineVolume : observedCounter);
        observedCounter = tick.totalVolume();
        if (step == TradeStep.QUOTE) {
            if (tick.openInterest()!=null && tick.openInterest()>=0) latestOpenInterest=tick.openInterest();
        } else if (step != TradeStep.TRADE) {
            incomplete = true;
        } else if (!incomplete && tryUpdateWithTick(tick.lastPrice(),tick.totalVolume(),tick.openInterest(),
                eventAt,tick.systemIngressTimestamp(),
                tick.wireObservation()==null ? null : tick.wireObservation().delivery())) {
            lastTrade=tick.lastTradedTimestamp();
        }
        return true;
    }

    /** A predecessor changed after this live bucket had already used its counter.
     * Ordered committed reconstruction is required to re-establish the baseline. */
    public synchronized void invalidateTradeBaseline() {
        if (tradeRequired) incomplete = true;
    }

    public synchronized boolean withholdTradeBar() {
        return tradeRequired && (incomplete || tickCount == 0);
    }

    public synchronized void updateWithTick(BigDecimal price, Long cumulativeDayVolume, Long openInterest) {
        if (!tryUpdateWithTick(price, cumulativeDayVolume, openInterest, bucketStartTime, bucketStartTime)) {
            throw new IllegalStateException("Attempted to update a closed candle bucket: " + bucketStartTime);
        }
    }

    public synchronized boolean tryUpdateWithTick(BigDecimal price, Long cumulativeDayVolume, Long openInterest,
                                                  Instant eventAt, Instant ingressAt) {
        return tryUpdateWithTick(price, cumulativeDayVolume, openInterest, eventAt, ingressAt, null);
    }

    public synchronized boolean tryUpdateWithTick(BigDecimal price, Long cumulativeDayVolume, Long openInterest,
                                                   Instant eventAt, Instant ingressAt,
                                                   com.marketdata.observation.Delivery delivery) {
        if (closed) return false;

        var contribution = new Contribution(price, cumulativeDayVolume, openInterest, eventAt, ingressAt);
        var status = deliveries.inspect(delivery, contribution, java.util.Objects::equals);
        if (status == DeliveryWindow.Status.REPEAT) return false;
        if (status != DeliveryWindow.Status.NEW) throw new IllegalStateException("Candle delivery " + status);
        deliveries.record(delivery, contribution);

        // Provider exchange time may tie within a second. Use observed ingress order,
        // then the instrument lane's admission order if ingress clocks also tie.
        var order = new ObservationOrder(eventAt, ingressAt, delivery, tickCount);
        if (firstPrice == null || order.compareTo(firstPrice) < 0) {
            open = price;
            firstPrice = order;
        }
        if (lastPrice == null || order.compareTo(lastPrice) > 0) {
            close = price;
            lastPrice = order;
        }
        high = high == null ? price : high.max(price);
        low = low == null ? price : low.min(price);

        if (cumulativeDayVolume != null && cumulativeDayVolume >= 0) {
            var previous = cumulativeVolumes.lowerEntry(order);
            var next = cumulativeVolumes.higherEntry(order);
            Long before = previous == null ? baselineVolume : previous.getValue();
            Long after = next == null ? null : next.getValue();
            // Inserting a delayed observation replaces the single surrounding delta.
            barVolume += positiveDelta(before, cumulativeDayVolume)
                    + positiveDelta(cumulativeDayVolume, after) - positiveDelta(before, after);
            cumulativeVolumes.put(order, cumulativeDayVolume);
        }

        if (openInterest != null && openInterest >= 0
                && (lastOpenInterest == null || order.compareTo(lastOpenInterest) > 0)) {
            latestOpenInterest = openInterest;
            lastOpenInterest = order;
        }
        tickCount++;
        return true;
    }

    private static long positiveDelta(Long before, Long after) {
        return before != null && after != null && after >= before ? after - before : 0L;
    }

    public synchronized CandleBar toImmutable(boolean markClosed) {
        if (markClosed) {
            this.closed = true;
        }

        BigDecimal safeOpen = this.open != null ? this.open : BigDecimal.ZERO;
        BigDecimal safeHigh = this.high != null ? this.high : safeOpen;
        BigDecimal safeLow = this.low != null ? this.low : safeOpen;
        BigDecimal safeClose = this.close != null ? this.close : safeOpen;

        // FIXED: 13th parameter in CandleBar is 'isSynthetic'.
        // A bucket built from real ticks (tickCount > 0) is NOT synthetic (false).
        boolean syntheticFlag = (this.tickCount == 0);

        return new CandleBar(
                this.instrumentToken,
                this.bucketStartTime,
                this.bucketEndTime,
                this.timeFrame,
                safeOpen,
                safeHigh,
                safeLow,
                safeClose,
                this.barVolume,
                this.latestOpenInterest,
                this.tickCount,
                this.closed,
                syntheticFlag,
                Instant.now()
        );
    }

    public long getInstrumentToken() { return instrumentToken; }
    public Instant getBucketStartTime() { return bucketStartTime; }
    public Instant getBucketEndTime() { return bucketEndTime; }
    public TimeFrame getTimeFrame() { return timeFrame; }
    public synchronized boolean isClosed() { return closed; }
    public synchronized int getTickCount() { return tickCount; }
    public synchronized BigDecimal getClose() { return close; }
    public synchronized Long getLatestOpenInterest() { return latestOpenInterest; }
    public synchronized boolean hasObservedVolume() { return !cumulativeVolumes.isEmpty(); }
    public synchronized long getLastDayVolume() {
        if (tradeRequired) return observedCounter==null ? -1L : observedCounter;
        var last = cumulativeVolumes.lastEntry();
        return last != null ? last.getValue() : baselineVolume != null ? baselineVolume : -1L;
    }
}