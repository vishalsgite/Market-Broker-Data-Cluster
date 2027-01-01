package com.marketdata.candle.builder;

import com.marketdata.observation.DeliveryWindow;
import com.marketdata.common.models.NormalizedTick;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.UUID;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleKey;
import com.marketdata.candle.model.MutableCandleBucket;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.common.constants.MarketTimeConstants;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class RollingCandleBuffer {
    @org.springframework.beans.factory.annotation.Value("${marketdata.quality.delivery-window:64}")
    private int deliveryWindow = DeliveryWindow.DEFAULT_LIMIT;

    // (instrumentToken + bucketStart + timeFrame) -> Mutable Active Bucket
    private final Map<CandleKey, MutableCandleBucket> activeBuckets = new ConcurrentHashMap<>(8192);

    // Latest finalized closed candle per instrument token
    private final Map<Long, CandleBar> lastFinalizedCandles = new ConcurrentHashMap<>(4096);

    private record Owner(LocalDate day, String provider, UUID generation, UUID master, Instant continuousFrom) {
        static Owner of(Instant start, NormalizedTick tick, Instant continuousFrom) {
            var wire = tick == null ? null : tick.wireObservation();
            var delivery = wire == null ? null : wire.delivery();
            return new Owner(start.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate(),
                    delivery == null ? null : delivery.provider(), delivery == null ? null : delivery.generation(),
                    wire == null ? null : wire.masterVersion(),continuousFrom);
        }
    }

    private record SeriesKey(long token, TimeFrame frame) {}
    private record Open(Owner owner, MutableCandleBucket bucket) {}
    private static final class Series {
        final NavigableMap<Instant, Open> open = new TreeMap<>();
        Instant closedThrough;
        Owner previous;
        long closingVolume = -1;
    }

    private final Map<SeriesKey, Series> series = new ConcurrentHashMap<>();

    private Series series(CandleKey key) {
        return series.computeIfAbsent(new SeriesKey(key.instrumentToken(), key.timeFrame()), ignored -> new Series());
    }

    public MutableCandleBucket getOrCreateBucket(long token, Instant start, Instant end, TimeFrame frame) {
        var key = new CandleKey(token, start, frame);
        Series history = series(key);
        synchronized (history) {
            return open(history, key, end, Owner.of(start, null,null));
        }
    }

    private MutableCandleBucket open(Series history, CandleKey key, Instant end, Owner owner) {
        Instant start = key.bucketStartTime();
        var current = history.open.get(start);
        if (current != null) {
            if (!current.owner.equals(owner)) throw new IllegalStateException("Conflicting candle owner");
            return current.bucket;
        }
        var bucket = new MutableCandleBucket(key.instrumentToken(), start, end, key.timeFrame(), deliveryWindow);
        var prior = history.open.lowerEntry(start);
        if (prior != null && owner.equals(prior.getValue().owner)
                && (owner.continuousFrom==null || prior.getValue().bucket.getBucketEndTime().equals(start))) {
            bucket.seedBaselineVolume(prior.getValue().bucket.getLastDayVolume());
        } else if (prior == null && owner.equals(history.previous)
                && (owner.continuousFrom==null || history.closedThrough.plus(key.timeFrame().getDuration()).equals(start))) {
            bucket.seedBaselineVolume(history.closingVolume);
        }
        history.open.put(start, new Open(owner, bucket));
        activeBuckets.put(key, bucket);
        return bucket;
    }

    /** Returns false only for a closed or unopenable late bucket. Never calls external handlers under lock. */
    public boolean recordTick(CandleKey key, Instant end, Instant floor, Instant eventTime, NormalizedTick tick) {
        return recordTick(key,end,floor,eventTime,tick,null);
    }

    public boolean recordTick(CandleKey key, Instant end, Instant floor, Instant eventTime, NormalizedTick tick,
                              Instant continuousFrom) {
        return recordTick(key,end,floor,eventTime,tick,continuousFrom,false,null);
    }

    public boolean recordTick(CandleKey key, Instant end, Instant floor, Instant eventTime, NormalizedTick tick,
                              Instant continuousFrom, boolean tradeRequired, Long opening) {
        Series history = series(key);
        synchronized (history) {
            var start = key.bucketStartTime();
            if (history.closedThrough != null && !start.isAfter(history.closedThrough)) return false;
            if (start.isBefore(floor) && !history.open.containsKey(start)) return false;
            var owner = Owner.of(start, tick,continuousFrom);
            var bucket = open(history, key, end, owner);
            if (tradeRequired) {
                if (opening!=null) bucket.seedBaselineVolume(opening);
                long prior = bucket.getLastDayVolume();
                boolean accepted = bucket.recordTradeEvidence(tick,eventTime);
                if (prior != bucket.getLastDayVolume()) {
                    var next = history.open.get(end);
                    if (next != null && owner.equals(next.owner)) next.bucket.invalidateTradeBaseline();
                }
                return accepted;
            }
            if (!bucket.tryUpdateWithTick(tick.lastPrice(), tick.totalVolume(), tick.openInterest(),
                    eventTime, tick.systemIngressTimestamp(),
                    tick.wireObservation() == null ? null : tick.wireObservation().delivery()))
                return !bucket.isClosed();

            // The bucket owns the complete event/receipt/delivery order. Never use
            // the latest callback argument as a proxy for its ordered close.
            if (tick.totalVolume() != null && tick.totalVolume() >= 0 && start.isBefore(history.open.lastKey())) {
                long close = bucket.getLastDayVolume();
                for (var following : history.open.tailMap(start, false).values()) {
                    if (!owner.equals(following.owner)) break;
                    following.bucket.replaceBaselineVolume(close);
                    if (following.bucket.hasObservedVolume()) break;
                }
            }
            return true;
        }
    }

    public Optional<MutableCandleBucket> getBucket(CandleKey key) {
        return Optional.ofNullable(activeBuckets.get(key));
    }

    /** Finalize under the same series lock as successor rebasing. Concurrent sweeps publish once. */
    public Optional<CandleBar> close(CandleKey key, MutableCandleBucket expected,
                                     java.util.function.Consumer<CandleBar> validate) {
        return close(key,expected,validate,true,null);
    }

    public Optional<CandleBar> close(CandleKey key, MutableCandleBucket expected,
                                     java.util.function.Consumer<CandleBar> validate,
                                     boolean permitted, Instant continuousFrom) {
        var history = series(key);
        synchronized (history) {
            if (activeBuckets.get(key) != expected || !key.bucketStartTime().equals(history.open.firstKey()))
                return Optional.empty();
            // A newly known halt can invalidate an open candidate and its counter lineage.
            // Source observations remain immutable for reviewed reconstruction.
            if (!permitted || !java.util.Objects.equals(continuousFrom,history.open.firstEntry().getValue().owner.continuousFrom)) {
                history.open.pollFirstEntry();
                history.previous = null;
                history.closingVolume = -1;
                history.closedThrough = key.bucketStartTime();
                activeBuckets.remove(key,expected);
                return Optional.empty();
            }
            if (expected.withholdTradeBar()) {
                history.previous = history.open.pollFirstEntry().getValue().owner;
                history.closingVolume = expected.getLastDayVolume();
                history.closedThrough = key.bucketStartTime();
                activeBuckets.remove(key,expected);
                return Optional.empty();
            }
            CandleBar bar = expected.toImmutable(true);
            validate.accept(bar);
            archiveAndEvict(key, bar);
            return Optional.of(bar);
        }
    }

    public void archiveAndEvict(CandleKey key, CandleBar finalizedBar) {
        var history = series(key);
        synchronized (history) {
            var closed = history.open.remove(key.bucketStartTime());
            if (closed == null) return;
            history.previous = closed.owner;
            history.closingVolume = closed.bucket.getLastDayVolume();
            history.closedThrough = key.bucketStartTime();
            activeBuckets.remove(key, closed.bucket);
        }
        lastFinalizedCandles.merge(key.instrumentToken(), finalizedBar,
                (old, newer) -> newer.bucketStartTime().isAfter(old.bucketStartTime()) ? newer : old);
    }

    public Optional<CandleBar> getLastFinalizedCandle(long token) {
        return Optional.ofNullable(lastFinalizedCandles.get(token));
    }

    public Map<CandleKey, MutableCandleBucket> getAllActiveBuckets() {
        return activeBuckets;
    }
}