package com.marketdata.candle.builder;

import com.marketdata.observation.DeliveryWindow;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleKey;
import com.marketdata.candle.model.MutableCandleBucket;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.common.constants.MarketTimeConstants;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Comparator;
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

    private record ObservedVolume(Instant eventAt, Instant ingressAt, long amount) {
        boolean isBefore(Instant event, Instant ingress) {
            int marketOrder = eventAt.compareTo(event);
            return marketOrder < 0 || (marketOrder == 0 && !ingressAt.isAfter(ingress));
        }

        LocalDate tradingDate() {
            return eventAt.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate();
        }
    }

    private final Map<Long, ObservedVolume> latestVolume = new ConcurrentHashMap<>(4096);

    public MutableCandleBucket getOrCreateBucket(
            long token,
            Instant bucketStart,
            Instant bucketEnd,
            TimeFrame timeFrame
    ) {
        CandleKey key = new CandleKey(token, bucketStart, timeFrame);
        return activeBuckets.computeIfAbsent(key, k -> {
            MutableCandleBucket newBucket = new MutableCandleBucket(token, bucketStart, bucketEnd, timeFrame, deliveryWindow);
            LocalDate bucketTradingDate = bucketStart.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate();
            ObservedVolume previous = latestVolume.get(token);
            if (previous != null && bucketTradingDate.equals(previous.tradingDate())
                    && previous.eventAt().isBefore(bucketStart)) {
                newBucket.seedBaselineVolume(previous.amount());
            }
            return newBucket;
        });
    }

    public void recordObservedCumulativeVolume(
            CandleKey key, Instant eventAt, Instant ingressAt, Long cumulativeDayVolume) {
        if (cumulativeDayVolume == null || cumulativeDayVolume < 0) return;
        ObservedVolume current = new ObservedVolume(eventAt, ingressAt, cumulativeDayVolume);
        ObservedVolume latest = latestVolume.compute(key.instrumentToken(),
                (token, previous) -> previous == null || previous.isBefore(eventAt, ingressAt) ? current : previous);
        if (current == latest || !current.tradingDate().equals(latest.tradingDate())) return;

        // A prior-minute update can arrive while its successor is still open.
        // Carry the last event-ordered cumulative reading into that successor.
        MutableCandleBucket preceding = activeBuckets.get(key);
        if (preceding == null) return;
        activeBuckets.entrySet().stream()
                .filter(entry -> entry.getKey().instrumentToken() == key.instrumentToken()
                        && entry.getKey().timeFrame() == key.timeFrame()
                        && entry.getKey().bucketStartTime().isAfter(key.bucketStartTime())
                        && entry.getKey().bucketStartTime().atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate()
                                .equals(current.tradingDate()))
                .min(Comparator.comparing(entry -> entry.getKey().bucketStartTime()))
                .ifPresent(entry -> entry.getValue().replaceBaselineVolume(preceding.getLastDayVolume()));
    }

    public Optional<MutableCandleBucket> getBucket(CandleKey key) {
        return Optional.ofNullable(activeBuckets.get(key));
    }

    public void archiveAndEvict(CandleKey key, CandleBar finalizedBar) {
        activeBuckets.remove(key);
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