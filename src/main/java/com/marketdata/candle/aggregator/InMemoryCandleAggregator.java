package com.marketdata.candle.aggregator;

import com.marketdata.candle.builder.RollingCandleBuffer;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.correction.LateTickHandler;
import com.marketdata.candle.model.*;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.models.NormalizedTick;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

@Component
public class InMemoryCandleAggregator implements CandleAggregator {

    private static final Logger log = LoggerFactory.getLogger(InMemoryCandleAggregator.class);

    private final TimeFrameBucketResolver bucketResolver;
    private final RollingCandleBuffer candleBuffer;
    private final CandleIntegrityValidator validator;
    private final LateTickHandler lateTickHandler;
    private final ApplicationEventPublisher eventPublisher;
    private final Clock clock;

    public InMemoryCandleAggregator(
            TimeFrameBucketResolver bucketResolver,
            RollingCandleBuffer candleBuffer,
            CandleIntegrityValidator validator,
            LateTickHandler lateTickHandler,
            ApplicationEventPublisher eventPublisher,
            Clock clock
    ) {
        this.bucketResolver = bucketResolver;
        this.candleBuffer = candleBuffer;
        this.validator = validator;
        this.lateTickHandler = lateTickHandler;
        this.eventPublisher = eventPublisher;
        this.clock = clock;
    }

    @org.springframework.beans.factory.annotation.Value("${marketdata.candle.committed-reconstruction:false}")
    private boolean committedReconstruction;

    @org.springframework.beans.factory.annotation.Value("${marketdata.quality.max-staleness-ms:10000}")
    private Long exchangeBudgetMillis;

    @Override
    public void processTick(NormalizedTick tick) {
        if (committedReconstruction) return;
        if (tick.wireObservation() != null && tick.wireObservation().delivery() != null) {
            Instant cutoff = clock.instant();
            if (exchangeBudgetMillis == null || exchangeBudgetMillis < 0
                    || tick.timestampSource() != com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE
                    || tick.exchangeTimestamp() == null || tick.exchangeTimestamp().isAfter(tick.systemIngressTimestamp())
                    || tick.systemIngressTimestamp().isAfter(cutoff)
                    || tick.exchangeTimestamp().isBefore(cutoff.minusMillis(exchangeBudgetMillis))) return;
        }
        Instant eventTime = tick.exchangeTimestamp() != null ? tick.exchangeTimestamp() : tick.systemIngressTimestamp();
        TimeFrame baseFrame = TimeFrame.ONE_MINUTE;

        Instant bucketStart = bucketResolver.resolveFloorBucket(eventTime, baseFrame);
        Instant bucketEnd = bucketStart.plus(baseFrame.getDuration());

        CandleKey key = new CandleKey(tick.instrumentToken(), bucketStart, baseFrame);
        MutableCandleBucket bucket = candleBuffer.getBucket(key).orElse(null);

        Instant currentMinuteFloor = bucketResolver.resolveFloorBucket(clock.instant(), baseFrame);
        if (bucket == null && bucketStart.isBefore(currentMinuteFloor)) {
            lateTickHandler.handleLateArrivingTick(tick, key);
            return;
        }

        // getOrCreateBucket automatically seeds the bucket's startingDayVolume from the previous bucket's closing volume
        if (bucket == null) {
            bucket = candleBuffer.getOrCreateBucket(tick.instrumentToken(), bucketStart, bucketEnd, baseFrame);
        }
        if (!bucket.tryUpdateWithTick(tick.lastPrice(), tick.totalVolume(), tick.openInterest(),
                eventTime, tick.systemIngressTimestamp(),
                tick.wireObservation() == null ? null : tick.wireObservation().delivery())) {
            if (bucket.isClosed()) lateTickHandler.handleLateArrivingTick(tick, key);
            return;
        }

        // Record latest cumulative day volume for the current IST session
        candleBuffer.recordObservedCumulativeVolume(key, eventTime, tick.systemIngressTimestamp(), tick.totalVolume());
    }

    @Override
    public List<CandleBar> finalizeClosedBuckets(Instant watermarkThreshold, TimeFrame timeFrame) {
        List<CandleBar> finalizedBars = new ArrayList<>();
        Map<CandleKey, MutableCandleBucket> activeBuckets = candleBuffer.getAllActiveBuckets();

        for (Map.Entry<CandleKey, MutableCandleBucket> entry : activeBuckets.entrySet().stream()
                .sorted(Comparator.comparing(entry -> entry.getKey().bucketStartTime())).toList()) {
            CandleKey key = entry.getKey();
            MutableCandleBucket bucket = entry.getValue();

            boolean matchesTimeFrame = (key.timeFrame() == timeFrame);
            boolean reachesWatermark = (bucket.getBucketEndTime().isBefore(watermarkThreshold)
                    || bucket.getBucketEndTime().equals(watermarkThreshold));

            if (matchesTimeFrame && reachesWatermark) {
                CandleBar closedBar = bucket.toImmutable(true);
                validator.validateOrThrow(closedBar);

                candleBuffer.archiveAndEvict(key, closedBar);
                finalizedBars.add(closedBar);

                eventPublisher.publishEvent(closedBar);
            }
        }

        if (!finalizedBars.isEmpty()) {
            log.info("Watermark trigger finalized {} candles for frame: {}", finalizedBars.size(), timeFrame.getCode());
        }

        return finalizedBars;
    }
}