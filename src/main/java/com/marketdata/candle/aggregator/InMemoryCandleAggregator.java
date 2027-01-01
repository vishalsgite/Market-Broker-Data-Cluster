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
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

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
        Instant continuousFrom=null;
        boolean tradeRequired=false;
        Long opening=null;
        if (sessions != null) {
            var day=eventTime.atZone(com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID).toLocalDate();
            try {
                var scope=sessions.at(day,tick.instrumentToken(),null,clock.instant());
                var start=eventTime.truncatedTo(java.time.temporal.ChronoUnit.MINUTES);
                if (!scope.permits(start,start.plusSeconds(60)) || !scope.validPrice(tick.lastPrice())) return;
                continuousFrom=scope.continuousFrom(start);
                tradeRequired=scope.tradeRequired();
                var wire=tick.wireObservation();
                if (tradeRequired && start.equals(scope.open()) && wire!=null && wire.delivery()!=null) {
                    opening=sessions.openingCounter(scope,wire.delivery().provider(),wire.delivery().generation(),
                            wire.masterVersion(),clock.instant());
                }
            } catch (com.marketdata.calendar.service.ContractSessions.MissingTerms missing) { return; }
        }
        TimeFrame baseFrame = TimeFrame.ONE_MINUTE;

        Instant bucketStart = bucketResolver.resolveFloorBucket(eventTime, baseFrame);
        Instant bucketEnd = bucketStart.plus(baseFrame.getDuration());

        CandleKey key = new CandleKey(tick.instrumentToken(), bucketStart, baseFrame);
        Instant currentMinuteFloor = bucketResolver.resolveFloorBucket(clock.instant(), baseFrame);
        if (!candleBuffer.recordTick(key,bucketEnd,currentMinuteFloor,eventTime,tick,continuousFrom,
                tradeRequired,opening)) {
            // Late quote packets cannot establish a financial correction. The committed
            // worker and approved review path can inspect the complete counter order.
            if (!tradeRequired) lateTickHandler.handleLateArrivingTick(tick, key);
            else log.warn("Late trade requires ordered reconstruction for {}",key);
        }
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
                Instant continuousFrom=null;
                boolean permitted=true;
                if (sessions!=null) {
                    var start=key.bucketStartTime();
                    var day=start.atZone(com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID).toLocalDate();
                    try {
                        var plan=sessions.at(day,key.instrumentToken(),null,clock.instant());
                        permitted=plan.permits(start,bucket.getBucketEndTime());
                        continuousFrom=plan.continuousFrom(start);
                    } catch (com.marketdata.calendar.service.ContractSessions.MissingTerms unavailable) {
                        permitted=false;
                    }
                }
                CandleBar closedBar = candleBuffer.close(key, bucket, validator::validateOrThrow,permitted,continuousFrom)
                        .orElse(null);
                if (closedBar == null) continue;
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