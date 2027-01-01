package com.marketdata.candle.aggregator;

import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class MultiTimeFrameAggregator {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

    private static final Logger log = LoggerFactory.getLogger(MultiTimeFrameAggregator.class);
    private static final Duration ONE_MINUTE_DURATION = Duration.ofMinutes(1);

    private final TimeFrameBucketResolver bucketResolver;
    private final ApplicationEventPublisher eventPublisher;
    private final List<TimeFrame> liveRollupTimeFrames;

    // Tracks unique constituent 1-minute bars keyed by their exact bucketStartTime
    private final Map<String, NavigableMap<Instant, CandleBar>> rollingSubBars = new ConcurrentHashMap<>();

    public MultiTimeFrameAggregator(
            TimeFrameBucketResolver bucketResolver,
            ApplicationEventPublisher eventPublisher,
            // Extensible model (Task 2.10): the set of higher timeframes rolled up live from 1m bars
            // is configuration-driven rather than a fixed set of hardcoded rollUpToHigherFrame() calls,
            // so adding/removing a live-supported intraday timeframe never requires a code change.
            // ONE_MINUTE and ONE_DAY are intentionally excluded: 1m is the source frame itself, and
            // live 1d aggregation is deliberately not attempted here -- daily candles are derived by
            // the session-anchored historical/Flink path (SessionAwareTimeframeDerivationEngine).
            @Value("${marketdata.candle.live-rollup-timeframes:5m,15m}") String liveRollupTimeFrameCodes
    ) {
        this.bucketResolver = bucketResolver;
        this.eventPublisher = eventPublisher;
        this.liveRollupTimeFrames = Arrays.stream(liveRollupTimeFrameCodes.split(","))
                .map(String::trim)
                .filter(code -> !code.isEmpty())
                .map(TimeFrame::fromCode)
                .filter(tf -> tf != TimeFrame.ONE_MINUTE && tf != TimeFrame.ONE_DAY)
                .toList();
    }

    @EventListener
    public void onClosedOneMinuteBar(CandleBar bar1m) {
        if (bar1m == null || !bar1m.isClosed() || bar1m.timeFrame() != TimeFrame.ONE_MINUTE
                || !TimeFrame.ONE_MINUTE.spans(bar1m.bucketStartTime(),bar1m.bucketEndTime())) {
            return;
        }

        for (TimeFrame targetFrame : liveRollupTimeFrames) {
            rollUpToHigherFrame(bar1m, targetFrame);
        }
    }

    private synchronized void rollUpToHigherFrame(CandleBar bar1m, TimeFrame targetFrame) {
        var t=bar1m.bucketStartTime();
        java.util.Optional<Instant> start;
        if (sessions == null) start=bucketResolver.rollupStart(t,targetFrame);
        else {
            try {
                var plan=sessions.at(t.atZone(com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID).toLocalDate(),
                        bar1m.instrumentToken(),null,Instant.now());
                start=com.marketdata.candle.builder.TimeFrameBucketResolver.rollupStart(t,targetFrame,
                        new com.marketdata.historical.derivation.DerivationSessionBoundaryResolver.SessionBoundary(
                                plan.open(),plan.close())).filter(s->plan.permits(s,s.plus(targetFrame.getDuration())));
            } catch (com.marketdata.calendar.service.ContractSessions.MissingTerms missing) { return; }
        }
        if (start.isEmpty()) return;
        Instant higherStart = start.get();
        Instant higherEnd = higherStart.plus(targetFrame.getDuration());

        String key = bar1m.instrumentToken() + "_" + targetFrame.getCode() + "_" + higherStart.toEpochMilli();
        NavigableMap<Instant, CandleBar> subBarsByMinute = rollingSubBars.computeIfAbsent(key, k -> new TreeMap<>());

        // Deduplicate by exact 1-minute bucketStartTime (latest correction wins)
        subBarsByMinute.put(bar1m.bucketStartTime(), bar1m);

        long expectedMinutes = targetFrame.getDuration().toMinutes();

        // Trigger roll-up when we have all unique constituent minutes OR the boundary-closing minute has arrived
        if (subBarsByMinute.size() >= expectedMinutes || bar1m.bucketEndTime().equals(higherEnd)) {
            CandleBar consolidatedBar = aggregateSubBars(
                    bar1m.instrumentToken(),
                    higherStart,
                    higherEnd,
                    targetFrame,
                    subBarsByMinute,
                    expectedMinutes
            );

            rollingSubBars.remove(key);

            if (consolidatedBar.isSynthetic()) {
                log.warn("Generated PARTIAL/INCOMPLETE {} candle for token {} [{}/{} unique constituent 1m bars present]",
                        targetFrame.getCode(), bar1m.instrumentToken(), subBarsByMinute.size(), expectedMinutes);
            } else {
                log.debug("Successfully rolled up {} unique 1m bars into COMPLETE {} candle for token {}",
                        subBarsByMinute.size(), targetFrame.getCode(), bar1m.instrumentToken());
            }

            eventPublisher.publishEvent(consolidatedBar);
        }
    }

    private CandleBar aggregateSubBars(
            long instrumentToken,
            Instant start,
            Instant end,
            TimeFrame timeFrame,
            NavigableMap<Instant, CandleBar> uniqueBarsMap,
            long expectedMinutes
    ) {
        if (uniqueBarsMap.isEmpty()) {
            throw new IllegalArgumentException("Cannot aggregate empty sub-bars for timeframe: " + timeFrame);
        }

        // Verify that every single expected 1-minute slot is present and non-synthetic
        boolean allConstituentsPresentAndReal = (uniqueBarsMap.size() == expectedMinutes);
        if (allConstituentsPresentAndReal) {
            for (int i = 0; i < expectedMinutes; i++) {
                Instant expectedMinuteStart = start.plus(ONE_MINUTE_DURATION.multipliedBy(i));
                CandleBar bar = uniqueBarsMap.get(expectedMinuteStart);
                if (bar == null || bar.isSynthetic()) {
                    allConstituentsPresentAndReal = false;
                    break;
                }
            }
        }

        List<CandleBar> orderedBars = new ArrayList<>(uniqueBarsMap.values());
        CandleBar firstBar = orderedBars.get(0);
        CandleBar lastBar = orderedBars.get(orderedBars.size() - 1);

        BigDecimal open = firstBar.open();
        BigDecimal close = lastBar.close();
        BigDecimal high = orderedBars.stream().map(CandleBar::high).max(BigDecimal::compareTo).orElse(open);
        BigDecimal low = orderedBars.stream().map(CandleBar::low).min(BigDecimal::compareTo).orElse(open);
        long totalVolume = orderedBars.stream().mapToLong(CandleBar::volume).sum();
        Long latestOpenInterest = orderedBars.reversed().stream().map(CandleBar::openInterest)
                .filter(java.util.Objects::nonNull).findFirst().orElse(null);
        int totalTicks = orderedBars.stream().mapToInt(CandleBar::tickCount).sum();

        boolean markAsPartialOrSynthetic = !allConstituentsPresentAndReal;

        return new CandleBar(
                instrumentToken,
                start,
                end,
                timeFrame,
                open,
                high,
                low,
                close,
                totalVolume,
                latestOpenInterest,
                totalTicks,
                true,
                markAsPartialOrSynthetic,
                Instant.now()
        );
    }
}