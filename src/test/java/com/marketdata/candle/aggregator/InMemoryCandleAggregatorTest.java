package com.marketdata.candle.aggregator;

import com.marketdata.candle.builder.RollingCandleBuffer;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.correction.LateTickHandler;
import com.marketdata.candle.model.CandleKey;
import com.marketdata.candle.model.MutableCandleBucket;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verifyNoInteractions;

class InMemoryCandleAggregatorTest {

    @Test void haltLearnedBeforeWatermarkWithholdsPreviouslyOpenBucket() {
        var start=Instant.parse("2026-12-08T04:15:00Z");
        var at=start.plusSeconds(1);
        var buffer=new RollingCandleBuffer();
        var publisher=mock(ApplicationEventPublisher.class);
        var agg=new InMemoryCandleAggregator(new TimeFrameBucketResolver(),buffer,mock(CandleIntegrityValidator.class),
                mock(LateTickHandler.class),publisher,Clock.fixed(at,ZoneOffset.UTC));
        var sessions=mock(com.marketdata.calendar.service.ContractSessions.class);
        var schedule=mock(com.marketdata.calendar.service.ContractSessions.Schedule.class);
        when(sessions.at(java.time.LocalDate.of(2026,12,8),501L,null,at)).thenReturn(schedule);
        when(schedule.permits(start,start.plusSeconds(60))).thenReturn(true,false);
        when(schedule.validPrice(org.mockito.ArgumentMatchers.any())).thenReturn(true);
        org.springframework.test.util.ReflectionTestUtils.setField(agg,"sessions",sessions);
        agg.processTick(tick(at,101L));
        assertEquals(1,buffer.getAllActiveBuckets().size());
        assertEquals(0,agg.finalizeClosedBuckets(start.plusSeconds(60),TimeFrame.ONE_MINUTE).size());
        assertEquals(0,buffer.getAllActiveBuckets().size());
        verifyNoInteractions(publisher);
    }

    @Test
    void lateArrivingTickUpdatesStillOpenPreviousMinuteBucket() {
        Instant bucketStart = Instant.parse("2026-11-11T07:09:00Z");
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:10:02Z"), ZoneOffset.UTC);
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        MutableCandleBucket previousMinute = buffer.getOrCreateBucket(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE);
        previousMinute.updateWithTick(new BigDecimal("22000.00"), 100L, 15L);
        LateTickHandler lateTickHandler = mock(LateTickHandler.class);
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(),
                buffer,
                mock(CandleIntegrityValidator.class),
                lateTickHandler,
                mock(ApplicationEventPublisher.class),
                clock
        );

        aggregator.processTick(tick(bucketStart.plusSeconds(59), 110L));

        assertEquals(2, previousMinute.getTickCount());
        assertEquals(110L, previousMinute.getLastDayVolume());
        verifyNoInteractions(lateTickHandler);
    }

    @Test
    void computesOpenHighLowCloseFromKnownTickSequence() {
        Instant bucketStart = Instant.parse("2026-11-11T07:09:00Z");
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:09:30Z"), ZoneOffset.UTC);
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        LateTickHandler lateTickHandler = mock(LateTickHandler.class);
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(),
                buffer,
                mock(CandleIntegrityValidator.class),
                lateTickHandler,
                mock(ApplicationEventPublisher.class),
                clock
        );

        // Known sequence: open=100, then 105 (new high), then 95 (new low), then 102 (close)
        aggregator.processTick(tick(bucketStart.plusSeconds(1), new BigDecimal("100.00"), 10L));
        aggregator.processTick(tick(bucketStart.plusSeconds(10), new BigDecimal("105.00"), 15L));
        aggregator.processTick(tick(bucketStart.plusSeconds(20), new BigDecimal("95.00"), 25L));
        aggregator.processTick(tick(bucketStart.plusSeconds(25), new BigDecimal("102.00"), 40L));

        MutableCandleBucket bucket = buffer.getBucket(
                new CandleKey(501, bucketStart, TimeFrame.ONE_MINUTE)).orElseThrow();
        var bar = bucket.toImmutable(false);

        assertEquals(new BigDecimal("100.00"), bar.open());
        assertEquals(new BigDecimal("105.00"), bar.high());
        assertEquals(new BigDecimal("95.00"), bar.low());
        assertEquals(new BigDecimal("102.00"), bar.close());
        // Volume is accumulated as the delta between successive cumulative-day-volume
        // readings; the first tick (10) seeds the baseline and contributes no delta,
        // so bar volume = (15-10) + (25-15) + (40-25) = 30.
        assertEquals(30L, bar.volume());
        assertEquals(4, bar.tickCount());
        verifyNoInteractions(lateTickHandler);
    }

    /**
     * Regression test (Service 1 Part 1, Section B): confirms a true market-silence gap
     * (zero ticks for an entire minute, e.g. during a dead-socket outage) produces NO candle
     * row at all for that bucket - it must never be fabricated with a carried-forward price and
     * tickCount=1. A live anomaly previously observed (tick_count=1, is_synthetic=false flat
     * candles minted every minute throughout an outage with zero underlying raw ticks) was
     * traced to a stale deployed artifact predating this behaviour, not to current source: since
     * InMemoryCandleAggregator.processTick() is the sole path that creates/updates a bucket and it
     * is only invoked from real decoded ticks, finalizeClosedBuckets() can only emit a bar for a
     * bucket that was actually created by a genuine tick.
     */
    @Test
    void finalizeClosedBucketsEmitsNoCandleForAMinuteWithNoTicksAtAll() {
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:11:01Z"), ZoneOffset.UTC);
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(),
                buffer,
                mock(CandleIntegrityValidator.class),
                mock(LateTickHandler.class),
                mock(ApplicationEventPublisher.class),
                clock
        );

        // No processTick() call at all for the 07:09-07:10 or 07:10-07:11 buckets: simulates
        // a full minute (or more) of total silence, e.g. a dead WebSocket with zero frames.
        var finalized = aggregator.finalizeClosedBuckets(
                Instant.parse("2026-11-11T07:11:00Z"), TimeFrame.ONE_MINUTE);

        assertEquals(0, finalized.size(),
                "A genuinely silent minute must result in an absent row (a detectable gap), " +
                        "never a fabricated flat/carried-forward candle");
    }

    /**
     * Regression test: a bucket closed from exactly one genuine tick (e.g. a sparse index quote
     * that legitimately updates only once in a minute) must be reported as NOT synthetic and with
     * tickCount=1 - this is real, if sparse, data and must not be conflated with the fabricated
     * phantom-tick scenario above.
     */
    @Test
    void sparseSingleRealTickBucketIsNotFlaggedSynthetic() {
        Instant bucketStart = Instant.parse("2026-11-11T07:09:00Z");
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:09:30Z"), ZoneOffset.UTC);
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(),
                buffer,
                mock(CandleIntegrityValidator.class),
                mock(LateTickHandler.class),
                mock(ApplicationEventPublisher.class),
                clock
        );

        aggregator.processTick(tick(bucketStart.plusSeconds(5), new BigDecimal("25800.60"), 0L));

        var bar = buffer.getBucket(new CandleKey(501, bucketStart, TimeFrame.ONE_MINUTE))
                .orElseThrow()
                .toImmutable(true);

        assertEquals(1, bar.tickCount());
        org.junit.jupiter.api.Assertions.assertFalse(bar.isSynthetic(),
                "A single genuine tick must not be marked synthetic even though volume/price are flat");
    }

    @Test
    void usesExchangeTimeForDelayedTicksInAnOpenBucket() {
        Instant start = Instant.parse("2026-12-15T04:30:00Z");
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(), buffer, mock(CandleIntegrityValidator.class),
                mock(LateTickHandler.class), mock(ApplicationEventPublisher.class),
                Clock.fixed(start.plusSeconds(50), ZoneOffset.UTC));

        aggregator.processTick(orderedTick(start.plusSeconds(15), start.plusSeconds(25), "101", 110L, 15L));
        aggregator.processTick(orderedTick(start.plusSeconds(30), start.plusSeconds(31), "103", 135L, 18L));
        aggregator.processTick(orderedTick(start.plusSeconds(10), start.plusSeconds(33), "100", 100L, 10L));
        aggregator.processTick(orderedTick(start.plusSeconds(30), start.plusSeconds(34), "104", 140L, 19L));
        aggregator.processTick(orderedTick(start.plusSeconds(20), start.plusSeconds(35), "105", 125L, 16L));

        var bar = buffer.getBucket(new CandleKey(501, start, TimeFrame.ONE_MINUTE)).orElseThrow().toImmutable(true);
        assertEquals(new BigDecimal("100"), bar.open());
        assertEquals(new BigDecimal("104"), bar.close());
        assertEquals(new BigDecimal("105"), bar.high());
        assertEquals(new BigDecimal("100"), bar.low());
        assertEquals(40L, bar.volume());
        assertEquals(19L, bar.openInterest());
        assertEquals(5, bar.tickCount());
    }

    @Test
    void rebasesTheStillOpenSuccessorWhenThePriorMinuteReceivesALaterCumulativeReading() {
        Instant start = Instant.parse("2026-12-15T04:30:00Z");
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(), buffer, mock(CandleIntegrityValidator.class),
                mock(LateTickHandler.class), mock(ApplicationEventPublisher.class),
                Clock.fixed(start.plusSeconds(63), ZoneOffset.UTC));
        buffer.getOrCreateBucket(501, start, start.plusSeconds(60), TimeFrame.ONE_MINUTE);
        aggregator.processTick(orderedTick(start.plusSeconds(58), start.plusSeconds(58), "100", 100L, 15L));
        aggregator.processTick(orderedTick(start.plusSeconds(61), start.plusSeconds(61), "102", 130L, 18L));
        aggregator.processTick(orderedTick(start.plusSeconds(59), start.plusSeconds(62), "101", 110L, 16L));

        var previous = buffer.getBucket(new CandleKey(501, start, TimeFrame.ONE_MINUTE)).orElseThrow().toImmutable(false);
        var current = buffer.getBucket(new CandleKey(501, start.plusSeconds(60), TimeFrame.ONE_MINUTE))
                .orElseThrow().toImmutable(false);
        assertEquals(10L, previous.volume());
        assertEquals(20L, current.volume());
    }

    private NormalizedTick orderedTick(Instant exchange, Instant ingress, String price, long volume, long oi) {
        return NormalizedTick.withoutDepth(501, ingress, new BigDecimal(price), 1, volume,
                null, oi, null, null, exchange, TimestampSource.EXCHANGE_WIRE);
    }

    private NormalizedTick tick(Instant timestamp, Long volume) {
        return NormalizedTick.withoutDepth(
                501,
                timestamp,
                new BigDecimal("22000.10"),
                null,
                volume,
                null,
                null,
                null,
                null,
                timestamp,
                TimestampSource.EXCHANGE_WIRE
        );
    }

    private NormalizedTick tick(Instant timestamp, BigDecimal price, Long cumulativeVolume) {
        return NormalizedTick.withoutDepth(
                501,
                timestamp,
                price,
                null,
                cumulativeVolume,
                null,
                null,
                null,
                null,
                timestamp,
                TimestampSource.EXCHANGE_WIRE
        );
    }

    @Test
    void independentSessionGridsAndNextSessionCounterReset() {
        var start=Instant.parse("2026-01-05T03:45:00Z");
        var clock=mock(Clock.class);
        var aggregator=new InMemoryCandleAggregator(new TimeFrameBucketResolver(),new RollingCandleBuffer(),
                mock(CandleIntegrityValidator.class),mock(LateTickHandler.class),mock(ApplicationEventPublisher.class),clock);
        for(int day=0;day<2;day++) {
            var opening=start.plusSeconds(86400L*day);
            for(int minute=0;minute<375;minute++) {
                var t=opening.plusSeconds(60L*minute);
                when(clock.instant()).thenReturn(t.plusSeconds(59));
                long volume=100+45L*minute;
                int base=100+day*10+minute;
                for (int tick=0;tick<4;tick++) {
                    var at=t.plusSeconds(5L+10L*tick);
                    aggregator.processTick(orderedTick(at,at,String.valueOf(base+new int[]{0,5,-2,2}[tick]),
                            volume+new int[]{0,15,15,45}[tick],tick==3 ? 0 : 5000));
                }
                var bars=aggregator.finalizeClosedBuckets(t.plusSeconds(60),TimeFrame.ONE_MINUTE);
                assertEquals(1,bars.size());
                var bar=bars.getFirst();
                assertEquals(t,bar.bucketStartTime());
                assertEquals(t.plusSeconds(60),bar.bucketEndTime());
                assertEquals(BigDecimal.valueOf(base),bar.open());
                assertEquals(BigDecimal.valueOf(base+5),bar.high());
                assertEquals(BigDecimal.valueOf(base-2),bar.low());
                assertEquals(BigDecimal.valueOf(base+2),bar.close());
                assertEquals(45L,bar.volume());
                assertEquals(4,bar.tickCount());
                assertEquals(0L,bar.openInterest());
            }
            assertTrue(aggregator.finalizeClosedBuckets(opening.plusSeconds(22500),TimeFrame.ONE_MINUTE).isEmpty());
        }
    }

    @Test
    void fourIndependentPricesOneCounterBaselineAndZeroEndingOi() {
        var start=Instant.parse("2026-11-11T07:09:00Z");
        var buffer=new RollingCandleBuffer();
        var aggregator=new InMemoryCandleAggregator(new TimeFrameBucketResolver(),buffer,
                mock(CandleIntegrityValidator.class),mock(LateTickHandler.class),mock(ApplicationEventPublisher.class),
                Clock.fixed(start.plusSeconds(50),ZoneOffset.UTC));
        String[] prices={"100","105","98","102"};
        long[] volumes={100,115,115,145};
        for (int i=0;i<prices.length;i++) {
            var at=start.plusSeconds(10L*(i+1));
            aggregator.processTick(orderedTick(at,at,prices[i],volumes[i],i==3 ? 0 : 5000));
        }
        var bar=buffer.getBucket(new CandleKey(501,start,TimeFrame.ONE_MINUTE)).orElseThrow().toImmutable(false);
        assertEquals(new BigDecimal("100"),bar.open());
        assertEquals(new BigDecimal("105"),bar.high());
        assertEquals(new BigDecimal("98"),bar.low());
        assertEquals(new BigDecimal("102"),bar.close());
        assertEquals(45L,bar.volume());
        assertEquals(4,bar.tickCount());
        assertEquals(0L,bar.openInterest());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"0123", "2301"})
    void marketDayFinancialControlUsesEconomicOrderAndCounterDeltas(String arrival) {
        var start = Instant.parse("2026-01-05T03:45:00Z");
        var aggregator = new InMemoryCandleAggregator(new TimeFrameBucketResolver(), new RollingCandleBuffer(),
                mock(CandleIntegrityValidator.class), mock(LateTickHandler.class), mock(ApplicationEventPublisher.class),
                Clock.fixed(start.plusSeconds(59), ZoneOffset.UTC));
        String[] price = {"100", "105", "98", "102"};
        long[] volume = {100, 115, 115, 145};
        long[] oi = {500, 510, 510, 490};
        for (int p = 0; p < arrival.length(); p++) {
            int i = arrival.charAt(p) - '0';
            aggregator.processTick(orderedTick(start.plusSeconds(i), start.plusSeconds(40+p), price[i], volume[i], oi[i]));
        }
        assertEquals(0, aggregator.finalizeClosedBuckets(start.plusSeconds(60).minusNanos(1), TimeFrame.ONE_MINUTE).size());
        var result = aggregator.finalizeClosedBuckets(start.plusSeconds(60), TimeFrame.ONE_MINUTE);
        assertEquals(1, result.size());
        var bar = result.getFirst();
        assertEquals(new BigDecimal("100"), bar.open());
        assertEquals(new BigDecimal("105"), bar.high());
        assertEquals(new BigDecimal("98"), bar.low());
        assertEquals(new BigDecimal("102"), bar.close());
        assertEquals(45L, bar.volume());
        assertEquals(490L, bar.openInterest());
        assertEquals(4, bar.tickCount());
        assertEquals(0, aggregator.finalizeClosedBuckets(start.plusSeconds(120), TimeFrame.ONE_MINUTE).size());
    }

}
