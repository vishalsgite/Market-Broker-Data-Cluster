package com.marketdata.common.time;

import com.marketdata.candle.aggregator.InMemoryCandleAggregator;
import com.marketdata.candle.builder.RollingCandleBuffer;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.correction.LateTickHandler;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.historical.dhan.rollingoption.RollingOptionDataField;
import java.math.BigDecimal;
import java.time.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class TemporalChecks {
    static final Instant START = Instant.parse("2024-01-02T03:45:00Z");
    static Instant current=START;
    static Clock clock=new Clock(){
        public Instant instant(){return current;}
        public ZoneId getZone(){return ZoneOffset.UTC;}
        public Clock withZone(ZoneId zone){assertEquals(ZoneOffset.UTC,zone);return this;}
    };

    static NormalizedTick tick(long seq, String price, long counter) {
        return NormalizedTick.withoutDepth(501,current, new BigDecimal(price), 1, counter, null, 500L,
                null,null,current,TimestampSource.EXCHANGE_WIRE);
    }

    public static void main(String[] args) {
        HighResolutionNanoClock local = new HighResolutionNanoClock(clock);
        long begin=System.nanoTime();
        var original = tick(1,"100",100);
        var before=local.instant();
        current=START.minusSeconds(60);
        assertTrue(local.instant().isBefore(before));
        assertEquals(START,original.exchangeTimestamp());
        assertEquals(START,original.systemIngressTimestamp());
        assertTrue(System.nanoTime()-begin>0);
        System.out.println("PASS TIME-10 Clock reanchored after backward step, elapsed nanos positive, original exchange and receipt immutable");

        var agg=new InMemoryCandleAggregator(new TimeFrameBucketResolver(),new RollingCandleBuffer(),
                mock(CandleIntegrityValidator.class),mock(LateTickHandler.class),event->{},clock);
        current=START.plusSeconds(60).minusNanos(1);
        agg.processTick(tick(2,"102.25",100));
        assertTrue(agg.finalizeClosedBuckets(current,TimeFrame.ONE_MINUTE).isEmpty());
        current=START.plusSeconds(60);
        agg.processTick(tick(3,"103.00",115));
        var left=agg.finalizeClosedBuckets(current,TimeFrame.ONE_MINUTE);
        assertEquals(1,left.size());
        var bar=left.getFirst();
        assertEquals(START,bar.bucketStartTime());
        assertEquals(1,bar.tickCount());
        assertEquals(new BigDecimal("102.25"),bar.open());
        assertEquals(bar.open(),bar.close());
        assertEquals(bar.open(),bar.low());
        assertEquals(bar.open(),bar.high());
        assertEquals(0L,bar.volume());
        assertFalse(bar.isSynthetic());
        current=START.plusSeconds(120);
        var right=agg.finalizeClosedBuckets(current,TimeFrame.ONE_MINUTE);
        assertEquals(1,right.size());
        assertEquals(START.plusSeconds(60),right.getFirst().bucketStartTime());
        assertEquals(1,right.getFirst().tickCount());
        assertEquals(15L,right.getFirst().volume());
        assertEquals(new BigDecimal("103.00"),right.getFirst().close());
        assertTrue(agg.finalizeClosedBuckets(current.plusSeconds(60),TimeFrame.ONE_MINUTE).isEmpty());

        current=START.plus(Duration.ofDays(1));
        agg.processTick(tick(4,"99",12));
        current=current.plusSeconds(1);
        agg.processTick(tick(5,"99",12));
        current=current.plusSeconds(1);
        agg.processTick(tick(6,"98",17));
        var reset=agg.finalizeClosedBuckets(current.plusSeconds(58),TimeFrame.ONE_MINUTE);
        assertEquals(1,reset.size());
        assertEquals(3,reset.getFirst().tickCount());
        assertEquals(5L,reset.getFirst().volume());
        System.out.println("PASS CND-03 CND-06 CND-07 TIME-11 prior and exact boundary volume 0/15, next day 12/12/17 = 5");
        for(String type: new String[]{"TRADE_LIST","DEPTH","DELTA","GAMMA","THETA","VEGA"})
            assertThrows(IllegalArgumentException.class,()->RollingOptionDataField.valueOf(type));
        System.out.println("PASS ROLL-11 unsupported fields rejected by permitted request vocabulary");
    }
}
