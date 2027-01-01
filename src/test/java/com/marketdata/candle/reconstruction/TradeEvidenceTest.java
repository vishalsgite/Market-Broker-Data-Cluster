package com.marketdata.candle.reconstruction;

import com.marketdata.calendar.service.ContractSessions.Schedule;
import com.marketdata.candle.model.MutableCandleBucket;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.candle.reconstruction.CommittedCandleStore.Observation;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TradeEvidenceTest {
    private static final Instant START = Instant.parse("2026-12-29T03:47:00Z");
    private static Schedule plan(InstrumentClass product, String step) {
        return new Schedule(null,1L,null,product,"v1",null,START,START.plusSeconds(60),
                null,null,null,null,null,null,List.of(),new BigDecimal(step));
    }
    private static Observation row(int second, int trade, String price, long volume, Long oi) {
        return new Observation(new BigDecimal(price),volume,oi,null,null,null,START.plusSeconds(second),
                START.plusSeconds(trade),1);
    }

    @Test void distinguishesQuoteFromRepeatedPriceTradesAndIndependentOi() {
        var p=plan(InstrumentClass.OPTION,"0.05");
        var stale=row(3,-57,"102.05",115,50L);
        assertTrue(TradeEvidence.select(p,START,List.of(stale),115L).trades().isEmpty());
        var events=List.of(stale,row(5,5,"102.05",116,50L),row(5,5,"102.050",117,50L),
                row(8,5,"102.05",117,0L));
        var economic=TradeEvidence.select(p,START,events,115L);
        assertNull(economic.unavailable());
        assertEquals(2,economic.trades().size());
        var candle=CommittedCandleReconstruction.computeMinute(1,START,economic.trades(),115L,START.plusSeconds(60));
        assertEquals(2,candle.tickCount());
        assertEquals(2,candle.volume());
        assertEquals(0L,candle.openInterest());
        assertEquals("UNRESOLVED_TRADE_EVIDENCE",TradeEvidence.select(p,START,List.of(stale),114L).unavailable());
        assertEquals("UNKNOWN_COUNTER_BASELINE",TradeEvidence.select(p,START,events,null).unavailable());
        assertEquals("UNRESOLVED_COUNTER",TradeEvidence.select(p,START,events,120L).unavailable());
    }

    @Test void decimalGridIsDatedAndDoesNotApplyToAnIndex() {
        var bad=row(1,1,"102.03",2,0L);
        assertEquals("PRICE_OFF_TICK_GRID",TradeEvidence.select(
                plan(InstrumentClass.OPTION,"0.050"),START,List.of(bad),0L).unavailable());
        assertNull(TradeEvidence.select(plan(InstrumentClass.OPTION,".01"),START,List.of(bad),0L).unavailable());
        assertNull(TradeEvidence.select(plan(InstrumentClass.INDEX,"0.05"),START,List.of(bad),null).unavailable());
    }

    @Test void serializedLiveLaneWithholdsUnseededAndQuoteOnlyMinutes() {
        var history=new com.marketdata.candle.builder.RollingCandleBuffer();
        var key=new com.marketdata.candle.model.CandleKey(7,START,TimeFrame.ONE_MINUTE);
        var next=new com.marketdata.candle.model.CandleKey(7,START.plusSeconds(60),TimeFrame.ONE_MINUTE);
        var end=START.plusSeconds(60);
        var t=START.plusSeconds(3);
        var price=new BigDecimal("102.05");
        var clock=com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE;
        var first=new com.marketdata.common.models.NormalizedTick(7,t,price,1,115L,null,50L,null,null,t,
                clock,null,null,null,t);
        var quote=new com.marketdata.common.models.NormalizedTick(7,t.plusSeconds(60),price,1,115L,null,51L,null,null,
                t.plusSeconds(60),clock,null,null,null,t);
        assertTrue(history.recordTick(key,end,START,t,first,START,true,100L));
        var bar=history.close(key,history.getBucket(key).orElseThrow(),v->{},true,START).orElseThrow();
        assertEquals(15L,bar.volume());
        assertEquals(1,bar.tickCount());
        assertTrue(history.recordTick(next,end.plusSeconds(60),end,t.plusSeconds(60),quote,START,true,null));
        assertTrue(history.close(next,history.getBucket(next).orElseThrow(),v->fail(),true,START).isEmpty());
        var cold=new com.marketdata.candle.builder.RollingCandleBuffer();
        assertTrue(cold.recordTick(key,end,START,t,first,START,true,null));
        assertTrue(cold.close(key,cold.getBucket(key).orElseThrow(),v->fail(),true,START).isEmpty());
    }

    @Test void aDelayedPredecessorCannotInflateTheLiveSuccessor() {
        var history=new com.marketdata.candle.builder.RollingCandleBuffer();
        var end=START.plusSeconds(60);
        var key=new com.marketdata.candle.model.CandleKey(7,START,TimeFrame.ONE_MINUTE);
        var next=new com.marketdata.candle.model.CandleKey(7,end,TimeFrame.ONE_MINUTE);
        for (int second : new int[]{1,61,59}) {
            var trade=START.plusSeconds(second);
            var value=new com.marketdata.common.models.NormalizedTick(7,trade,new BigDecimal("102.05"),1,
                    100L+second,null,50L,null,null,trade,
                    com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE,null,null,null,trade);
            boolean first=second<60;
            assertTrue(history.recordTick(first?key:next,first?end:end.plusSeconds(60),START,trade,
                    value,START,true,first ? 100L : null));
        }
        var revised=history.close(key,history.getBucket(key).orElseThrow(),v->{},true,START).orElseThrow();
        assertEquals(59,revised.volume());
        assertTrue(history.close(next,history.getBucket(next).orElseThrow(),v->fail(),true,START).isEmpty());
    }

    @Test void noOpenInterestIsDistinctFromAnObservedZero() {
        var bucket = new MutableCandleBucket(1,START,START.plusSeconds(60),TimeFrame.ONE_MINUTE);
        bucket.updateWithTick(BigDecimal.TEN,1L,null);
        assertNull(bucket.toImmutable(false).openInterest());
        bucket.updateWithTick(BigDecimal.TEN,2L,37L);
        bucket.updateWithTick(BigDecimal.TEN,3L,null);
        assertEquals(37L,bucket.toImmutable(false).openInterest());
        bucket.updateWithTick(BigDecimal.TEN,4L,0L);
        assertEquals(0L,bucket.toImmutable(true).openInterest());
    }
}
