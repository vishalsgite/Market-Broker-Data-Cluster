package com.marketdata.dhan;

import java.math.BigDecimal;
import java.util.UUID;
import com.marketdata.observation.*;
import com.marketdata.candle.model.*;
import static com.marketdata.dhan.HybridSelectionTest.*;
import static com.marketdata.dhan.HybridSelection.State;
import static com.marketdata.dhan.HybridPolicy.Source.DHAN;
import static org.junit.jupiter.api.Assertions.*;

public class EligibilityChecks {
    public static void main(String[] args) {
        var first=full(DHAN,1,1,1,100,1_000_000);
        var accepted=full(DHAN,2,2,2,102,1_000_010);
        var old=full(DHAN,3,3,1,99,1_000_010);
        var start=retained(State.EMPTY,1,first);
        price(start,DHAN,100);
        var current=retained(start.next(),2,accepted,first);
        price(current,DHAN,102);
        var after=retained(current.next(),3,old,accepted,first);
        price(after,DHAN,102);
        var day=retained(after.next(),86401,old,accepted,first);
        assertTrue(day.selected().isEmpty());
        price(after,DHAN,102);
        assertThrows(IllegalArgumentException.class,()->new MarketObservation.Clocks(T,T.minusNanos(1),T,null,T));
        System.out.println("PASS TIME-06 TIME-08 TIME-16 prices 100/102/delayed 99 remain 102, previous-session inputs withheld");
        var bucket=new MutableCandleBucket(257,T,T.plusSeconds(60),TimeFrame.ONE_MINUTE);
        var generation=new UUID(1,2);
        int[] keys={1,2,1,3};
        int[] expected={1,2,2,3};
        for(int i=0;i<keys.length;i++){
            var id=new Delivery("KITE",generation,keys[i],0,0);
            var px=keys[i]==2?102:100;
            bucket.tryUpdateWithTick(BigDecimal.valueOf(px),145L,490L,T,T,id);
            assertEquals(expected[i],bucket.getTickCount());
        }
        var result=bucket.toImmutable(true);
        assertEquals(BigDecimal.valueOf(102),result.high());
        assertEquals(BigDecimal.valueOf(100),result.close());
        assertEquals(0L,result.volume());
        System.out.println("PASS CND-09 A B A C same timestamp and C=A values gave 1/2/2/3 effects, volume 0");
    }
}
