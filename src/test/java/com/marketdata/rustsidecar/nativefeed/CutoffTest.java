package com.marketdata.rustsidecar.nativefeed;

import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class CutoffTest {
    @Test void firstBurstRequiresActualCoordinates(){
        long[] due=new long[10300];
        for(int i=0;i<due.length;i++)due[i]=Cutoff.scheduled(i,1030,64);
        int actual=Cutoff.before(due,1_000_000_000);
        assertEquals(1088,actual);
        assertEquals(96,actual-992);
        assertNotEquals(1030-992,actual-992);
    }
    @Test void delayedQueryCannotCreditHistoricalCutoffs(){
        long second=1_000_000_000;
        assertArrayEquals(new int[]{2,3,1,1},Cutoff.lag(new long[]{0,1,second,second},
                new long[]{second,2*second,2*second,Long.MAX_VALUE},4));
        assertArrayEquals(new int[]{1,1,1,0},Cutoff.lag(new long[]{1},new long[]{3*second+1},4));
    }
    @Test void sameWindowCanNeverProveStability(){
        int[] a={1,2,3,4,5,100,101,102,103,104};
        assertEquals(0,java.util.Arrays.stream(a).limit(10).sum()-java.util.Arrays.stream(a).skip(a.length-10).sum());
        assertEquals(99,Cutoff.growth(a).orElseThrow());
        assertTrue(Cutoff.growth(new int[1]).isEmpty());
        assertTrue(Cutoff.growth(new int[0]).isEmpty());
        assertEquals(64.1,Cutoff.growth(new int[]{0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,641}).orElseThrow());
    }
    @ParameterizedTest @ValueSource(ints={0,1,63,64,65,123,1030,10300})
    void directCountingOracle(int size){
        var random=new Random(4200+size);
        for(int iteration=0;iteration<50;iteration++){
            int rate=iteration%3==0?1030:1+random.nextInt(2048);
            int burst=iteration%2==0?64:1;
            long[] due=new long[size], observed=new long[size];
            int[] expected=new int[20];
            for(int i=0;i<size;i++){
                due[i]=Cutoff.scheduled(i,rate,burst);
                long exact=(long)(i/burst)*burst*1_000_000_000L/rate;
                assertEquals(exact,due[i]);
                long delay=random.nextLong(5_000_000_000L)+(i%4)*1000;
                observed[i]=i%47==0?Long.MAX_VALUE:exact+delay;
                for(int s=1;s<=expected.length;s++)
                    if(exact<s*1_000_000_000L && observed[i]>=s*1_000_000_000L)expected[s-1]++;
            }
            assertArrayEquals(expected,Cutoff.lag(due,observed,20));
        }
    }
}
