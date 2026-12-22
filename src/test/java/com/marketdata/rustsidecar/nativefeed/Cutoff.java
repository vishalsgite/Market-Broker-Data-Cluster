package com.marketdata.rustsidecar.nativefeed;

import java.util.Arrays;
import java.util.OptionalDouble;

/** Benchmark time coordinates are monotonic nanoseconds relative to first scheduled send. */
public final class Cutoff {
    private Cutoff() {}

    public static long scheduled(int index,int rate,int group) {
        if (index<0 || rate<=0 || group<=0) throw new IllegalArgumentException();
        return (index-index%group)*1_000_000_000L/rate;
    }

    /** Strictly before the exclusive end. Equal coordinates belong to the following interval. */
    public static int before(long[] sorted,long end) {
        int lo=0,hi=sorted.length;
        while(lo<hi) {
            int mid=(lo+hi)>>>1;
            if(sorted[mid]<end) lo=mid+1;
            else hi=mid;
        }
        return lo;
    }

    public static int[] lag(long[] schedule,long[] visible,int seconds) {
        if (schedule.length!=visible.length) throw new IllegalArgumentException();
        var ordered=visible.clone();
        for(int i=0;i<ordered.length;i++){
            if (i>0 && schedule[i]<schedule[i-1] || ordered[i]<schedule[i]) throw new IllegalArgumentException();
        }
        Arrays.sort(ordered);
        int[] result=new int[seconds];
        for(int s=0;s<seconds;s++) {
            long end=(s+1)*1_000_000_000L;
            result[s]=before(schedule,end)-before(ordered,end);
        }
        return result;
    }

    public static OptionalDouble growth(int[] samples) {
        int width=Math.min(10,samples.length/2);
        if(width==0)return OptionalDouble.empty();
        long difference=0;
        for(int i=0;i<width;i++)
            difference+=(long)samples[samples.length-width+i]-samples[i];
        return OptionalDouble.of((double)difference/width);
    }
}
