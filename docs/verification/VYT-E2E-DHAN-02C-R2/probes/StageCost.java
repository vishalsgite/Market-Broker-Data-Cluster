package com.marketdata.rustsidecar.nativefeed;

import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import com.marketdata.observation.Delivery;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;

/** Same forced write implementation for both modes. Measures service cost without scheduler or broker. */
public final class StageCost {
    static final com.sun.management.ThreadMXBean bean =
            (com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();

    static void emit(String stage, int calls,long[] times,long cpu,long mem,long bytes,long files) {
        long alloc=bean.getCurrentThreadAllocatedBytes()-mem;
        long cost=bean.getCurrentThreadCpuTime()-cpu;
        Arrays.sort(times);
        System.out.printf("STAGE %s %d %d %d %d %d %d %d %d %d%n",stage,calls,OpenLoop.pct(times,50),
                OpenLoop.pct(times,95),OpenLoop.pct(times,99),OpenLoop.pct(times,100),cost/calls,alloc/calls,bytes,files);
    }

    static void measure(int size,int repeats)throws Exception{
        var roster=new ArrayList<NativeSettings.Binding>();
        for(int i=1;i<=48;i++)
            roster.add(new NativeSettings.Binding("DHAN",i,2,new UUID(1,i),"X","S",0));
        var dir=Files.createTempDirectory("offline-stage-");
        var cfg=new NativeSettings(dir,"offline-stage","isolated",new UUID(2,3),1,roster,
                1024,4096,8192,33554432,67108864,64,20000,2,250,1000,4000).grouped(size,1200,128);
        try(var spool=new NativeSpool(cfg)){
            var data=new ArrayList<List<Frame>>();
            var times=new long[size*repeats];
            long cpu=bean.getCurrentThreadCpuTime(),mem=bean.getCurrentThreadAllocatedBytes();
            for(int i=0;i<times.length;i++){
                int id=i%48+1;
                if(i%size==0)data.add(new ArrayList<>());
                byte[] raw=OpenLoop.sample(id,i,"mixed");
                long t=System.nanoTime();
                var frame=Frame.of(cfg,"dhan","test-"+id,raw,new Delivery.Capture(new UUID(1,1),i+1),
                        Instant.ofEpochSecond(1750000000,i),i);
                times[i]=System.nanoTime()-t;
                data.getLast().add(frame);
            }
            emit("frame"+size,times.length,times,cpu,mem,0,0);
            times=new long[repeats];
            cpu=bean.getCurrentThreadCpuTime();
            mem=bean.getCurrentThreadAllocatedBytes();
            for(int i=0;i<repeats;i++){
                long t=System.nanoTime();
                var results=spool.seal(data.get(i));
                times[i]=System.nanoTime()-t;
                for(boolean success:results)if(!success)throw new AssertionError();
            }
            if(spool.pending()!=size*repeats || spool.flushes()!=repeats)throw new AssertionError();
            emit("force"+size,size*repeats,times,cpu,mem,spool.bytes(),spool.flushes());
        }
        long t=System.nanoTime();
        try(var recovered=new NativeSpool(cfg)){
            if(recovered.pending()!=size*repeats)throw new AssertionError();
            System.out.printf("INDEX records=%d group=%d elapsedUs=%d%n",size*repeats,size,(System.nanoTime()-t)/1000);
        }
    }

    public static void main(String[] args)throws Exception{
        measure(1,32);
        measure(8,4);
        measure(1,1024);
        measure(8,128);
    }
}
