package com.marketdata.rustsidecar.nativefeed;


import com.marketdata.observation.Delivery;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.*;
import java.util.*;
import java.time.*;
import java.lang.management.ManagementFactory;

public class CustodyRate {
    static RustSidecarLifecycleManager start(NativeSettings cfg, String destination) throws Exception {
        int port;
        try (ServerSocket s = new ServerSocket(0)) { port = s.getLocalPort(); }
        var props = new RustSidecarProperties(true,Path.of("rust/target/debug/rust-sidecar").toAbsolutePath().toString(),
                "127.0.0.1",port,destination,"unused",Duration.ofSeconds(12),Duration.ofSeconds(20),0,null,null);
        var manager = new RustSidecarLifecycleManager(props,e->{});
        manager.configureShadow(cfg);
        manager.start();
        try {
            for (int i=0;i<200 && manager.currentState()!=RustSidecarLifecycleManager.State.HEALTHY;i++) Thread.sleep(50);
            manager.pushMappingSnapshot(1,List.of(new ControlMessage.MappingEntry("dhan",8589934593L,
                    cfg.bindings().getFirst().canonical().toString())));
            manager.markMappingSynced();
            return manager;
        } catch (Exception ex) {manager.stop(); throw ex;}
    }

    static long pct(long[] times, int p) {return times[(times.length*p-1)/100]/1000;}
    public static void main(String[] args) throws Exception {
        Path dir=Files.createTempDirectory("custody-");
        var cfg=new NativeSettings(dir,"native-rate","isolated",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,new UUID(1,2),"X","S",0)),
                1024,4096,2500,10240000,0,1,2000,10,100,500,2000);
        var bean=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        var id=Thread.currentThread().threadId();
        byte[] oi={5,12,0,2,1,0,0,0,0,0,0,0};
        int closed;
        try(ServerSocket s=new ServerSocket(0)){closed=s.getLocalPort();}
        try(var spool=new NativeSpool(cfg)){
            spool.admit(NativeWire.Frame.of(cfg,"dhan","simulation",oi,Delivery.accept(),Instant.now(),System.nanoTime()));
            var missing=start(cfg,"127.0.0.1:"+closed);
            try{
                try {spool.step(missing::observe); throw new AssertionError("false acknowledgement");}
                catch(IOException expected){if(spool.pending()!=1)throw new AssertionError();}
                System.out.println("COST unavailable=1 pending=1");
            }finally{missing.stop();}
        }
        var broker=new EmbeddedKafkaKraftBroker(1,1,cfg.topic());
        broker.afterPropertiesSet();
        try(var spool=new NativeSpool(cfg)){
            var manager=start(cfg,broker.getBrokersAsString());
            try{
                if(!spool.step(manager::observe))throw new AssertionError();
                for(int n:new int[]{25,100,250,500,1000,1030,1200,2000}){
                    long[] delays=new long[n],sync=new long[n];
                    long bytes=0, cpu=bean.getCurrentThreadCpuTime(),alloc=bean.getThreadAllocatedBytes(id);
                    int late=0;
                    long start=System.nanoTime();
                    for(int i=0;i<n;i++){
                        long due=n==2000?start:start+i*1000000000L/n;
                        long wait=due-System.nanoTime();
                        if(wait>0)java.util.concurrent.locks.LockSupport.parkNanos(wait);
                        long before=System.nanoTime();
                        if(!spool.admit(NativeWire.Frame.of(cfg,"dhan","simulation",oi,Delivery.accept(),
                                Instant.now(),before)))throw new AssertionError();
                        sync[i]=System.nanoTime()-before;
                        bytes+=spool.bytes();
                        if(!spool.step(manager::observe))throw new AssertionError();
                        long end=System.nanoTime();
                        delays[i]=end-due;
                        if(end-start>1000000000L)late++;
                    }
                    long elapsed=System.nanoTime()-start;
                    cpu=bean.getCurrentThreadCpuTime()-cpu;
                    alloc=bean.getThreadAllocatedBytes(id)-alloc;
                    Arrays.sort(delays);Arrays.sort(sync);
                    System.out.printf("COST durable %d %d %d %d %d %d %d %d %d %d %d %d %d%n",
                        n,n-late,late,elapsed/1000000,pct(delays,50),pct(delays,95),pct(delays,99),pct(delays,100),
                        pct(sync,99),bytes/n,alloc/n,cpu/1000000,spool.pending());
                }
                for(int i=0;i<250;i++)spool.admit(NativeWire.Frame.of(cfg,"dhan","simulation",oi,Delivery.accept(),
                        Instant.now(),System.nanoTime()));
                long size=spool.bytes(),start=System.nanoTime();
                while(spool.step(manager::observe)){}
                System.out.printf("COST backlog=250 bytes=%d replayMs=%d pending=%d totalAck=%d%n",
                         size,(System.nanoTime()-start)/1000000,spool.pending(),spool.acknowledgements());
            } finally {manager.stop();}
        } finally {broker.destroy();}
    }
}
