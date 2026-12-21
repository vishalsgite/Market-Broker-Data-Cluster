package com.marketdata.rustsidecar.nativefeed;


import com.marketdata.observation.Delivery;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import java.nio.file.*;
import java.io.*;
import java.net.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;

/** Child JVM dies after sync. Next process sends a frame, waits for Kafka, discards the uncorrelated reply. */
public class CrashProbe {
    static NativeSettings settings(Path dir) {
        return new NativeSettings(dir,"native-crash","isolated",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,new UUID(1,2),"X","S",0)),
                1024,4096,100,409600,0,1,2000,10,100,500,2000);
    }
    static Frame input(NativeSettings s){
        byte[] oi={5,12,0,2,1,0,0,0,7,0,0,0};
        return Frame.of(s,"dhan","fixture",oi,new Delivery.Capture(new UUID(5,6),7),
                Instant.ofEpochSecond(1750000000,123456789),8);
    }
    static long end(Admin admin,NativeSettings s)throws Exception{
        var key=new TopicPartition(s.topic(),0);
        return admin.listOffsets(Map.of(key,OffsetSpec.latest())).partitionResult(key).get(10,TimeUnit.SECONDS).offset();
    }
    public static void main(String[] args)throws Exception{
        if(args.length==2 && args[0].equals("child")){
            var s=settings(Path.of(args[1]));
            if(!new NativeSpool(s).admit(input(s)))throw new AssertionError();
            Runtime.getRuntime().halt(19);
        }
        var s=settings(Files.createTempDirectory("native-crash-"));
        var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "@"+args[0],CrashProbe.class.getName(),"child",s.directory().toString()).inheritIO().start();
        if(child.waitFor()!=19)throw new AssertionError();
        var kafka=new EmbeddedKafkaKraftBroker(1,1,s.topic());
        kafka.afterPropertiesSet();
        try(var admin=Admin.create(Map.of("bootstrap.servers",kafka.getBrokersAsString()))){
            var manager=CustodyRate.start(s,kafka.getBrokersAsString());
            try(var spool=new NativeSpool(s)){
                if(spool.pending()!=1)throw new AssertionError();
                try {
                    spool.step(f->{
                        if(!f.equals(input(s)))throw new AssertionError();
                        // The Java transport publishes the request but no retirement callback is installed.
                        try {
                            var field=manager.getClass().getDeclaredField("client");
                            field.setAccessible(true);
                            var client=(com.marketdata.rustsidecar.client.RustSidecarClient)
                                    ((java.util.concurrent.atomic.AtomicReference<?>)field.get(manager)).get();
                            client.send(new ControlMessage.Observe("lost",f.capture(),f.payload()));
                            long limit=System.nanoTime()+TimeUnit.SECONDS.toNanos(20);
                            while(end(admin,s)<1 && System.nanoTime()<limit)Thread.sleep(20);
                            if(end(admin,s)!=1)throw new AssertionError();
                            manager.currentProcessForTesting().destroyForcibly().waitFor();
                        } catch(Exception e){throw new AssertionError(e);}
                        throw new IOException("No tracked confirmation");
                    });
                    throw new AssertionError();
                } catch(IOException expected){if(spool.pending()!=1)throw new AssertionError();}
            }finally{manager.stop();}
            var restart=CustodyRate.start(s,kafka.getBrokersAsString());
            try(var spool=new NativeSpool(s)){
                var results=new java.util.concurrent.atomic.AtomicInteger();
                var fail=new java.util.concurrent.atomic.AtomicInteger();
                Runnable replay=()->{
                    try{ if(spool.step(restart::observe))results.incrementAndGet(); }
                    catch(Exception e){fail.incrementAndGet();}
                };
                var a=Thread.startVirtualThread(replay);
                var b=Thread.startVirtualThread(replay);
                a.join();b.join();
                if(results.get()!=1 || fail.get()!=0 || spool.pending()!=0 || end(admin,s)!=2)throw new AssertionError();
                System.out.println("CRASH childExit=19 pendingAfterKill=1 physical=2 replayWinners=1 pending=0");
            }finally{restart.stop();}
        }finally{kafka.destroy();}
    }
}
