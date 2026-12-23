package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.connectivity.ownership.*;
import com.marketdata.observation.ObservationJournal;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static org.mockito.Mockito.*;
import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.*;

/** Real files, real IPC, one test topic and an observation barrier at a single boundary. */
public final class FaultSignature {
    enum Delay { CONTROL, OPEN, SIZE, READ, CLOSE, AFTER_READ, REPLAY_LOCK, WRITER_LOCK, DIRECTORY,
                 OWNERSHIP, POOL, BEFORE_SEND, AFTER_ACK, OBSERVER }
    static final class Gate {
        final CountDownLatch inside=new CountDownLatch(1), release=new CountDownLatch(1);
        final AtomicBoolean once=new AtomicBoolean();
        volatile long begin;
        void entered(){
            begin=System.nanoTime();
            inside.countDown();
        }
        void pause(){
            if(!once.compareAndSet(false,true))return;
            entered();
            try{require(release.await(20,TimeUnit.SECONDS));}
            catch(InterruptedException e){Thread.currentThread().interrupt();throw new AssertionError(e);}
        }
        void await()throws Exception{require(inside.await(20,TimeUnit.SECONDS));}
    }

    static List<NativeWire.Frame> block(NativeSettings cfg,int start) {
        var result=new ArrayList<NativeWire.Frame>();
        for(int i=0;i<6;i++)result.add(capture(cfg,start+i));
        return result;
    }
    static int replay(Delay d,NativeSpool spool,Gate gate,NativeSpool.BatchSender send)throws Exception {
        if(d==Delay.AFTER_READ) {
            try(var codec=mockStatic(NativeWire.class,call->{
                if(call.getMethod().getName().equals("digest"))gate.pause();
                return call.callRealMethod();
            })){return spool.stepGroup(send);}
        }
        if(!Set.of(Delay.OPEN,Delay.SIZE,Delay.READ,Delay.CLOSE).contains(d))return spool.stepGroup(send);
        try(var fs=mockStatic(FileChannel.class,call->{
            if(!call.getMethod().getName().equals("open"))return call.callRealMethod();
            if(d==Delay.OPEN)gate.pause();
            FileChannel original=(FileChannel)call.callRealMethod();
            return mock(FileChannel.class,operation->{
                String method=operation.getMethod().getName();
                if(method.equals("size") && d==Delay.SIZE || method.equals("read") && d==Delay.READ
                        || method.equals("close") && d==Delay.CLOSE)gate.pause();
                return org.mockito.AdditionalAnswers.delegatesTo(original).answer(operation);
            });
        })){return spool.stepGroup(send);}
    }
    static long until(long target){
        long wait;
        while((wait=target-System.nanoTime())>0)LockSupport.parkNanos(wait);
        return System.nanoTime();
    }
    static void run(Delay d,int serial,NativeSettings cfg,LiveGatewayOwnership owner,
            HikariDataSource pool,RustSidecarLifecycleManager sidecar,
            JdbcTemplate sql,Admin admin,ExecutorService tasks)throws Exception {
        int first=2+126*serial;
        owner.checkRegistration();
        Gate gate=new Gate();
        var permits=new ArrayList<java.sql.Connection>();
        try(var spool=new NativeSpool(cfg,owner::checkBatch)){
            spool.seal(block(cfg,first));
            long start=System.nanoTime();
            var dispatch=new AtomicLong();
            var send=(NativeSpool.BatchSender)frames->{
                long t=System.nanoTime();
                if(d==Delay.OWNERSHIP)gate.pause();
                owner.checkBatch();
                if(d==Delay.BEFORE_SEND)gate.pause();
                var response=sidecar.observeGroup(frames);
                if(d==Delay.AFTER_ACK)gate.pause();
                dispatch.addAndGet(System.nanoTime()-t);
                return response;
            };
            if(d==Delay.POOL){
                for(int i=0;i<pool.getMaximumPoolSize();i++)permits.add(pool.getConnection());
                gate.entered();
            }
            Future<?> hold=null;
            if(d==Delay.REPLAY_LOCK || d==Delay.WRITER_LOCK || d==Delay.DIRECTORY){
                hold=tasks.submit(()->{
                    if(d==Delay.DIRECTORY){
                        try(var files=mockStatic(Files.class,call->{
                            if(call.getMethod().getName().equals("getFileStore"))gate.pause();
                            return call.callRealMethod();
                        })){spool.seal(block(cfg,first+6));}
                    }else{
                        Object monitor=d==Delay.WRITER_LOCK?spool:
                            org.springframework.test.util.ReflectionTestUtils.getField(spool,"replay");
                        synchronized(monitor){gate.pause();}
                    }
                    return null;
                });
                gate.await();
            }
            var selected=tasks.submit(()->replay(d,spool,gate,send));
            if(d==Delay.CONTROL || d==Delay.OBSERVER)gate.entered();
            gate.await();
            var offered=tasks.submit(()->{
                for(int j=d==Delay.DIRECTORY?2:1;j<=20;j++){
                    until(gate.begin+j*25_000_000L);
                    spool.seal(block(cfg,first+j*6));
                }
                return null;
            });
            long visibleAt=0;
            int max=0;
            try{
                for(int j=1;j<=5;j++){
                    until(gate.begin+j*100_000_000L);
                    max=Math.max(max,spool.pending());
                    if(d!=Delay.OBSERVER && d!=Delay.POOL && visibleAt==0 &&
                            sql.queryForObject("select count(*) from native_market_evidence",Long.class)>serial*126)
                        visibleAt=System.nanoTime()-gate.begin;
                    System.out.printf("SAMPLE %s %d %d %d %d %d%n",d,System.nanoTime()-gate.begin,spool.pending(),
                            spool.verifiedReceipts(),spool.selectionNanos(),spool.flushes());
                }
                until(gate.begin+520_000_000L);
            }finally{
                gate.release.countDown();
                for(var c:permits)c.close();
            }
            if(hold!=null)hold.get(20,TimeUnit.SECONDS);
            require(selected.get(20,TimeUnit.SECONDS)>0);
            offered.get(20,TimeUnit.SECONDS);
            long took=System.nanoTime()-start;
            long selection=spool.selectionNanos(),firstSend=dispatch.get();
            String profile=spool.profile();
            long originalPending=spool.pending();
            while(spool.pending()>0)require(spool.stepGroup(frames->{
                owner.checkBatch();
                return sidecar.observeGroup(frames);
            })>0);
            require(spool.acknowledgements()==126 && spool.retiredFrames()==126 && !spool.coverageGap());
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(()->OpenLoop.offset(admin,cfg)==first-2+126);
            for(String table:List.of("native_market_evidence","typed_market_observations"))
                require(sql.queryForObject("select count(*) from "+table,Long.class)==first-2+126);
            if(visibleAt==0)visibleAt=System.nanoTime()-gate.begin;
            System.out.printf("FAULT %s %d %d %d %d %d %d %s %s %s %d %d%n",d,took,selection,firstSend,max,
                    originalPending,visibleAt,profile.split(" ")[0],profile.split(" ")[1],profile.split(" ")[2],
                    spool.pending(),physical(admin,cfg));
        }finally{gate.release.countDown();for(var c:permits)c.close();}
    }

    public static void main(String[] args)throws Exception{
        var c=config(Files.createTempDirectory("boundary-"),false);
        var cfg=new NativeSettings(c.directory(),c.topic(),c.group(),c.master(),1,c.bindings(),
                1024,4096,8192,33554432,67108864,64,20000,2,250,1000,4000).grouped(32,22000,512);
        var kafka=new EmbeddedKafkaKraftBroker(1,1,cfg.topic());
        kafka.afterPropertiesSet();
        var brokers=kafka.getBrokersAsString();
        try(var admin=Admin.create(Map.of("bootstrap.servers",brokers));
            var pg=EmbeddedPostgres.builder().start();var data=new HikariDataSource();
            var tasks=Executors.newFixedThreadPool(4)){
            data.setMaximumPoolSize(3);
            data.setDataSource(pg.getPostgresDatabase());
            var sql=new JdbcTemplate(data);
            for(String m:List.of("V45__live_gateway_ownership","V51__typed_market_observations",
                    "V53__native_market_evidence","V54__gateway_generation"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            var owner=GatewayGenerationTest.gateway(sql);
            owner.initialize();
            var sidecar=service(cfg,brokers);
            var listener=new NativeConfiguration().nativeListener(cfg,props(brokers),
                    new NativeInbox(sql,new ObservationJournal(sql,JSON),cfg,Clock.systemUTC(),owner),new SimpleMeterRegistry());
            try {
                listener.start();
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).until(()->listener.getAssignedPartitions()!=null &&
                        !listener.getAssignedPartitions().isEmpty());
                for(Delay d:Delay.values())run(d,d.ordinal(),cfg,owner,data,sidecar,sql,admin,tasks);
            }finally{listener.stop();sidecar.stop();}
        }finally{kafka.destroy();}
    }
}
