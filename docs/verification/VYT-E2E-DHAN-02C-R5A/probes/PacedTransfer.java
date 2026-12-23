package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.observation.ObservationJournal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.file.*;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.*;

/** Independently paced private custody cutover. No provider replay capability is assumed. */
public final class PacedTransfer {
    static NativeSettings settings(Path dir) {
        var cfg=config(dir,false);
        return new NativeSettings(dir,cfg.topic(),cfg.group(),cfg.master(),1,cfg.bindings(),
                1024,4096,8192,33554432,0,64,20000,2,250,1000,4000,
                new NativeSettings.Flush(32,22000,512,true));
    }
    static void drain(NativeSpool files,LiveGatewayOwnership owner,
                      com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager manager) throws Exception {
        while(files.pending()!=0){
            owner.checkBatch();
            require(files.stepGroup(manager::observeGroup)>0);
        }
    }

    public static void main(String[] args) throws Exception {
        int rate=240, count=rate*5, cut=400;
        var first=settings(Files.createTempDirectory("first-"));
        var second=settings(Files.createTempDirectory("second-"));
        var kafka=new EmbeddedKafkaKraftBroker(1,1,first.topic());
        kafka.afterPropertiesSet();
        var brokers=kafka.getBrokersAsString();
        try(var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").setServerConfig("synchronous_commit","on")
                .setServerConfig("full_page_writes","on").start();
            var admin=Admin.create(Map.of("bootstrap.servers",brokers));
            var workers=Executors.newVirtualThreadPerTaskExecutor()){
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            for(String m:List.of("V45__live_gateway_ownership","V51__typed_market_observations",
                    "V53__native_market_evidence","V54__gateway_generation"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            var a=GatewayGenerationTest.gateway(sql);
            var b=GatewayGenerationTest.gateway(sql);
            a.initialize();
            UUID ownerId=sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
            var source=new NativeWire.Frame[count];
            for(int i=0;i<count;i++) source[i]=capture(first,i+2);
            long[] actual=new long[count],confirmed=new long[count];
            String[] outcome=new String[count];
            int inherited;
            try(var old=new NativeSpool(first,a::checkBatch)){
                a.observeCustody(()->new LiveGatewayOwnership.Custody(old.pending(),0,0,old.coverageGap()));
                var ready=new CountDownLatch(1);
                var release=new CountDownLatch(1);
                long origin=System.nanoTime();
                var buffer=new ArrayBlockingQueue<Integer>(count);
                var feed=workers.submit(()->{
                    for(int i=0;i<count;i++){
                        long due=origin+i*1_000_000_000L/rate;
                        while(System.nanoTime()<due)LockSupport.parkNanos(due-System.nanoTime());
                        actual[i]=System.nanoTime()-origin;
                        if(i==cut)release.countDown();
                        outcome[i]=i<cut?"original":ready.getCount()!=0?"withheld":"successor";
                        if(i<cut) {
                            int index=i;
                            old.defer(source[i]).whenComplete((ok,problem)->{
                                if(problem==null && Boolean.TRUE.equals(ok))confirmed[index]=System.nanoTime()-origin;
                            });
                        } else buffer.add(i);
                    }
                    return true;
                });
                require(release.await(10,TimeUnit.SECONDS));
                org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(10)).until(()->old.pending()==cut);
                old.fence();
                a.checkRegistration();
                require(GatewayGenerationTest.fence(sql,ownerId,a.generation())==1);
                a.checkRegistration();
                require(!a.acceptsLiveWork());
                long start=System.nanoTime();
                b.initialize();
                long acquisition=System.nanoTime()-start;
                require(b.generation()==2 && (long)b.health().getDetails().get("unresolvedPredecessors")==1L);
                try(var current=new NativeSpool(second,b::checkBatch)) {
                    require(current.pending()==0);
                    ready.countDown();
                    // A bounded source retains the complete tape in schedule order through the outage.
                    var obligations=new ArrayList<CompletableFuture<Void>>();
                    for(int i=cut;i<count;i++){
                        int index=buffer.poll(10,TimeUnit.SECONDS);
                        require(index==i);
                        obligations.add(current.defer(source[index]).thenAccept(ok->{
                            require(ok);
                            confirmed[index]=System.nanoTime()-origin;
                        }).toCompletableFuture());
                    }
                    require(feed.get(10,TimeUnit.SECONDS));
                    CompletableFuture.allOf(obligations.toArray(CompletableFuture[]::new)).get(10,TimeUnit.SECONDS);
                    inherited=old.pending();
                    require(inherited==cut);
                    long blocked=Arrays.stream(outcome).filter("withheld"::equals).count();
                    require(blocked>0 && blocked<count-cut);
                    for(int i=0;i<count;i++){
                        require(confirmed[i]>=actual[i]);
                        System.out.printf("PACED %d %d %d %s %d%n",i,i*1_000_000_000L/rate,actual[i],outcome[i],confirmed[i]);
                    }
                    System.out.printf("TRANSFER offered=%d old=%d withheld=%d retained=%d successorNs=%d%n",
                            count,inherited,blocked,current.pending(),acquisition);
                }
            }
            b.checkRegistration();
            var manager=service(second,brokers);
            var listener=new NativeConfiguration().nativeListener(second,props(brokers),
                    new NativeInbox(sql,new ObservationJournal(sql,JSON),second,Clock.systemUTC(),b),new SimpleMeterRegistry());
            try(var restored=new NativeSpool(first,b::checkBatch);var current=new NativeSpool(second,b::checkBatch)){
                listener.start();
                require(restored.pending()==inherited && current.pending()==count-inherited);
                drain(restored,b,manager);
                drain(current,b,manager);
                org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(30)).until(()->OpenLoop.offset(admin,second)==count);
                require(physical(admin,second)==count);
                for(String t:List.of("native_market_evidence","typed_market_observations"))
                    require(sql.queryForObject("select count(*) from "+t,Integer.class)==count);
                require(sql.queryForObject("select count(*) from native_market_evidence where (evidence#>>'{capture,frame}')::bigint <> kafka_offset+2",Integer.class)==0);
                System.out.println("TRANSFER sql=1200 typed=1200 offset=1200 orderErrors=0 pending=0");
            }finally{listener.stop();manager.stop();}
        }finally{kafka.destroy();}
    }
}
