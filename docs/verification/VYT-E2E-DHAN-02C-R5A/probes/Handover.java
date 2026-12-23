package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.observation.ObservationJournal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.*;

/** No external sockets. The fixture retains each scheduled offer even during takeover. */
public final class Handover {
    public static void main(String[] args) throws Exception {
        var a=config(Files.createTempDirectory("original-"),false);
        var b=config(Files.createTempDirectory("replacement-"),false);
        var kafka=new EmbeddedKafkaKraftBroker(1,1,a.topic());
        kafka.afterPropertiesSet();
        var brokers=kafka.getBrokersAsString();
        try(var admin=Admin.create(Map.of("bootstrap.servers",brokers));
            var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on")
                    .setServerConfig("synchronous_commit","on").setServerConfig("full_page_writes","on").start();
            var workers=Executors.newVirtualThreadPerTaskExecutor()) {
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            for(String m:List.of("V45__live_gateway_ownership","V51__typed_market_observations",
                    "V53__native_market_evidence","V54__gateway_generation"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            var original=GatewayGenerationTest.gateway(sql);
            original.initialize();
            var oldId=sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
            var successor=GatewayGenerationTest.gateway(sql);
            var oldNative=service(a,brokers);
            var permit=new CountDownLatch(1);
            var resume=new CountDownLatch(1);
            long begin;
            try(var disk=new NativeSpool(a,original::checkBatch)){
                disk.seal(List.of(capture(a,2),capture(a,3)));
                original.observeCustody(()->new LiveGatewayOwnership.Custody(disk.pending(),0,0,false));
                original.checkRegistration();
                var late=workers.submit(()->{
                    try {
                        disk.stepGroup(frames->{
                            original.checkBatch();
                            permit.countDown();
                            if(!resume.await(30,TimeUnit.SECONDS))throw new AssertionError("barrier");
                            oldNative.observeGroup(frames);
                            throw new IOException("response lost");
                        });
                        throw new AssertionError("ambiguous group retired");
                    } catch(IOException expected) { require(disk.pending()==2); }
                    return true;
                });
                require(permit.await(30,TimeUnit.SECONDS));
                // Explicitly break the operational process-fencing prerequisite to test physical overlap.
                begin=System.nanoTime();
                require(GatewayGenerationTest.fence(sql,oldId,original.generation())==1);
                for(int i=4;i<14;i++){
                    try {disk.admit(capture(a,i));throw new AssertionError("stale seal");}
                    catch(IllegalStateException | IOException expected){
                        System.out.println("OFFER "+i+" withheld "+(System.nanoTime()-begin));
                    }
                }
                successor.initialize();
                System.out.println("TAKEOVER "+(System.nanoTime()-begin));
                require(successor.generation()==2 && !original.acceptsLiveWork());
                require(1L==((Number)successor.health().getDetails().get("unresolvedPredecessors")).longValue());
                resume.countDown();
                require(late.get(30,TimeUnit.SECONDS));
                require(physical(admin,a)==2 && disk.pending()==2);
            }finally{resume.countDown();oldNative.stop();}
            var current=service(b,brokers);
            var metrics=new SimpleMeterRegistry();
            var journal=new ObservationJournal(sql,JSON);
            var listener=new NativeConfiguration().nativeListener(b,props(brokers),
                    new NativeInbox(sql,journal,b,Clock.systemUTC(),successor),metrics);
            try(var disk=new NativeSpool(b,successor::checkBatch)){
                require(disk.pending()==0);
                listener.start();
                try(var restored=new NativeSpool(a,successor::checkBatch)){
                    require(restored.pending()==2);
                    successor.checkBatch();
                    require(restored.stepGroup(current::observeGroup)==2 && restored.pending()==0);
                }
                // The synthetic oracle alone can resubmit the ten withheld obligations.
                for(int i=4;i<104;i+=2) {
                    disk.seal(List.of(capture(b,i),capture(b,i+1)));
                    successor.checkBatch();
                    require(disk.stepGroup(current::observeGroup)==2);
                    for(int j=i;j<i+2;j++)System.out.println("OFFER "+j+" "+(j<14?"recovered":"confirmed")+" "+(System.nanoTime()-begin));
                }
                require(physical(admin,b)==104);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(45)).until(()->OpenLoop.offset(admin,b)==104);
                for(String t:List.of("native_market_evidence","typed_market_observations"))
                    require(sql.queryForObject("select count(*) from "+t,Integer.class)==102);
                require(metrics.get("native.shadow.sql").tag("result","DUPLICATE").counter().count()==2);
                require(disk.pending()==0 && GatewayGenerationTest.fence(sql,oldId,1)==0);
                System.out.println("HANDOVER scheduled=102 old=2 withheld=10 recovered=10 new=90 physical=104 offset=104 sql=102 typed=102 duplicates=2 pending=0 unresolved=1 elapsedNs="+(System.nanoTime()-begin));
            }finally{listener.stop();current.stop();}
        }finally{kafka.destroy();}
    }
}
