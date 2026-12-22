package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.observation.*;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.net.ServerSocket;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.LockSupport;
import java.nio.*;
import java.nio.file.*;
import java.lang.management.ManagementFactory;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static org.mockito.Mockito.*;

import com.sun.jdi.Bootstrap;
import com.sun.jdi.event.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.*;

public final class Combined {
    static NativeSettings limited(NativeSettings s,long reserve) {
        return new NativeSettings(s.directory(),s.topic(),s.group(),s.master(),1,s.bindings(),
                1024,4096,8,65536,reserve,2,2000,20,100,750,3000,
                new NativeSettings.Flush(2,10000,2,true));
    }
    static NativeInbox inbox(JdbcTemplate jdbc,NativeSettings settings) {
        return new NativeInbox(jdbc,new ObservationJournal(jdbc,JSON),settings,Clock.systemUTC());
    }
    static void await(java.util.concurrent.Callable<Boolean> condition) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(40)).until(condition);
    }
    static void unavailable(NativeSettings original,String offline)throws Exception {
        var owner=mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var s=limited(original,Long.MAX_VALUE);
        var metrics=new SimpleMeterRegistry();
        var m=new RustSidecarLifecycleManager(props(offline),e->{});
        m.configureShadow(s);
        m.start();
        try(var ctx=new org.springframework.context.annotation.AnnotationConfigApplicationContext()) {
            ctx.registerBean(NativeSpool.class,()->{
                try{return new NativeSpool(s);}
                catch(java.io.IOException failed){throw new IllegalStateException(failed);}
            });
            ctx.registerBean(NativeRelay.class,()->new NativeRelay(s,ctx.getBean(NativeSpool.class),m,owner,metrics));
            ctx.refresh();
            var d=ctx.getBean(NativeSpool.class);
            var relay=ctx.getBean(NativeRelay.class);
            require(relay.health().getStatus().getCode().equals("DOWN"));
            await(()->m.currentState()==RustSidecarLifecycleManager.State.HEALTHY);
            require(!m.isReadyForProductionFrames());
            require(d.pending()==2 && d.acknowledgements()==0);
            m.pushMappingSnapshot(1,List.of(new ControlMessage.MappingEntry("kite",257,new UUID(1,3).toString())));
            m.markMappingSynced();
            await(()->metrics.find("native.shadow.publication").tag("result","unconfirmed").counter()!=null);
            require(!relay.admit(HexFormat.of().parseHex("000100080000010100002ee1"),"fixture","kite",
                    new Delivery.Capture(new UUID(5,6),4),Instant.now(),123));
            require(d.coverageGap() && d.pending()==2 && d.acknowledgements()==0);
            long started=System.nanoTime();
            ctx.close();
            require(!d.writerAvailable());
            System.out.println("OFFLINE delayMapping=down pending=2 refusal=1 confirmed=0 shutdownMs="+
                    (System.nanoTime()-started)/1000000);
        }finally{m.stop();}
        var normal=limited(original,0);
        var second=service(normal,offline);
        var stats=new SimpleMeterRegistry();
        var disk=new NativeSpool(normal);
        try(disk;var relay=new NativeRelay(normal,disk,second,owner,stats)){
            var futures=new ArrayList<CompletableFuture<Boolean>>();
            synchronized(disk){
                for(int i=0;i<9;i++)futures.add(relay.deferDhan(OpenLoop.sample(1,i+1,"oi"),"offline").toCompletableFuture());
            }
            long refused=0;
            for(var future:futures)if(!future.get(4,TimeUnit.SECONDS))refused++;
            require(refused>0 && disk.pending()==11-refused);
            await(()->stats.find("native.shadow.publication").tag("result","unconfirmed").counter()!=null);
            require(disk.acknowledgements()==0);
            System.out.println("PRESSURE pending="+disk.pending()+" submittedOffers=9 refused="+refused+" confirmed=0");
        }catch(java.io.IOException failure){
            if(!"Native close unresolved".equals(failure.getMessage()))throw failure;
            require(!disk.writerAvailable() && disk.pending()>0);
            System.out.println("TIMEOUT unresolved=true pending="+disk.pending());
        }finally{second.stop();}
        // Close timeout is an explicit non-drained result. Never bypass the lock.
        for(int i=0;;i++)try {disk.close();break;}
        catch(java.io.IOException stillHeld){
            if(i>=30 || !(stillHeld.getCause() instanceof TimeoutException)) throw stillHeld;
        }
    }

    public static void main(String[] args)throws Exception {
        var s=config(Files.createTempDirectory("shadow-compound"),false);
        int closedPort;
        try(var socket=new ServerSocket(0)){closedPort=socket.getLocalPort();}
        try(var d=new NativeSpool(s)){d.seal(List.of(capture(s,2),capture(s,3)));}
        unavailable(s,"127.0.0.1:"+closedPort);
        var kafka=new EmbeddedKafkaKraftBroker(1,1,s.topic());
        kafka.afterPropertiesSet();
        String brokers=kafka.getBrokersAsString();
        try(var pg=EmbeddedPostgres.builder().start();var admin=Admin.create(Map.of("bootstrap.servers",brokers))){
            var jdbc=new JdbcTemplate(pg.getPostgresDatabase());
            for(String m:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            var ds=new org.postgresql.ds.PGSimpleDataSource();
            ds.setServerNames(new String[]{"127.0.0.1"});
            ds.setPortNumbers(new int[]{closedPort});
            ds.setDatabaseName("postgres");
            ds.setUser("postgres");
            ds.setConnectTimeout(2);
            var metrics=new SimpleMeterRegistry();
            var broken=new NativeConfiguration().nativeListener(s,props(brokers),inbox(new JdbcTemplate(ds),s),metrics);
            var manager=service(s,brokers);
            long total;
            try(var disk=new NativeSpool(s)){
                broken.start();
                int count=disk.pending();
                require(count>=2 && disk.coverageGap());
                Path held;
                try(var stream=Files.newDirectoryStream(s.directory(),"*.ready")){held=stream.iterator().next();}
                Path moved=Files.move(held,s.directory().resolve("temporarily-held"));
                try{
                    while(disk.pending()!=0)disk.stepGroup(manager::observeGroup);
                    throw new AssertionError("unavailable evidence retired");
                }catch(java.io.IOException missing){require(disk.pending()>0 && disk.quarantineCount()==0);}
                Files.move(moved,held);
                while(disk.pending()!=0)disk.stepGroup(manager::observeGroup);
                await(()->metrics.find("native.shadow.sql").tag("result","failed").counter()!=null);
                require(OpenLoop.offset(admin,s)==0);
                for(int i=4;i<104;i+=2) {
                    disk.seal(List.of(capture(s,i),capture(s,i+1)));
                    require(disk.stepGroup(manager::observeGroup)==2);
                }
                total=count+100;
                require(physical(admin,s)==total && disk.acknowledgements()==total);
                require(OpenLoop.offset(admin,s)==0);
                System.out.println("DBOFFLINE physical="+total+" recovered="+count+" new=100 offset=0 pending=0");
            }finally{broken.stop();manager.stop();}
            var ok=new NativeConfiguration().nativeListener(s,props(brokers),inbox(jdbc,s),metrics);
            try {
                ok.start();
                await(()->OpenLoop.offset(admin,s)==total);
            }finally{ok.stop();}
            int sql=jdbc.queryForObject("select count(*) from native_market_evidence",Integer.class);
            int typed=jdbc.queryForObject("select count(*) from typed_market_observations",Integer.class);
            require(sql==total && typed==102);
            System.out.println("DBRESTORE offset="+total+" sql="+sql+" typed="+typed+" unmapped="+(sql-typed));
        }finally{kafka.destroy();}
    }
}
