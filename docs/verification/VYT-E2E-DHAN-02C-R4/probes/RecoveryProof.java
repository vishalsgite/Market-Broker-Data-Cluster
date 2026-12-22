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

public final class RecoveryProof {
    static final ObjectMapper JSON=new ObjectMapper().findAndRegisterModules();

    static NativeSettings config(Path dir,boolean reduced) {
        return new NativeSettings(dir,"r4-shadow","r4-reader",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("KITE",257,null,new UUID(1,3),"X","I",2)),
                reduced?8:1024,reduced?2100:4096,32,524288,0,2,2000,10,100,1000,4000)
                .grouped(2,0,8);
    }
    static NativeWire.Frame capture(NativeSettings s,int i) {
        return NativeWire.Frame.of(s,"kite","fixture",i==1?new byte[2]:
                HexFormat.of().parseHex("000100080000010100002ee1"),new Delivery.Capture(new UUID(5,6),i),
                Instant.ofEpochSecond(1750000000,123456789+i),i);
    }
    static void require(boolean ok){if(!ok) throw new AssertionError();}
    static RustSidecarProperties props(String brokers)throws Exception{
        int port;
        try(var socket=new ServerSocket(0)){port=socket.getLocalPort();}
        return new RustSidecarProperties(true,Path.of("rust/target/release/rust-sidecar").toAbsolutePath().toString(),
                "127.0.0.1",port,brokers,"unused",Duration.ofSeconds(20),Duration.ofSeconds(25),0,null,null);
    }
    static RustSidecarLifecycleManager service(NativeSettings s,String brokers)throws Exception{
        var m=new RustSidecarLifecycleManager(props(brokers),e->{});
        m.configureShadow(s);
        m.start();
        try {
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).until(
                    ()->m.currentState()==RustSidecarLifecycleManager.State.HEALTHY);
            m.pushMappingSnapshot(1,List.of(new ControlMessage.MappingEntry("kite",257,new UUID(1,3).toString())));
            m.markMappingSynced();
            return m;
        }catch(Throwable failed){m.stop();throw failed;}
    }
    static void child(String stage,NativeSettings s,String brokers,int port)throws Exception {
        if(stage.equals("L")) {
            var ds=new org.postgresql.ds.PGSimpleDataSource();
            ds.setServerNames(new String[]{"127.0.0.1"});
            ds.setPortNumbers(new int[]{port});
            ds.setDatabaseName("postgres");
            ds.setUser("postgres");
            var jdbc=new JdbcTemplate(ds);
            var inbox=new NativeInbox(jdbc,new ObservationJournal(jdbc,JSON),s,Clock.systemUTC());
            try(var client=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",brokers,"group.id",s.group(),
                    "enable.auto.commit",false,"auto.offset.reset","earliest","max.poll.records",2),
                    new StringDeserializer(),new StringDeserializer())){
                client.assign(List.of(new TopicPartition(s.topic(),0)));
                var poll=client.poll(Duration.ofSeconds(20)).records(s.topic()).iterator();
                require(poll.hasNext());
                require(inbox.accept(poll.next())==NativeInbox.Result.JOURNALED);
                // Parent validates the SQL row and unchanged committed offset.
                new CountDownLatch(1).await();
            }
        } else try(var d=new NativeSpool(s)){
            var manager=service(s,brokers);
            d.stepGroup(batch->{
                var confirmed=manager.observeGroup(batch);
                manager.stop();
                if(stage.equals("J"))new CountDownLatch(1).await();
                return confirmed;
            });
        }
    }
    static void interrupt(String cp,String stage,NativeSettings s,String brokers,int port)throws Exception {
        var launcher=Bootstrap.virtualMachineManager().defaultConnector();
        var p=launcher.defaultArguments();
        p.get("main").setValue(RecoveryProof.class.getName()+" "+stage+" \""+s.directory()+"\" "+brokers+" "+port);
        p.get("options").setValue("@"+cp+" -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC");
        var vm=launcher.launch(p);
        var child=vm.process();
        for(var stream:List.of(child.getInputStream(),child.getErrorStream()))
            Thread.ofVirtual().start(()->{try{stream.transferTo(java.io.OutputStream.nullOutputStream());}catch(Exception ignored){}});
        try {
            var req=vm.eventRequestManager();
            boolean retirement="K".equals(stage);
            String cls=retirement?"NativeSpool":"RecoveryProof";
            var prep=req.createClassPrepareRequest();
            prep.addClassFilter(RecoveryProof.class.getPackageName()+"."+cls);
            prep.enable();
            var lines=Files.readAllLines(Path.of(retirement?"src/main/java/com/marketdata/rustsidecar/nativefeed/NativeSpool.java":
                    "docs/verification/VYT-E2E-DHAN-02C-R4/probes/RecoveryProof.java"));
            String anchor=retirement?"retire(entry.getKey()":stage.equals("L")?"                new CountDownLatch(1).await()":"if(stage.equals(\"J\"))new CountDownLatch";
            int pos=0;
            while(!lines.get(pos).contains(anchor))pos++;
            for(;;){
                var set=vm.eventQueue().remove(45000);
                if(set==null)throw new AssertionError("timeout "+stage);
                for(var e:set){
                    if(e instanceof ClassPrepareEvent loaded)
                        req.createBreakpointRequest(loaded.referenceType().locationsOfLine(pos+1).getFirst()).enable();
                    if(e instanceof BreakpointEvent)return;
                    if(e instanceof VMDeathEvent)throw new AssertionError(stage);
                }
                set.resume();
            }
        }finally{require(child.destroyForcibly().waitFor(15,TimeUnit.SECONDS));}
    }

    static NativeSpool reopen(NativeSettings s)throws Exception {
        for(int i=0;;i++)try{return new NativeSpool(s);}
        catch(java.io.IOException e) {
            if(!"Native spool already owned".equals(e.getMessage())||i>=200)throw e;
            Thread.sleep(25);
        }
    }
    static long physical(Admin admin,NativeSettings s)throws Exception {
        var topic=new TopicPartition(s.topic(),0);
        return admin.listOffsets(Map.of(topic,org.apache.kafka.clients.admin.OffsetSpec.latest())).all()
                .get(10,TimeUnit.SECONDS).get(topic).offset();
    }
    public static void main(String[] args)throws Exception {
        if(args.length==4){child(args[0],config(Path.of(args[1]),true),args[2],Integer.parseInt(args[3]));return;}
        var s=config(Files.createTempDirectory("shadow-recovery"),false);
        var reduced=config(s.directory(),true);
        var kafka=new EmbeddedKafkaKraftBroker(1,1,s.topic());
        kafka.afterPropertiesSet();
        String brokers=kafka.getBrokersAsString();
        try(var pg=EmbeddedPostgres.builder().start();var admin=Admin.create(Map.of("bootstrap.servers",brokers))){
            var jdbc=new JdbcTemplate(pg.getPostgresDatabase());
            for(String m:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            var journal=new ObservationJournal(jdbc,JSON);
            var initial=service(s,brokers);
            try(var d=new NativeSpool(s)){
                require(d.admit(capture(s,1)));
                try{d.stepGroup(initial::observeGroup);throw new AssertionError();}
                catch(NativeSpool.MalformedFrame malformed){require(d.quarantineCount()==1);}
            }finally{initial.stop();}
            try(var d=new NativeSpool(s)){
                try{d.admit(capture(s,1));throw new AssertionError();}
                catch(java.io.IOException blocked){require(blocked.getMessage().contains("quarantined"));}
                d.seal(List.of(capture(s,2),capture(s,3)));
            }
            int end=0;
            for(String stage:List.of("J","K")){
                interrupt(args[0],stage,s,brokers,pg.getPort());
                end+=2;
                try(var disk=reopen(reduced)){
                    require(disk.pending()==2 && disk.coverageGap() && disk.quarantineCount()==1);
                    require(physical(admin,s)==end);
                    System.out.println("CUT "+stage+" pending=2 physical="+end+" uncertain=true");
                }
            }
            var manager=service(reduced,brokers);
            try(var disk=reopen(reduced)){
                require(disk.stepGroup(manager::observeGroup)==2);
                require(disk.pending()==0 && disk.acknowledgements()==2);
            }finally{manager.stop();}
            require(physical(admin,s)==6);
            interrupt(args[0],"L",s,brokers,pg.getPort());
            require(OpenLoop.offset(admin,s)==0);
            require(jdbc.queryForObject("select count(*) from typed_market_observations",Integer.class)==1);
            System.out.println("CUT L typed=1 offset=0 physical=6");
            var metrics=new SimpleMeterRegistry();
            var listener=new NativeConfiguration().nativeListener(reduced,props(brokers),
                    new NativeInbox(jdbc,journal,reduced,Clock.systemUTC()),metrics);
            try{
                listener.start();
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(40)).until(()->OpenLoop.offset(admin,s)==6);
            }finally{listener.stop();}
            for(String table:List.of("native_market_evidence","typed_market_observations"))
                require(jdbc.queryForObject("select count(*) from "+table,Integer.class)==2);
            var first=JSON.readValue(jdbc.queryForObject("select evidence::text from native_market_evidence limit 1",String.class),
                    NativeWire.Packet.class);
            var cell=journal.asOf(first.project(reduced,Instant.now()).getFirst().scope(),Instant.now()).get(MarketObservation.Field.PRICE);
            require(((MarketObservation.Scalar)cell.value()).number().toPlainString().equals("120.01"));
            require(metrics.get("native.shadow.sql").tag("result","DUPLICATE").counter().count()==5);
            System.out.println("RECOVER bad=1 rejectedRepeat=1 pending=0 physical=6 offset=6 sql=2 typed=2 duplicates=5 price=120.01");
        }finally{kafka.destroy();}
    }
}
