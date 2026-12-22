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

public final class OrderProof {
    static NativeSettings settings(Path dir, int limit) {
        return new NativeSettings(dir,"order-"+limit,"reader-"+limit,new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,new UUID(1,2),"X","S",0),
                        new NativeSettings.Binding("KITE",257,null,new UUID(1,3),"X","I",2)),
                1024,4096,128,524288,0,limit,2000,10,100,500,2000).grouped(Math.min(8,limit),0,16);
    }

    static NativeWire.Frame input(NativeSettings s,int i) {
        return NativeWire.Frame.of(s,"dhan","fixture",OpenLoop.sample(1,i,"oi"),new Delivery.Capture(new UUID(5,6),i),
                Instant.ofEpochSecond(1750000000,123456789+i),i);
    }

    static void require(boolean ok) { if(!ok) throw new AssertionError(); }

    static void write(NativeSettings s) throws Exception {
        var disk=new NativeSpool(s);
        var group=new ArrayList<NativeWire.Frame>();
        int n=s.flush().records();
        for(int i=1;i<n;i++) group.add(input(s,i));
        group.add(input(s,s.batch()+1));
        disk.seal(group);
        for(int i=n;i<=s.batch();i++) disk.admit(input(s,i));
        require(disk.pending()==s.batch()+1);
        Runtime.getRuntime().halt(19);
    }

    public static void main(String[] args)throws Exception {
        if(args.length==3)write(settings(Path.of(args[1]),Integer.parseInt(args[2])));
        boolean ordered=true;
        for(int limit:List.of(2,64)) {
            var s=settings(Files.createTempDirectory("ordered-crossing-"),limit);
            var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                    "@"+args[0],OrderProof.class.getName(),"writer",s.directory().toString(),""+limit).inheritIO().start();
            require(child.waitFor(30,TimeUnit.SECONDS) && child.exitValue()==19);
            var kafka=new EmbeddedKafkaKraftBroker(1,1,s.topic());
            kafka.afterPropertiesSet();
            try(var pg=EmbeddedPostgres.builder().start();
                var admin=Admin.create(Map.of("bootstrap.servers",kafka.getBrokersAsString()))){
                var jdbc=new JdbcTemplate(pg.getPostgresDatabase());
                for(String m:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                    jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
                int port;
                try(var socket=new ServerSocket(0)){port=socket.getLocalPort();}
                var props=new RustSidecarProperties(true,Path.of("rust/target/release/rust-sidecar").toAbsolutePath().toString(),
                        "127.0.0.1",port,kafka.getBrokersAsString(),"unused",Duration.ofSeconds(20),Duration.ofSeconds(25),0,null,null);
                var service=new RustSidecarLifecycleManager(props,e->{});
                var json=new ObjectMapper().findAndRegisterModules();
                var journal=new ObservationJournal(jdbc,json);
                int additional=0;
                try {
                    service.configureShadow(s);
                    service.start();
                    for(int i=0;i<300 && service.currentState()!=RustSidecarLifecycleManager.State.HEALTHY;i++)Thread.sleep(50);
                    service.pushMappingSnapshot(1,List.of(new ControlMessage.MappingEntry("dhan",8589934593L,new UUID(1,2).toString()),
                            new ControlMessage.MappingEntry("kite",257,new UUID(1,3).toString())));
                    service.markMappingSynced();
                    try(var disk=new NativeSpool(s)) {
                        require(disk.stepGroup(service::observeGroup)==limit);
                        require(disk.pending()==1);
                    }
                    try(var disk=new NativeSpool(s)) {
                        require(disk.stepGroup(service::observeGroup)==1);
                        require(disk.pending()==0);
                    }
                    if(limit==2) {
                        try(var disk=new NativeSpool(s)) {
                            var bad=NativeWire.Frame.of(s,"kite","fixture",new byte[2],
                                    new Delivery.Capture(new UUID(5,6),4),Instant.now(),4);
                            var good=NativeWire.Frame.of(s,"kite","fixture",
                                    HexFormat.of().parseHex("000100080000010100002ee1"),
                                    new Delivery.Capture(new UUID(5,6),5),Instant.now(),5);
                            try {
                                disk.seal(List.of(bad,good));
                                disk.stepGroup(service::observeGroup);
                                throw new AssertionError("zero group progressed");
                            } catch(java.io.IOException blocked) {
                                System.out.println("BAD pending="+disk.pending()+" quarantined="+disk.quarantineCount());
                                if(disk.pending()==0) {
                                    disk.admit(bad);
                                    disk.admit(good);
                                    try {disk.stepGroup(service::observeGroup);throw new AssertionError();}
                                    catch(NativeSpool.MalformedFrame expected) {require(disk.quarantineCount()==1);}
                                    require(disk.stepGroup(service::observeGroup)==1);
                                    require(disk.pending()==0);
                                    additional++;
                                    System.out.println("ISOLATED valid=1 bad=1 pending=0");
                                }
                            }
                        }
                    }
                } finally {service.stop();}
                var listener=new NativeConfiguration().nativeListener(s,props,
                        new NativeInbox(jdbc,journal,s,Clock.systemUTC()),new SimpleMeterRegistry());
                int expected=limit+1;
                int end=expected+additional;
                try {
                    listener.start();
                    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(35)).until(()->OpenLoop.offset(admin,s)==end);
                } finally {listener.stop();}
                var seq=jdbc.queryForList("select (evidence#>>'{capture,frame}')::int from native_market_evidence order by kafka_offset",Integer.class);
                var packet=json.readValue(jdbc.queryForObject("select evidence::text from native_market_evidence order by kafka_offset limit 1",String.class),NativeWire.Packet.class);
                var scope=packet.project(s,Instant.now()).getFirst().scope();
                if(additional==1) {
                    var tick=json.readValue(jdbc.queryForObject("select evidence::text from native_market_evidence where kafka_offset=3",String.class),NativeWire.Packet.class);
                    var cell=journal.asOf(tick.project(s,Instant.now()).getFirst().scope(),Instant.now()).get(MarketObservation.Field.PRICE);
                    require(((MarketObservation.Scalar)cell.value()).number().toPlainString().equals("120.01"));
                    System.out.println("NEIGHBOUR Kite price=120.01 reconstructed=1");
                }
                int wrong=0;
                var cuts=jdbc.query("select known_seconds,known_nanos from typed_market_observations order by admission",
                        (r,i)->Instant.ofEpochSecond(r.getLong(1),r.getInt(2)));
                require(seq.size()==cuts.size() && cuts.size()==OpenLoop.offset(admin,s));
                for(int i=0;i<expected;i++){
                    var cell=journal.asOf(scope,cuts.get(i)).get(MarketObservation.Field.OI);
                    // One availability cutoff includes every admission with that same timestamp.
                    int j=i;
                    while(j+1<cuts.size() && cuts.get(j+1).equals(cuts.get(i)))j++;
                    int want=Math.min(j+1,expected);
                    if(i==0)System.out.printf("FIRST observed=%s expected=%d tiedEnd=%d%n",cell.value(),want,j);
                    if(seq.get(i)!=i+1 || ((MarketObservation.Scalar)cell.value()).number().intValueExact()!=want)wrong++;
                }
                System.out.printf("ORDER limit=%d offset=%d sql=%d typed=%d prefixEnd=%d discrepancies=%d%n",
                        limit,OpenLoop.offset(admin,s),seq.size(),cuts.size(),seq.get(limit-1),wrong);
                ordered &= wrong==0;
            } finally {kafka.destroy();}
        }
        require(ordered);
    }
}
