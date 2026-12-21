package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.observation.Delivery;
import com.marketdata.observation.ObservationJournal;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import java.nio.file.*;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static org.awaitility.Awaitility.await;

public class BacklogProbe {
    static NativeSettings settings(Path dir) {
        return new NativeSettings(dir,"offline-backlog","isolated",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,new UUID(1,2),"X","S",0)),
                1024,4096,128,524288,0,32,2000,10,100,500,2000).grouped(8,1000,16);
    }

    static Frame input(NativeSettings s,int i){
        byte[] data=new byte[24];
        System.arraycopy(OpenLoop.sample(1,i*2,"oi"),0,data,0,12);
        System.arraycopy(OpenLoop.sample(1,i*2+1,"oi"),0,data,12,12);
        return Frame.of(s,"dhan","fixture",data,new Delivery.Capture(new UUID(5,6),i),
                Instant.ofEpochSecond(1750000000,123456789+i),i);
    }

    static void require(boolean ok) { if(!ok) throw new AssertionError(); }

    public static void main(String[] args)throws Exception {
        if(args.length==2 && args[0].equals("writer")){
            var s=settings(Path.of(args[1]));
            var disk=new NativeSpool(s);
            for(int i=2;i<66;i+=8){
                var group=new ArrayList<Frame>();
                for(int j=i;j<i+8;j++) group.add(input(s,j));
                disk.seal(group);
            }
            require(disk.pending()==64);
            Runtime.getRuntime().halt(19);
        }
        var s=settings(Files.createTempDirectory("offline-group-halt-"));
        var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "@"+args[0],BacklogProbe.class.getName(),"writer",s.directory().toString()).inheritIO().start();
        require(child.waitFor(30,TimeUnit.SECONDS) && child.exitValue()==19);
        int port;
        try(var socket=new ServerSocket(0)){port=socket.getLocalPort();}
        try(var disk=new NativeSpool(s)) {
            var missing=CustodyRate.start(s,"127.0.0.1:"+port);
            try {
                try {
                    disk.stepGroup(missing::observeGroup);
                    throw new AssertionError("unavailable broker");
                } catch(IOException expected) { require(disk.pending()==64); }
            } finally {missing.stop();}
        }
        var kafka=new EmbeddedKafkaKraftBroker(1,1,s.topic());
        kafka.afterPropertiesSet();
        try(var pg=EmbeddedPostgres.builder().start();var disk=new NativeSpool(s);
            var admin=Admin.create(Map.of("bootstrap.servers",kafka.getBrokersAsString()))){
            var jdbc=new JdbcTemplate(pg.getPostgresDatabase());
            for(String m:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            var props=new RustSidecarProperties(true,Path.of("rust/target/debug/rust-sidecar").toAbsolutePath().toString(),
                    "127.0.0.1",port,kafka.getBrokersAsString(),"unused",Duration.ofSeconds(20),Duration.ofSeconds(25),0,null,null);
            var service=CustodyRate.start(s,kafka.getBrokersAsString());
            try {
                require(disk.stepGroup(service::observeGroup)==32);
                require(disk.pending()==32);
                // Admit a delayed unique capture and an old original whose acknowledgement was uncertain upstream.
                disk.seal(List.of(input(s,1),input(s,2)));
                while(disk.pending()>0) disk.stepGroup(service::observeGroup);
                require(CrashProbe.end(admin,s)==132 && disk.acknowledgements()==132);
            } finally {service.stop();}
            var recorder=new SimpleMeterRegistry();
            var inbox=new NativeInbox(jdbc,new ObservationJournal(jdbc,new ObjectMapper().findAndRegisterModules()),
                    s,Clock.systemUTC());
            var listener=new NativeConfiguration().nativeListener(s,props,inbox,recorder);
            try {
                try(var connection=pg.getPostgresDatabase().getConnection();var statement=connection.createStatement()){
                    connection.setAutoCommit(false);
                    statement.execute("LOCK TABLE native_market_evidence IN ACCESS EXCLUSIVE MODE");
                    listener.start();
                    await().atMost(Duration.ofSeconds(25)).until(()->jdbc.queryForObject(
                            "select count(*)>0 from pg_locks where relation='native_market_evidence'::regclass and not granted",
                            Boolean.class));
                    require(OpenLoop.offset(admin,s)==0);
                    connection.rollback();
                }
                await().atMost(Duration.ofSeconds(35)).until(()->OpenLoop.offset(admin,s)==132);
            } finally {listener.stop();}
            for(String table:List.of("native_market_evidence","typed_market_observations"))
                require(jdbc.queryForObject("select count(*) from "+table,Integer.class)==130);
            require(recorder.get("native.shadow.sql").tag("result","DUPLICATE").counter().count()==2);
            System.out.println("BACKLOG halted=64 retainedOffline=64 late=1 replay=1 frames=66 packets=132 blockedOffset=0 finalOffset=132 sql=130 typed=130 duplicates=2 pending=0");
        } finally {kafka.destroy();}
    }
}
