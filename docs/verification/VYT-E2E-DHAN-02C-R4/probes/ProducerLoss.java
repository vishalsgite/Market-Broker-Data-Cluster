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

import java.nio.channels.FileChannel;
import static java.nio.file.StandardOpenOption.*;

public final class ProducerLoss {
    public static void main(String[] args)throws Exception{
        var s=config(Files.createTempDirectory("writer-stop"),false);
        var kafka=new EmbeddedKafkaKraftBroker(1,1,s.topic());
        kafka.afterPropertiesSet();
        String brokers=kafka.getBrokersAsString();
        try(var pg=EmbeddedPostgres.builder().start();var admin=Admin.create(Map.of("bootstrap.servers",brokers))){
            var jdbc=new JdbcTemplate(pg.getPostgresDatabase());
            for(String m:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            var manager=service(s,brokers);
            try(var d=new NativeSpool(s);var channels=mockStatic(FileChannel.class,CALLS_REAL_METHODS)){
                channels.when(()->FileChannel.open(any(Path.class),eq(CREATE_NEW),eq(WRITE))).thenAnswer(open->{
                    FileChannel disk=(FileChannel)open.callRealMethod();
                    var adapter=mock(FileChannel.class);
                    when(adapter.write(any(ByteBuffer.class))).thenAnswer(w->disk.write((ByteBuffer)w.getArgument(0)));
                    doAnswer(inv->{
                        require(disk.position()>68 && d.pending()==0);
                        require(manager.currentProcessForTesting().destroyForcibly().waitFor(10,TimeUnit.SECONDS));
                        disk.force(true);
                        return null;
                    }).when(adapter).force(true);
                    doAnswer(inv->{disk.close();return null;}).when(adapter).close();
                    return adapter;
                });
                require(d.admit(capture(s,2)) && d.pending()==1);
            }finally{manager.stop();}
            var restart=service(s,brokers);
            var listener=new NativeConfiguration().nativeListener(s,props(brokers),
                    Combined.inbox(jdbc,s),new SimpleMeterRegistry());
            try(var disk=new NativeSpool(s);var lock=pg.getPostgresDatabase().getConnection();
                var statement=lock.createStatement()){
                require(disk.pending()==1);
                lock.setAutoCommit(false);
                statement.execute("LOCK TABLE native_market_evidence IN ACCESS EXCLUSIVE MODE");
                listener.start();
                require(disk.stepGroup(restart::observeGroup)==1);
                Combined.await(()->jdbc.queryForObject(
                    "select count(*)>0 from pg_locks where relation='native_market_evidence'::regclass and not granted",
                    Boolean.class));
                require(OpenLoop.offset(admin,s)==0);
                restart.stop();
                var reconnect=service(s,brokers);
                try{
                    require(disk.admit(capture(s,3)));
                    require(disk.stepGroup(reconnect::observeGroup)==1);
                    require(physical(admin,s)==2 && OpenLoop.offset(admin,s)==0);
                    lock.rollback();
                    Combined.await(()->OpenLoop.offset(admin,s)==2);
                    require(jdbc.queryForObject("select count(*) from typed_market_observations",Integer.class)==2);
                    System.out.println("OVERLAP killedBeforeForce=1 recovered=1 reconnect=1 blockedOffset=0 physical=2 offset=2 typed=2");
                }finally{reconnect.stop();}
            }finally{listener.stop();restart.stop();}
        }finally{kafka.destroy();}
    }
}
