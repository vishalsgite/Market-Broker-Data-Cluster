package com.marketdata.rustsidecar.nativefeed;


import java.time.*;
import java.net.ServerSocket;
import java.nio.file.*;
import java.util.*;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import io.micrometer.core.instrument.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import com.marketdata.observation.*;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.config.application.JacksonConfig;
import static org.mockito.Mockito.*;
import static org.awaitility.Awaitility.await;

/** Exercises the opt-in bean graph with isolated synthetic ownership and manual fixture mapping. */
public class ContextProbe {
    public static void main(String[] args)throws Exception {
        var broker=new EmbeddedKafkaKraftBroker(1,1,"shadow-spring");
        broker.afterPropertiesSet();
        try(var pg=EmbeddedPostgres.builder().start();var ctx=new AnnotationConfigApplicationContext()){
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            for(String s:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+s+".sql")));
            String id=new UUID(1,2).toString();
            var props=new HashMap<String,Object>();
            props.put("marketdata.rust-sidecar.enabled","true");
            props.put("marketdata.native-shadow.directory",Files.createTempDirectory("ctx-").toString());
            props.put("marketdata.native-shadow.master",new UUID(2,3).toString());
            props.put("marketdata.native-shadow.bindings[0].canonical",id);
            for(String part:("enabled=true topic=shadow-spring group=isolated mapping=1 max-frame-bytes=1024 "+
                  "max-file-bytes=4096 max-pending=10 max-bytes=40960 reserve-bytes=0 batch=1 replay-per-second=100 "+
                  "retry-millis=25 max-retry-millis=300 drain-millis=1000 ack-millis=3000 "+
                  "bindings[0].provider=DHAN bindings[0].security=1 bindings[0].segment-code=2 "+
                  "bindings[0].venue=X bindings[0].segment=S bindings[0].price-scale=0").split(" ")){
                var pair=part.split("=");
                props.put("marketdata.native-shadow."+pair[0],pair[1]);
            }
            int port;
            try(var socket=new ServerSocket(0)){port=socket.getLocalPort();}
            var rust=new RustSidecarProperties(true,Path.of("rust/target/debug/rust-sidecar").toAbsolutePath().toString(),
                    "127.0.0.1",port,broker.getBrokersAsString(),"unused",null,null,0,null,null);
            props.put("marketdata.rust-sidecar.binary-path",rust.binaryPath());
            props.put("marketdata.rust-sidecar.kafka-brokers",rust.kafkaBrokers());
            props.put("marketdata.rust-sidecar.default-topic",rust.defaultTopic());
            props.put("marketdata.rust-sidecar.bind-host",rust.bindHost());
            props.put("marketdata.rust-sidecar.bind-port",port);
            var owner=mock(LiveGatewayOwnership.class);
            when(owner.acceptsLiveWork()).thenReturn(true);
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test",props));
            ctx.registerBean(JdbcTemplate.class,()->sql);
            ctx.registerBean(ObservationJournal.class,()->new ObservationJournal(sql,new JacksonConfig().objectMapper()));
            ctx.registerBean(KafkaTopicProperties.class,()->new KafkaTopicProperties("live","candles","dlq","system"));
            ctx.registerBean(LiveGatewayOwnership.class,()->owner);
            ctx.registerBean(MeterRegistry.class,()->new SimpleMeterRegistry());
            ctx.register(NativeConfiguration.class,RustSidecarLifecycleManager.class);
            ctx.refresh();
            var manager=ctx.getBean(RustSidecarLifecycleManager.class);
            var relay=ctx.getBean(NativeRelay.class);
            if(!relay.admit(new byte[]{5,12,0,2,1,0,0,0,7,0,0,0},"test","dhan",Delivery.accept(),
                    Instant.now(),System.nanoTime()))throw new AssertionError();
            await().atMost(Duration.ofSeconds(20)).until(()->manager.currentState()==RustSidecarLifecycleManager.State.HEALTHY);
            manager.pushMappingSnapshot(1,List.of(new ControlMessage.MappingEntry("dhan",8589934593L,id)));
            manager.markMappingSynced();
            await().atMost(Duration.ofSeconds(35)).until(()->sql.queryForObject(
                    "select count(*) from typed_market_observations where evidence->>'kind'='OI_ONLY'",Integer.class)==1
                    &&ctx.getBean(NativeSpool.class).pending()==0);
            System.out.println("SPRING binder=ok bufferedBeforeMap=1 oi=1 pending=0");
        }finally{broker.destroy();}
    }
}
