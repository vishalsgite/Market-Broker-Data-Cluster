package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.*;
import com.marketdata.observation.*;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.ControlMessage.MappingEntry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

/** Separate shadow fork. Replay the same captured Kite bytes and a mixed Dhan frame through IPC v3. */
public final class ShadowFields {
    static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    static final Instant START = Instant.parse("2026-12-15T04:30:00Z");

    static void packet(ByteBuffer b, int code, int segment, int length) {
        b.put((byte)code).putShort((short)length).put((byte)segment).putInt(514);
    }

    static byte[] dhan() {
        var b = ByteBuffer.allocate(1024).order(ByteOrder.LITTLE_ENDIAN);
        var stamp = Math.toIntExact(START.minusSeconds(2).getEpochSecond());
        packet(b, 6, 2, 16);
        b.putFloat(101.25f).putInt(-1);
        packet(b, 5, 2, 12);
        b.putInt(0);
        packet(b, 2, 2, 16);
        b.putFloat(100.05f).putInt(0);
        for (int n=0; n<5; n++) {
            boolean full = n>0;
            packet(b, full?8:4, 2, full?162:50);
            b.putFloat(100.05f).putShort((short)-1).putInt(stamp).putFloat(100.25f)
                    .putInt(-1).putInt(101).putInt(Integer.MIN_VALUE);
            if (full) b.putInt(1000).putInt(1200).putInt(0);
            b.putFloat(100).putFloat(full ? 100.5f : 0).putFloat(105).putFloat(99);
            if (full) for (int i=0; i<5; i++) {
                if (n==4 && i==4) {
                    b.put(new byte[20]);
                    continue;
                }
                int qty = i==4 && n==3 ? -1 : i==4 && n==2 ? 500 : 101+i;
                b.putInt(90+i).putInt(qty).putShort((short)(81+i)).putShort((short)(91+i))
                        .putFloat(100-i*0.25f).putFloat(100.25f+i*0.25f);
            }
        }
        packet(b, 2, 1, 16);
        b.putFloat(181.75f).putInt(stamp);
        return Arrays.copyOf(b.array(),b.position());
    }

    static NativeSettings.Binding binding(int security, int key) {
        boolean index = security==265 || security==521;
        return new NativeSettings.Binding("KITE",security,null,new UUID(55,key),
                index?"NSE":"NFO",index?"INDICES":"NFO-FUT",2);
    }

    static void forward(NativeSettings s, RustSidecarLifecycleManager m, Path evidence) throws Exception {
        var packets=new TreeMap<Integer,byte[]>();
        var received=new TreeMap<Integer,Instant>();
        for (String line : Files.readAllLines(evidence)) {
            var part=line.split(" ",4);
            if(line.startsWith("E FRAME ")) packets.put(Integer.valueOf(part[2]),Base64.getDecoder().decode(part[3]));
            if(line.startsWith("E SQL ")) received.put(Integer.valueOf(part[2]),
                    Instant.parse(JSON.readTree(part[3]).get("systemIngressTimestamp").asText()));
        }
        assertEquals(26,packets.size());
        assertEquals(26,received.size());
        var extension=ByteBuffer.allocate(192).put(packets.get(21)).putInt(-77);
        extension.putShort(2,(short)188);
        packets.put(26,extension.array());
        received.put(26,START.plusSeconds(6));
        Frame sent=Frame.of(s,"DHAN","other-synthetic",dhan(),
                new Delivery.Capture(new UUID(40,73),1),START.plusMillis(250),800);
        try (var disk=new NativeSpool(s)) {
            for(var e:packets.entrySet()) {
                int i=e.getKey();
                assertTrue(disk.admit(Frame.of(s,"KITE","local",e.getValue(),
                        new Delivery.Capture(new UUID(40,72),i+1),received.get(i),i)));
                assertTrue(disk.step(m::observe));
            }
            assertTrue(disk.admit(sent));
            var lost=assertThrows(IOException.class, ()->disk.step(x->{
                NativeSpool.check(x,m.observe(x));
                throw new IOException("after native publication");
            }));
            assertEquals("after native publication",lost.getMessage());
            assertEquals(1,disk.pending());
        }
        try (var disk=new NativeSpool(s)) {
            assertTrue(disk.step(x->{assertEquals(sent,x);return m.observe(x);}));
            assertEquals(0,disk.pending());
        }
    }

    public static void main(String[] args) throws Exception {
        Path data=Files.createDirectory(Path.of(args[0]));
        var bindings=List.of(binding(258,72), binding(265,265), binding(521,521), binding(514,514),
                new NativeSettings.Binding("DHAN",514,2,new UUID(55,1001),"NFO","NFO-FUT",0),
                new NativeSettings.Binding("DHAN",514,1,new UUID(55,1002),"NSE","NSE-EQ",0));
        var s=new NativeSettings(data,"field-shadow","field-consumer",new UUID(11,12),1,bindings,
                4096,8192,32,8192L*32,0,1,100,20,100,500,3000);
        var broker = new EmbeddedKafkaKraftBroker(1,1,s.topic());
        broker.afterPropertiesSet();
        var host = broker.getBrokersAsString();
        try (var pg = EmbeddedPostgres.builder().start();
             var admin = Admin.create(Map.of("bootstrap.servers",host))) {
            int port;
            try(var socket = new ServerSocket(0)) {port = socket.getLocalPort();}
            var exe=Path.of("rust/target/debug/rust-sidecar").toAbsolutePath();
            var props = new RustSidecarProperties(true,exe.toString(),"127.0.0.1",port,host,
                    "unused",Duration.ofSeconds(10),Duration.ofSeconds(30),0,null,null);
            var db = new JdbcTemplate(pg.getPostgresDatabase());
            for (String mig : List.of("V51__typed_market_observations","V53__native_market_evidence"))
                db.execute(Files.readString(Path.of("src/main/resources/db/migration/"+mig+".sql")));
            var manager=new RustSidecarLifecycleManager(props,event->{});
            manager.configureShadow(s);
            manager.start();
            try {
                await().atMost(Duration.ofSeconds(15)).until(()->
                        manager.currentState()==RustSidecarLifecycleManager.State.HEALTHY);
                var entries=bindings.stream().map(b->new MappingEntry(b.provider().toLowerCase(Locale.ROOT),
                        b.segmentCode()==null ? b.security() : (long)b.segmentCode()<<32|b.security(),
                        b.canonical().toString())).toList();
                assertEquals(6,manager.pushMappingSnapshot(1,entries).acceptedEntries());
                manager.markMappingSynced();
                forward(s,manager,Path.of(args[1]));
            } finally {manager.stop();}
            var inbox=new NativeInbox(db,new ObservationJournal(db,JSON),s,Clock.fixed(START.plusSeconds(250),ZoneOffset.UTC));
            var registry = new SimpleMeterRegistry();
            var listener=new NativeConfiguration().nativeListener(s,props,inbox,registry);
            var part=new TopicPartition(s.topic(),0);
            listener.start();
            try {
                await().atMost(Duration.ofSeconds(35)).until(()->{
                    var committed=admin.listConsumerGroupOffsets(s.group()).partitionsToOffsetAndMetadata()
                            .get(5,TimeUnit.SECONDS).get(part);
                    return committed!=null && committed.offset()==45;
                });
            } finally {listener.stop();}
            assertEquals(9,registry.get("native.shadow.sql").tag("result","DUPLICATE").counter().count());
            assertEquals(1,registry.get("native.shadow.sql").tag("result","EVIDENCE_ONLY").counter().count());
            var raw = new TreeMap<String,String>();
            db.query("select delivery_id,evidence::text,known_seconds,known_nanos,kafka_offset from native_market_evidence order by kafka_offset", rs->{
                assertEquals(START.plusSeconds(250),Instant.ofEpochSecond(rs.getLong(3),rs.getInt(4)));
                assertNull(raw.put(rs.getString(1),rs.getString(2)));
                System.out.printf("S RAW %d %s%n",rs.getLong(5),rs.getString(2));
            });
            assertEquals(36,raw.size());
            try(var consumer=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",host,
                    "enable.auto.commit","false","isolation.level","read_committed"),
                    new StringDeserializer(),new StringDeserializer())) {
                consumer.assign(List.of(part));
                consumer.seek(part,0);
                assertEquals(45L,consumer.endOffsets(Set.of(part)).get(part));
                long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(15);
                int count=0;
                while(count<45) {
                    assertTrue(System.nanoTime()<end);
                    for(var row:consumer.poll(Duration.ofMillis(400))) {
                        assertEquals(count++,row.offset());
                        var packet=JSON.readValue(row.value(),Packet.class);
                        assertEquals(packet.key(),row.key());
                        assertEquals(JSON.readTree(raw.get(packet.delivery())),JSON.readTree(row.value()));
                        System.out.printf("S KAFKA %d %s %d %s %s%n",row.offset(),row.timestampType(),
                                row.timestamp(),row.key(),packet.delivery());
                    }
                }
            }
            var typed=db.queryForList("select evidence::text from typed_market_observations order by admission",String.class);
            assertEquals(36,typed.size());
            for(var text:typed) {
                var observation=JSON.readValue(text,MarketObservation.class);
                assertEquals(START.plusSeconds(250),observation.clocks().knownAt());
                System.out.println("S TYPED "+text);
            }
            System.out.println("S COUNT received=28 unique=36 physical=45 offset=45 replay=9 evidenceOnly=1 typed=36");
        } finally {broker.destroy();}
    }
}
