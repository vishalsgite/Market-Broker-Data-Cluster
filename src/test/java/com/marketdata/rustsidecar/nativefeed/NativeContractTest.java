package com.marketdata.rustsidecar.nativefeed;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.*;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.connectivity.rust.RawFrameDiskSpooler;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.connectivity.websocket.WebSocketFrameListener;
import com.marketdata.connectivity.websocket.DhanWebSocketFrameListener;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.ingestion.service.MarketDataIngestionServiceImpl;
import static org.mockito.Mockito.*;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static com.marketdata.observation.MarketObservation.Field.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.awaitility.Awaitility.await;

class NativeContractTest {
    @TempDir Path dir;
    static final UUID CANON = new UUID(1,2);
    static final Instant RECEIPT = Instant.ofEpochSecond(1750000000,123456789);

    NativeSettings settings(int capacity, long reserve) {
        return new NativeSettings(dir,"native-test","native-read",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,CANON,"X","S",0),
                        new NativeSettings.Binding("KITE",257,null,CANON,"X","I",2)),
                4096,8192,capacity,8192L*capacity,reserve,1,100,20,100,500,3000);
    }

    static byte[] oi(int units) {
        return ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN)
                .put((byte)5).putShort((short)12).put((byte)2).putInt(1).putInt(units).array();
    }

    static Frame frame(NativeSettings settings, int index, byte[] bytes) {
        return Frame.of(settings,"dhan","synthetic",bytes,new Delivery.Capture(new UUID(3,4),index),RECEIPT,-100);
    }

    @Test void diskLimitsOwnershipAndTornCaptureIsolation() throws Exception {
        var s = settings(2,0);
        try (var spool = new NativeSpool(settings(2,Long.MAX_VALUE))) {
            assertThrows(IOException.class, () -> spool.admit(frame(s,1,oi(1))));
        }
        var first = frame(s,1,oi(1));
        try (var spool = new NativeSpool(s)) {
            assertThrows(java.nio.channels.OverlappingFileLockException.class, () -> new NativeSpool(s));
            assertTrue(spool.admit(first));
            assertFalse(spool.admit(first));
            assertThrows(IllegalStateException.class, () -> spool.admit(frame(s,1,oi(2))));
            assertTrue(spool.admit(frame(s,2,oi(0))));
            assertThrows(IOException.class, () -> spool.admit(frame(s,3,oi(3))));
        }
        try (var files = Files.list(dir)) {
            Files.write(files.filter(p->p.toString().endsWith(".ready")).sorted().findFirst().orElseThrow(),new byte[7]);
        }
        try (var spool = new NativeSpool(s)) {
            assertThrows(IOException.class, () -> spool.step(input->fail("corrupt")));
            assertEquals(1,spool.quarantineCount());
            assertThrows(IOException.class, () -> spool.step(input->{
                assertEquals(frame(s,2,oi(0)),input);
                return new SidecarMessage.Observed("req", List.of(),1,2);
            }));
            assertEquals(1,spool.pending());
        }
    }

    @Test void quarantineAndMappingFencePreserveBytes() throws Exception {
        var s = settings(4,0);
        try (var spool = new NativeSpool(s)) {
            spool.admit(frame(s,1,oi(1001)));
            spool.admit(frame(s,2,oi(1017)));
        }
        try (var files = Files.list(dir)) {
            Path p = files.filter(x->x.toString().endsWith(".ready")).sorted().findFirst().orElseThrow();
            var bytes = Files.readAllBytes(p);
            bytes[9] ^= 1;
            Files.write(p,bytes);
        }
        var other = new NativeSettings(dir,s.topic(),s.group(),s.master(),2,s.bindings(),4096,8192,4,32768,0,
                1,100,20,100,500,3000);
        try (var spool = new NativeSpool(other)) {
            for (int i=0;i<2;i++) assertThrows(IOException.class, () -> spool.step(x -> fail()));
            assertEquals(1,spool.quarantineCount());
            assertEquals(1,spool.pending());
        }
    }

    private static RustSidecarLifecycleManager start(NativeSettings settings, RustSidecarProperties props)
            throws Exception {
        var manager = new RustSidecarLifecycleManager(props,event->{});
        manager.configureShadow(settings);
        manager.start();
        try {
            await().atMost(Duration.ofSeconds(15)).until(() ->
                    manager.currentState() == RustSidecarLifecycleManager.State.HEALTHY);
            assertEquals(2,manager.pushMappingSnapshot(1,List.of(
                    new ControlMessage.MappingEntry("dhan",(2L<<32)|1,CANON.toString()),
                    new ControlMessage.MappingEntry("kite",257,CANON.toString()))).acceptedEntries());
            manager.markMappingSynced();
            return manager;
        } catch (Exception | Error failure) {
            manager.stop();
            throw failure;
        }
    }

    private static Delivery realIngress(NativeSettings s, NativeSpool spool, RustSidecarLifecycleManager m)
            throws Exception {
        var owner = mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var ring = mock(IngestionRingBuffer.class);
        var service = new MarketDataIngestionServiceImpl(ring, mock(IngestionMetricsRecorder.class), owner);
        var socket = mock(java.net.http.WebSocket.class);
        var connection = new WebSocketConnection(new ConnectionIdentifier("synthetic"));
        connection.setSocket(socket);
        var heartbeat = mock(HeartbeatMonitor.class);
        long start = spool.acknowledgements();
        try (var relay = new NativeRelay(s, spool, m, owner, new SimpleMeterRegistry());
             var bridge = new RustFrameForwardingBridge(Optional.of(m),service,mock(RawFrameDiskSpooler.class),
                     Optional.of(relay))) {
            var handler = new DhanWebSocketFrameListener(connection,heartbeat,()->{},bridge,reason->{},
                    new java.util.concurrent.atomic.AtomicLong());
            handler.onOpen(socket);
            var update = oi(0);
            handler.onBinary(socket,ByteBuffer.wrap(update,0,5),false);
            assertEquals(0,spool.pending());
            handler.onBinary(socket,ByteBuffer.wrap(update,5,7),true);
            handler.onBinary(socket,ByteBuffer.wrap(new byte[]{7,8,0,2,0,0,0,0}),true);
            handler.onBinary(socket,ByteBuffer.wrap(new byte[]{50,10,0,2,0,0,0,0,37,3}),true);
            verifyNoInteractions(ring);
            var kite = new WebSocketFrameListener(connection,service,heartbeat,
                    mock(WebSocketLivenessHealthIndicator.class),()->{},bridge);
            kite.onBinary(socket,ByteBuffer.allocate(12).putShort((short)1).putShort((short)8)
                    .putInt(257).putInt(12002).flip(),true);
            var envelope = org.mockito.ArgumentCaptor.forClass(com.marketdata.ingestion.model.RawPacketEnvelope.class);
            verify(ring).offer(envelope.capture());
            await().atMost(Duration.ofSeconds(15)).until(() -> spool.acknowledgements() == start+4);
            assertEquals(0,spool.pending());
            return envelope.getValue().capture().packet("KITE",0);
        }
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="isolated.test.infrastructure",matches="true")
    void compiledProcessLostReplyRestartCommittedOffsetsSqlAndAsOf() throws Exception {
        var s = settings(10,0);
        var exe = Path.of("rust/target/debug/rust-sidecar").toAbsolutePath();
        assertEquals(0,new ProcessBuilder("cargo","build","--locked","--offline","-p","sidecar")
                .directory(Path.of("rust").toFile()).inheritIO().start().waitFor());
        var broker = new EmbeddedKafkaKraftBroker(1,1,s.topic());
        broker.afterPropertiesSet();
        try (var pg = EmbeddedPostgres.builder().start();
             var admin = Admin.create(Map.of("bootstrap.servers",broker.getBrokersAsString()))) {
            int port;
            try(var socket = new ServerSocket(0)) {port = socket.getLocalPort();}
            var props = new RustSidecarProperties(true,exe.toString(),"127.0.0.1",port,broker.getBrokersAsString(),
                    "unused",Duration.ofSeconds(10),Duration.ofSeconds(30),0,null,null);
            var jdbc = new JdbcTemplate(pg.getPostgresDatabase());
            for (String migration : List.of("V51__typed_market_observations","V53__native_market_evidence"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+migration+".sql")));
            var mapper = new ObjectMapper().findAndRegisterModules();
            var journal = new ObservationJournal(jdbc,mapper);
            Instant known = RECEIPT.plusNanos(1);
            var inbox = new NativeInbox(jdbc,journal,s,Clock.systemUTC());
            byte[] data = ByteBuffer.allocate(40).order(ByteOrder.LITTLE_ENDIAN).put(oi(1001)).put(oi(1017))
                    .put((byte)6).putShort((short)16).put((byte)2).putInt(1).putFloat(120.25f).putInt(-1).array();
            Frame sent = frame(s,1,data);
            try (var spool = new NativeSpool(s)) {
                spool.admit(sent);
                assertThrows(IOException.class, () -> spool.step(x -> {throw new IOException("offline");}));
                var manager = start(s,props);
                try {
                    assertThrows(IOException.class, () -> spool.step(x -> {
                        var result = manager.observe(x);
                        NativeSpool.check(x,result);
                        assertTrue(manager.currentProcessForTesting().destroyForcibly().waitFor(5,TimeUnit.SECONDS));
                        throw new IOException("reply discarded before retirement");
                    }));
                    assertEquals(1,spool.pending());
                } finally {manager.stop();}
            }

            Delivery shared;
            Packet packet;
            var m = start(s,props);
            try (var spool = new NativeSpool(s)) {
                assertEquals(1,spool.pending());
                var result = new ArrayList<Packet>();
                assertTrue(spool.step(x -> {
                    assertEquals(sent,x);
                    var response = m.observe(x);
                    result.add(response.results().getFirst().evidence());
                    return response;
                }));
                packet = result.getFirst();
                byte[] kite = ByteBuffer.allocate(68+2).putShort((short)2).array();
                var buf = ByteBuffer.wrap(kite).position(2);
                for (int delta : List.of(-77,12)) buf.putShort((short)32).putInt(257).putInt(12001)
                        .putInt(13000).putInt(9000).putInt(11000).putInt(10000).putInt(delta).putInt(1749999999);
                spool.admit(Frame.of(s,"kite","test",kite,new Delivery.Capture(new UUID(3,4),2),RECEIPT,12));
                assertTrue(spool.step(m::observe));
                assertEquals(5,spool.acknowledgements());
                assertEquals(0,spool.pending());
                shared = realIngress(s,spool,m);
            } finally {m.stop();}

            // Disposable schema. Force a journal failure after the evidence insert, before the listener starts.
            jdbc.execute("ALTER TABLE typed_market_observations ADD CONSTRAINT injected_failure CHECK (false)");
            String original = mapper.writeValueAsString(packet);
            assertThrows(org.springframework.dao.DataAccessException.class, () ->
                    inbox.accept(new ConsumerRecord<>(s.topic(),0,0,packet.key(),original)));
            assertEquals(0,jdbc.queryForObject("SELECT count(*) FROM native_market_evidence",Integer.class));
            assertEquals(0,jdbc.queryForObject("SELECT count(*) FROM typed_market_observations",Integer.class));
            jdbc.execute("ALTER TABLE typed_market_observations DROP CONSTRAINT injected_failure");
            var registry = new SimpleMeterRegistry();
            var listener = new NativeConfiguration().nativeListener(s,props,inbox,registry);
            listener.start();
            try {
                await().atMost(Duration.ofSeconds(30)).until(() -> {
                    var off = admin.listConsumerGroupOffsets(s.group()).partitionsToOffsetAndMetadata()
                            .get(5,TimeUnit.SECONDS).get(new TopicPartition(s.topic(),0));
                    return off != null && off.offset()==12;
                });
            } finally {listener.stop();}
            assertEquals(9,jdbc.queryForObject("SELECT count(*) FROM native_market_evidence",Integer.class));
            assertEquals(8,jdbc.queryForObject("SELECT count(*) FROM typed_market_observations",Integer.class));
            assertEquals(3,registry.get("native.shadow.sql").tag("result","DUPLICATE").counter().count());
            var binding = packet.project(s,known).getFirst().scope();
            assertEquals(1,jdbc.queryForObject("SELECT count(*) FROM typed_market_observations WHERE delivery_id=?",
                    Integer.class,shared.key()));
            assertEquals(2,registry.get("native.shadow.sql").tag("result","EVIDENCE_ONLY").counter().count());
            var cuts = jdbc.query("SELECT known_seconds,known_nanos FROM typed_market_observations ORDER BY admission",
                    (rs,n)->Instant.ofEpochSecond(rs.getLong(1),rs.getInt(2)));
            assertTrue(journal.asOf(binding,cuts.getFirst().minusNanos(1)).isEmpty());
            known = cuts.get(3);
            var state = journal.asOf(binding,known);
            assertEquals(Set.of(OI,PRIOR_OI,PRIOR_CLOSE),state.keySet());
            assertEquals("1017",((MarketObservation.Scalar)state.get(OI).value()).number().toPlainString());
            assertEquals("4294967295",((MarketObservation.Scalar)state.get(PRIOR_OI).value()).number().toPlainString());
            assertEquals(RECEIPT,state.get(OI).origin().clocks().receipt());
            assertNull(state.get(OI).origin().clocks().exchange());
            String changed = mapper.writeValueAsString(packet).replace("1001","999");
            assertNotEquals(mapper.writeValueAsString(packet),changed);
            assertThrows(IllegalStateException.class, () -> inbox.accept(
                    new ConsumerRecord<>(s.topic(),0,8,packet.key(),changed)));
            assertEquals(2,jdbc.queryForObject("""
                    SELECT count(*) FROM native_market_evidence WHERE evidence#>>'{fields,INDEX_CHANGE}' IN ('-77','12')
                    """,Integer.class));
            System.out.println("CUSTODY frames=6 physical=12 duplicate=3 sql=9 components=8 offset=12 pending=0");
        } finally {broker.destroy();}
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="isolated.test.infrastructure",matches="true")
    void fullGroupReplyLostBeforeRetirementAcrossBothRestarts() throws Exception {
        var single = settings(10,0);
        var s = new NativeSettings(dir,single.topic(),single.group(),single.master(),1,single.bindings(),
                4096,8192,10,81920,0,8,100,20,100,500,3000).grouped(4,200,8);
        var exe = Path.of("rust/target/debug/rust-sidecar").toAbsolutePath();
        assertEquals(0,new ProcessBuilder("cargo","build","--locked","--offline","-p","sidecar")
                .directory(Path.of("rust").toFile()).inheritIO().start().waitFor());
        var broker = new EmbeddedKafkaKraftBroker(1,1,s.topic());
        broker.afterPropertiesSet();
        try (var pg = EmbeddedPostgres.builder().start();
             var admin = Admin.create(Map.of("bootstrap.servers",broker.getBrokersAsString()))) {
            int port;
            try(var socket = new ServerSocket(0)) {port = socket.getLocalPort();}
            var props = new RustSidecarProperties(true,exe.toString(),"127.0.0.1",port,broker.getBrokersAsString(),
                    "unused",Duration.ofSeconds(10),Duration.ofSeconds(30),0,null,null);
            var jdbc = new JdbcTemplate(pg.getPostgresDatabase());
            for (String migration : List.of("V51__typed_market_observations","V53__native_market_evidence"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+migration+".sql")));
            var mapper = new ObjectMapper().findAndRegisterModules();
            var journal = new ObservationJournal(jdbc,mapper);
            var inbox=new NativeInbox(jdbc,journal,s,Clock.systemUTC());
            var group=List.of(frame(s,1,oi(0)),frame(s,2,oi(1001)),frame(s,3,oi(1002)));
            var first=start(s,props);
            try (var disk=new NativeSpool(s)) {
                disk.seal(group);
                assertThrows(IOException.class,()->disk.stepGroup(batch->{
                    var observed=first.observeGroup(batch);
                    for(int i=0;i<group.size();i++) NativeSpool.check(group.get(i),observed.get(i));
                    assertTrue(first.currentProcessForTesting().destroyForcibly().waitFor(5,TimeUnit.SECONDS));
                    return observed.subList(0,2);
                }));
                assertEquals(3,disk.pending());
                assertEquals(0,disk.acknowledgements());
            } finally {first.stop();}
            var second=start(s,props);
            try (var disk=new NativeSpool(s)) {
                assertEquals(3,disk.stepGroup(second::observeGroup));
                assertEquals(0,disk.pending());
            } finally {second.stop();}
            var registry=new SimpleMeterRegistry();
            var listener=new NativeConfiguration().nativeListener(s,props,inbox,registry);
            listener.start();
            try {
                await().atMost(Duration.ofSeconds(30)).until(()->{
                    var off=admin.listConsumerGroupOffsets(s.group()).partitionsToOffsetAndMetadata()
                            .get(5,TimeUnit.SECONDS).get(new TopicPartition(s.topic(),0));
                    return off!=null && off.offset()==6;
                });
            } finally {listener.stop();}
            assertEquals(3,jdbc.queryForObject("SELECT count(*) FROM native_market_evidence",Integer.class));
            assertEquals(3,jdbc.queryForObject("SELECT count(*) FROM typed_market_observations",Integer.class));
            assertEquals(3,registry.get("native.shadow.sql").tag("result","DUPLICATE").counter().count());
            System.out.println("SEGMENT physical=6 offset=6 sql=3 typed=3 pending=0 duplicates=3");
        } finally {broker.destroy();}
    }
}
