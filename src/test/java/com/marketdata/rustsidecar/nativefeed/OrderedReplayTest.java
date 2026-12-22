package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.ObservationJournal;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.nio.ByteBuffer;
import com.marketdata.observation.Delivery;
import static org.mockito.Mockito.*;
import java.nio.file.*;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.*;

import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static com.marketdata.rustsidecar.nativefeed.NativeContractTest.*;
import static org.junit.jupiter.api.Assertions.*;

class OrderedReplayTest {
    @TempDir Path dir;
    private final ObjectMapper json=new ObjectMapper().findAndRegisterModules();

    private NativeSettings config(int batch) {
        return new NativeSettings(dir,"native-test","isolated",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,CANON,"X","S",0),
                        new NativeSettings.Binding("KITE",257,null,CANON,"X","I",2)),
                1024,4096,256,1048576,0,batch,2000,20,100,500,3000)
                .grouped(Math.min(8,batch),0,16);
    }

    private Frame capture(int i) { return frame(config(64),i,oi(i)); }

    private Frame kite(int i,byte[] bytes) {
        return Frame.of(config(64),"kite","test",bytes,new Delivery.Capture(new UUID(3,4),i),RECEIPT,i);
    }

    private void seal(NativeSpool spool,List<Integer> ids) throws Exception {
        spool.seal(ids.stream().map(this::capture).toList());
    }

    private List<Long> next(NativeSpool spool) throws Exception {
        var ids=new ArrayList<Long>();
        assertEquals(spool.stepGroup(batch->{
            batch.forEach(f->ids.add(f.capture().frame()));
            return batch.stream().map(this::ack).toList();
        }),ids.size());
        return ids;
    }

    @ParameterizedTest
    @ValueSource(ints={2,64,-2,-64})
    void crossSegmentPrefixAndRestart(int limit) throws Exception {
        int size=Math.abs(limit);
        var cfg=config(size);
        try(var disk=new NativeSpool(cfg)) {
            seal(disk,size==2?List.of(1,3):List.of(1,2,3,4,5,6,7,65));
            for(int i=size==2?2:8;i<=size;i++) seal(disk,List.of(i));
            if(limit>0) checkPrefix(disk,size);
        }
        if(limit<0)try(var disk=new NativeSpool(cfg)) {checkPrefix(disk,size);}
        try(var disk=new NativeSpool(cfg)) {
            assertEquals(1,disk.pending());
            assertEquals(List.of((long)size+1),next(disk));
            assertEquals(0,disk.pending());
        }
    }

    private void checkPrefix(NativeSpool disk,int size) throws Exception {
        var ids=next(disk);
        System.out.println("PREFIX limit="+size+" last="+ids.getLast());
        assertEquals(java.util.stream.LongStream.rangeClosed(1,size).boxed().toList(),ids);
    }

    @Test void independentRandomSegmentSchedules() throws Exception {
        var rng=new Random(38071);
        var cfg=config(8);
        for(int trial=0;trial<12;trial++) {
            var input=new ArrayList<Integer>();
            for(int i=1;i<=40;i++) if(rng.nextBoolean()) input.add(i);
            var oracle=input.stream().map(Integer::longValue).toList();
            Collections.shuffle(input,rng);
            try(var disk=new NativeSpool(cfg);var pool=Executors.newFixedThreadPool(4)){
                var futures=new ArrayList<Future<Void>>();
                for(int i=0;i<input.size();i+=4) {
                    var group=input.subList(i,Math.min(input.size(),i+4));
                    futures.add(pool.submit(()->{seal(disk,group);return null;}));
                }
                for(var future:futures)future.get(5,TimeUnit.SECONDS);
            }
            var actual=new ArrayList<Long>();
            while(actual.size()<oracle.size())try(var disk=new NativeSpool(cfg)){
                var got=next(disk);
                assertFalse(got.isEmpty());
                actual.addAll(got);
            }
            assertEquals(oracle,actual);
        }
    }

    @Test void invalidBoundariesCannotJoinGroup() throws Exception {
        try(var disk=new NativeSpool(config(8))) {
            for(String hex:List.of("0000","1001","0001","000200080000010100002ee1",
                    "000100070000010100002e","0001000800","000100080000010100002ee100")){
                var invalid=kite(1,HexFormat.of().parseHex(hex));
                assertThrows(IOException.class,()->disk.seal(List.of(invalid,capture(2))),hex);
            }
            for(int n:new int[]{0,7,13,256}){
                var data=oi(1);
                data[1]=(byte)n;
                data[2]=(byte)(n>>8);
                assertThrows(IOException.class,()->disk.seal(List.of(frame(config(8),1,data),capture(2))));
            }
            assertEquals(0,disk.pending());
        }
    }

    @ParameterizedTest @ValueSource(ints={1,2,3})
    void legacyMalformedMemberKeepsBytesAndValidNeighbours(int bad) throws Exception {
        var members=new ArrayList<Frame>();
        for(int i=1;i<=3;i++) members.add(i==bad?kite(i,new byte[2]):capture(i));
        var body=json.writeValueAsBytes(Map.of("version",1,"frames",members));
        var original=ByteBuffer.allocate(68+body.length).putInt(body.length)
                .put(digest(body).getBytes(java.nio.charset.StandardCharsets.US_ASCII)).put(body).array();
        Files.write(dir.resolve("capture-"+new UUID(3,4)+"-0000000000000000001.group.ready"),original);
        var cfg=config(8);
        try(var disk=new NativeSpool(cfg)){
            assertThrows(IOException.class,()->disk.stepGroup(g->{throw new IOException("offline");}));
            assertEquals(0,disk.quarantineCount());
        }
        try(var disk=new NativeSpool(cfg)){
            if(bad==1) {
                // An excluded malformed leader still names the original physical segment.
                assertThrows(IOException.class,()->seal(disk,List.of(1,4)));
            }
            var valid=members.stream().filter(x->x.capture().frame()!=bad).toList();
            assertEquals(2,disk.stepGroup(g->{
                assertEquals(valid,g);
                return g.stream().map(this::ack).toList();
            }));
            assertEquals(0,disk.pending());
            assertEquals(1,disk.quarantineCount());
        }
        try(var files=Files.newDirectoryStream(dir,"*.bad")){
            assertArrayEquals(original,Files.readAllBytes(files.iterator().next()));
        }
    }

    @Test void mixedControlIsSymmetricEvidenceOnly() {
        var fixture=new AuthorityReviewTest();
        var listener=fixture.listener();
        listener.onOpen(fixture.a);
        var control=fixture.disconnect;
        for(byte[] data:List.of(ByteBuffer.allocate(22).put(control).put(oi(1)).array(),
                ByteBuffer.allocate(22).put(oi(1)).put(control).array(),
                ByteBuffer.allocate(20).put(control).put(control).array())) {
            listener.onBinary(fixture.a,ByteBuffer.wrap(data,0,6),false);
            listener.onBinary(fixture.a,ByteBuffer.wrap(data,6,data.length-6),true);
            assertTrue(fixture.reasons.isEmpty());
            verify(fixture.bridge).tryForward(eq(data),anyString(),eq("dhan"));
        }
        fixture.listener().onOpen(fixture.b);
        listener.onBinary(fixture.a,ByteBuffer.wrap(control),true);
        assertTrue(fixture.reasons.isEmpty());
    }

    @Test void sequentialCallsMeasurePhysicalForces() throws Exception {
        try(var disk=new NativeSpool(config(8).grouped(8,1200,16))){
            long t=System.nanoTime();
            for(int i=1;i<=80;i++)assertTrue(disk.admit(capture(i)));
            System.out.printf("SERIAL offers=80 pending=%d flushes=%d forcePathUs=%d elapsedUs=%d%n",
                    disk.pending(),disk.flushes(),disk.flushNanos()/1000,(System.nanoTime()-t)/1000);
            assertEquals(80,disk.flushes());
            assertEquals(80,disk.pending());
        }
    }

    @Test void deferredQueueCannotConfirmBeforeForceOrIgnoreExhaustion() throws Exception {
        var s=config(8);
        var cfg=new NativeSettings(dir,s.topic(),s.group(),s.master(),1,s.bindings(),
                1024,4096,256,1048576,0,8,2000,20,100,500,3000,new NativeSettings.Flush(8,0,8,true));
        try(var disk=new NativeSpool(cfg)){
            var replies=new ArrayList<CompletableFuture<Boolean>>();
            synchronized(disk){
                replies.add(disk.defer(capture(1)).toCompletableFuture());
                org.awaitility.Awaitility.await().atMost(5,TimeUnit.SECONDS).until(()->disk.queued()==0);
                for(int i=2;i<=9;i++)replies.add(disk.defer(capture(i)).toCompletableFuture());
                assertThrows(IOException.class,()->disk.defer(capture(10)));
                assertEquals(0,disk.pending());
                assertTrue(replies.stream().noneMatch(Future::isDone));
            }
            for(var reply:replies)assertTrue(reply.get(5,TimeUnit.SECONDS));
            assertEquals(9,disk.pending());
            assertEquals(2,disk.flushes());
        }
        try(var disk=new NativeSpool(cfg)){
            assertEquals(java.util.stream.LongStream.rangeClosed(1,8).boxed().toList(),next(disk));
            assertEquals(List.of(9L),next(disk));
        }
    }

    @Test void temporaryReadFailureLeavesEntireGroupForRecovery() throws Exception {
        try(var disk=new NativeSpool(config(2))){
            seal(disk,List.of(1,3));
            seal(disk,List.of(2));
            try(var files=Files.newDirectoryStream(dir,"*.group.ready")){
                var file=files.iterator().next();
                var held=Files.move(file,dir.resolve("unavailable"));
                assertThrows(IOException.class,()->next(disk));
                assertEquals(3,disk.pending());
                assertEquals(0,disk.quarantineCount());
                Files.move(held,file);
            }
            assertThrows(IOException.class,()->disk.stepGroup(g->List.of(ack(g.getFirst()))));
            assertEquals(3,disk.pending());
            assertEquals(List.of(1L,2L),next(disk));
        }
        try(var disk=new NativeSpool(config(2))){
            assertEquals(List.of(3L),next(disk));
        }
    }

    @Test void oldRosterRemainsPendingWithoutBlockingNewAuthority() throws Exception {
        var cfg=config(2);
        var old=new NativeSettings(dir,cfg.topic(),cfg.group(),cfg.master(),2,cfg.bindings(),
                1024,4096,256,1048576,0,2,2000,20,100,500,3000).grouped(2,0,16);
        try(var disk=new NativeSpool(old)){
            disk.seal(List.of(frame(old,1,oi(2)),frame(old,2,oi(3))));
        }
        try(var disk=new NativeSpool(cfg)){
            seal(disk,List.of(3,5));
            assertThrows(IOException.class,()->next(disk));
            assertEquals(List.of(3L,5L),next(disk));
            assertEquals(2,disk.pending());
            assertThrows(IOException.class,()->next(disk));
        }
    }

    @Test void everyInstrumentSeesAllRequiredTransitions() {
        for(boolean hot:List.of(true,false)){
            var tape=new TransitionTape(48,1030,hot);
            var types=new HashMap<Integer,Set<Byte>>();
            for(int i=0;i<61800;i++){
                var raw=tape.next(i);
                var packet=ByteBuffer.wrap(raw).order(java.nio.ByteOrder.LITTLE_ENDIAN);
                assertEquals(raw.length,packet.getShort(1));
                types.computeIfAbsent(packet.getInt(4),k->new HashSet<>()).add(raw[0]);
            }
            assertEquals(48,types.size());
            types.values().forEach(k->assertEquals(5,k.size()));
            tape.verify(false);
        }
    }

    @Test void corruptPartialCursorPreservesSealedEvidence() throws Exception {
        try(var disk=new NativeSpool(config(2))) {
            seal(disk,List.of(1,3));
            seal(disk,List.of(2));
            assertEquals(List.of(1L,2L),next(disk));
        }
        byte[] original;
        Path corrupt;
        try(var files=Files.newDirectoryStream(dir,"*.p1-*.group.ready")){
            var file=files.iterator().next();
            original=Files.readAllBytes(file);
            corrupt=file.resolveSibling(file.getFileName().toString().replace(".p1-",".p2-"));
            Files.move(file,corrupt);
        }
        try(var disk=new NativeSpool(config(2))){
            assertEquals(1,disk.quarantineCount());
            assertArrayEquals(original,Files.readAllBytes(Path.of(corrupt+".bad")));
        }
    }

    @Test void delayedUniqueAndDifferentGenerationsNeedNoMissingPredecessor() throws Exception {
        try(var disk=new NativeSpool(config(2))){
            seal(disk,List.of(3,8));
            assertEquals(List.of(3L,8L),next(disk));
            seal(disk,List.of(2));
            var other=Frame.of(config(2),"dhan","other",oi(2),new Delivery.Capture(
                    new UUID(9,10),2),RECEIPT,0);
            assertTrue(disk.admit(other));
            assertEquals(2,disk.stepGroup(g->{
                assertEquals(Set.of(other,capture(2)),Set.copyOf(g));
                return g.stream().map(this::ack).toList();
            }));
        }
    }

    @Test void zeroCountCannotEnterThroughOrdinaryKiteListener() {
        var connection=new com.marketdata.connectivity.connection.WebSocketConnection(
                com.marketdata.connectivity.model.ConnectionIdentifier.primary());
        var socket=mock(java.net.http.WebSocket.class);
        connection.setSocket(socket);
        var ingestion=mock(com.marketdata.ingestion.service.MarketDataIngestionService.class);
        var bridge=mock(com.marketdata.connectivity.rust.RustFrameForwardingBridge.class);
        var listener=new com.marketdata.connectivity.websocket.WebSocketFrameListener(connection,ingestion,
                mock(com.marketdata.connectivity.heartbeat.HeartbeatMonitor.class),
                mock(com.marketdata.observability.health.WebSocketLivenessHealthIndicator.class),()->{},bridge);
        listener.onBinary(socket,ByteBuffer.wrap(new byte[2]),true);
        verifyNoInteractions(bridge);
        var good=HexFormat.of().parseHex("000100080000010100002ee1");
        listener.onBinary(socket,ByteBuffer.wrap(good),true);
        verify(bridge).tryForward(eq(good),anyString(),eq("kite"));
    }

    @Test void incompleteMixedControlHasNoAuthorityAndValidStandaloneStillActs() {
        var fixture=new AuthorityReviewTest();
        var listener=fixture.listener();
        listener.onOpen(fixture.a);
        var bad=fixture.disconnect.clone();
        bad[1]=0;
        for(byte[] payload:List.of(ByteBuffer.allocate(22).put(bad).put(oi(7)).array(),
                ByteBuffer.allocate(22).put(oi(7)).put(bad).array())){
            listener.onBinary(fixture.a,ByteBuffer.wrap(payload),true);
            assertTrue(fixture.reasons.isEmpty());
        }
        listener.onBinary(fixture.a,ByteBuffer.wrap(fixture.disconnect),true);
        assertEquals(List.of(807),fixture.reasons);
    }

    @Test void completionAfterReplacementAccountsOnlyOriginalAttempt() {
        var fixture=new AuthorityReviewTest();
        var pending=new CompletableFuture<Boolean>();
        when(fixture.bridge.pendingDhan(any(),anyString())).thenReturn(Optional.of(pending));
        var rejected=new java.util.concurrent.atomic.AtomicLong();
        var listener=new com.marketdata.connectivity.websocket.DhanWebSocketFrameListener(fixture.conn,
                fixture.hb,()->fail(),fixture.bridge,fixture.reasons::add,rejected);
        listener.onOpen(fixture.a);
        listener.onBinary(fixture.a,ByteBuffer.wrap(oi(7)),true);
        assertEquals(0,rejected.get());
        fixture.listener().onOpen(fixture.b);
        pending.complete(false);
        assertEquals(1,rejected.get());
        assertSame(fixture.b,fixture.conn.getSocket());
        verify(fixture.bridge,never()).tryForward(any(),anyString(),anyString());
        verify(fixture.hb,times(1)).recordActivity(any());
    }

    private Packet packet(Frame f) {
        int units=java.nio.ByteBuffer.wrap(Base64.getDecoder().decode(f.payload()))
                .order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt(8);
        return new Packet(3,f.capture(),0,f.capture().id(0,0).key(),1,2,CANON,"OI_ONLY",5,12,f.payload(),
                json.createObjectNode().put("OI",units),"OBSERVED");
    }

    private SidecarMessage.Observed ack(Frame f) {
        return new SidecarMessage.Observed("test",List.of(new SidecarMessage.Outcome(packet(f),"ACKNOWLEDGED")),1,2);
    }

}
