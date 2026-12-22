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

class RecoveryReviewTest {
    @TempDir Path dir;

    private NativeSettings settings(int maxFrame,int file,int records,int batch,int pending,long reserve) {
        return new NativeSettings(dir,"native-test","isolated",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,CANON,"X","S",0),
                        new NativeSettings.Binding("KITE",257,null,CANON,"X","I",2)),
                maxFrame,file,pending,1048576,reserve,batch,2000,20,100,500,3000,
                new NativeSettings.Flush(records,2000,records,records>1));
    }
    private NativeSettings cfg() {return settings(1024,4096,2,2,32,0);}
    private Frame kite(int i,String hex) {
        return Frame.of(cfg(),"kite","test",HexFormat.of().parseHex(hex),
                new Delivery.Capture(new UUID(3,4),i),RECEIPT,i);
    }
    private Frame valid(int i) {return kite(i,"000100080000010100002ee1");}
    private void isolate(NativeSpool disk) throws Exception {
        assertThrows(NativeSpool.MalformedFrame.class,()->disk.step(f->{throw new NativeSpool.MalformedFrame();}));
        assertEquals(0,disk.pending());
    }
    @Test void sameMalformedAcrossTwoRestartsCannotBlockNeighbour() throws Exception {
        var bad=kite(1,"0000");
        try(var disk=new NativeSpool(cfg())) {
            assertTrue(disk.admit(bad));
            isolate(disk);
            assertEquals(1,disk.quarantineCount());
        }
        var seen=new ArrayList<Long>();
        int repeats=0;
        for(int i=0;i<2;i++)try(var disk=new NativeSpool(cfg())) {
            if(i==0) {
                try {if(disk.admit(bad)) repeats++;}
                catch(IOException refused){assertTrue(refused.getMessage().contains("quarantined"));}
                assertTrue(disk.admit(valid(2)));
            }
            for(int j=0;j<3;j++)try {
                disk.step(f->{
                    if(f.equals(bad)) throw new NativeSpool.MalformedFrame();
                    seen.add(f.capture().frame());
                    throw new IOException("offline");
                });
            } catch(IOException e){System.out.println("ATTEMPT "+i+" "+j+" "+e.getMessage()+" pending="+disk.pending());}
        }
        System.out.println("REPEAT admitted="+repeats+" neighbour="+seen.size());
        assertEquals(Collections.nCopies(6,2L),seen);
        assertEquals(0,repeats);
    }

    @ParameterizedTest
    @ValueSource(ints={1,2})
    void existingFilesSurviveTighterAcquisitionLimit(int count) throws Exception {
        try(var disk=new NativeSpool(cfg())) {
            if(count==1)assertTrue(disk.admit(valid(1)));
            else disk.seal(List.of(valid(1),valid(2)));
        }
        var seen=new ArrayList<Frame>();
        try(var disk=new NativeSpool(settings(8,4096,2,2,32,0))) {
            assertThrows(IOException.class,()->disk.stepGroup(g->{seen.addAll(g); throw new IOException("offline");}));
            System.out.println("LIMIT count="+count+" selected="+seen.size());
            assertEquals(valid(1),seen.getFirst());
            assertEquals(count,disk.pending());
            assertThrows(IOException.class,()->disk.admit(valid(3)));
        }
    }

    private final ObjectMapper json=new ObjectMapper();
    private Frame oiFrame(int id){return frame(cfg(),id,oi(id));}
    private SidecarMessage.Observed ack(Frame f) {
        var packet=new Packet(3,f.capture(),0,f.capture().id(0,0).key(),1,2,CANON,"OI_ONLY",5,12,f.payload(),
                json.createObjectNode().put("OI",f.capture().frame()),"OBSERVED");
        return new SidecarMessage.Observed("test",List.of(new SidecarMessage.Outcome(packet,"ACKNOWLEDGED")),1,2);
    }
    private Path find(String pattern) throws IOException {
        try(var files=Files.newDirectoryStream(dir,pattern)){return files.iterator().next();}
    }
    @Test void collisionAlreadyOnDiskRetainsBothFilesAndAccountsCapacity() throws Exception {
        Path file;
        try(var d=new NativeSpool(cfg())){
            assertTrue(d.admit(kite(1,"0000")));
            file=find("*.ready");
            isolate(d);
            assertThrows(IOException.class,()->d.defer(valid(1)));
            assertTrue(d.admit(kite(2,"0000")));
            isolate(d);
            assertTrue(d.admit(oiFrame(3)));
        }
        var original=Path.of(file+".bad");
        var bytes=Files.readAllBytes(original);
        Files.write(file,bytes,StandardOpenOption.CREATE_NEW);
        for(int i=0;i<2;i++)try(var d=new NativeSpool(settings(1024,4096,2,2,4,0))){
            assertEquals(3,d.quarantineCount());
            assertArrayEquals(bytes,Files.readAllBytes(original));
            assertTrue(Files.exists(find("*.ready.*.bad")));
            assertThrows(IOException.class,()->d.admit(valid(1)));
            if(i==0){
                assertThrows(IOException.class,()->d.admit(oiFrame(4)));
                assertTrue(d.step(this::ack));
            }
            assertEquals(0,d.pending());
            assertEquals(3L*bytes.length,d.bytes());
        }
    }

    @Test void recoveredCursorSmallerFileAndBatchThenExpandedLimits() throws Exception {
        var frames=new ArrayList<Frame>();
        for(int i=1;i<=8;i++)frames.add(oiFrame(i));
        try(var d=new NativeSpool(settings(1024,4096,8,8,32,0))){
            d.seal(frames);
            assertTrue(d.bytes()>2100);
        }
        assertThrows(IOException.class,()->new NativeSpool(settings(8,2100,1,1,7,0)));
        try(var d=new NativeSpool(settings(8,2100,1,1,8,Long.MAX_VALUE))){
            assertTrue(d.step(f->{assertEquals(oiFrame(1),f);return ack(f);}));
            assertEquals(7,d.pending());
            assertThrows(IOException.class,()->d.admit(kite(10,"0000")));
        }
        try(var d=new NativeSpool(settings(2048,8192,16,16,64,0))){
            assertEquals(7,d.stepGroup(g->{assertEquals(frames.subList(1,8),g);return g.stream().map(this::ack).toList();}));
        }
    }

    @ParameterizedTest
    @ValueSource(strings={"topic","mapping","master","quantity","scale","contract","roster"})
    void authorityIsIndependentOfOperationalLimits(String variant) throws Exception {
        var s=cfg();
        var bindings=new ArrayList<>(s.bindings().reversed());
        var t=new NativeSettings.Terms("unqualified",variant.equals("contract")?"v2":"unqualified",
                variant.equals("quantity")?"lots":"wire","unqualified","unqualified","IST-date","unqualified");
        bindings.set(0,new NativeSettings.Binding("KITE",257,null,CANON,"X","I",variant.equals("scale")?0:2,t));
        var update=new NativeSettings(dir,variant.equals("topic")?"new":s.topic(),s.group(),
                variant.equals("master")?UUID.randomUUID():s.master(),variant.equals("mapping")?2:1,
                bindings,512,4096,8,131072,0,2,10,20,80,500,3000);
        try(var d=new NativeSpool(s)){d.seal(List.of(oiFrame(1),oiFrame(2)));}
        try(var d=new NativeSpool(update)){
            if(variant.equals("roster"))assertTrue(d.step(this::ack));
            else {
                assertThrows(IOException.class,()->d.step(f->fail()));
                assertEquals(1,d.unavailableFiles());
                assertTrue(d.admit(frame(update,3,oi(3))));
                assertTrue(d.step(f->{assertEquals(3,f.capture().frame());return ack(f);}));
                assertEquals(2,d.pending());
            }
            assertEquals(0,d.quarantineCount());
        }
        try(var d=new NativeSpool(s)){
            assertTrue(d.step(this::ack));
            assertEquals(0,d.pending());
        }
    }
    @Test void partialLegacyRepeatedQuarantineAcrossReopen() throws Exception {
        var body=json.writeValueAsBytes(Map.of("version",1,"frames",List.of(kite(1,"0000"),oiFrame(2),oiFrame(3))));
        var original=ByteBuffer.allocate(68+body.length).putInt(body.length)
                .put(digest(body).getBytes(java.nio.charset.StandardCharsets.US_ASCII)).put(body).array();
        for(int pass=1;pass<=2;pass++) {
            Files.write(dir.resolve("capture-"+new UUID(3,4)+"-0000000000000000001.group.ready"),original,StandardOpenOption.CREATE_NEW);
            try(var d=new NativeSpool(settings(8,2100,1,1,8,0))){assertTrue(d.step(this::ack));}
            try(var d=new NativeSpool(cfg())){
                assertTrue(d.step(this::ack));
                assertEquals(pass,d.quarantineCount());
                assertEquals(0,d.pending());
                assertEquals(pass*original.length,d.bytes());
            }
        }
    }

    @Test void delayedReplayRetainsDirectoryOwnershipUntilCompletion() throws Exception {
        var d=new NativeSpool(cfg());
        assertTrue(d.admit(oiFrame(1)));
        var enter=new CountDownLatch(1);
        var leave=new CountDownLatch(1);
        try(var pool=Executors.newSingleThreadExecutor()){
            var work=pool.submit(()->d.step(f->{enter.countDown();leave.await(5,TimeUnit.SECONDS);return ack(f);}));
            try{
                assertTrue(enter.await(3,TimeUnit.SECONDS));
                assertThrows(IOException.class,d::close);
                assertThrows(java.nio.channels.OverlappingFileLockException.class,()->new NativeSpool(cfg()));
                assertThrows(IOException.class,()->d.defer(oiFrame(2)));
            }finally{leave.countDown();}
            assertTrue(work.get());
        }
        d.close();
        try(var next=new NativeSpool(cfg())){assertEquals(0,next.pending());}
    }

    @Test void stalledWriterAndRefusalRemainVisibleThroughRestart() throws Exception {
        var owner=mock(com.marketdata.connectivity.ownership.LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var manager=mock(com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager.class);
        when(manager.isReadyForProductionFrames()).thenReturn(true);
        var metrics=new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        try(var d=new NativeSpool(cfg());var relay=new NativeRelay(cfg(),d,manager,owner,metrics)){
            assertEquals("UP",relay.health().getStatus().getCode());
            var replies=new ArrayList<CompletionStage<Boolean>>();
            synchronized(d){
                for(int i=0;i<6;i++)replies.add(relay.deferDhan(oi(i),"fixture"));
                assertTrue(replies.stream().anyMatch(r->Boolean.FALSE.equals(r.toCompletableFuture().getNow(null))));
                assertEquals("DOWN",CompletableFuture.supplyAsync(()->relay.health().getStatus().getCode()).get(1,TimeUnit.SECONDS));
                assertTrue(d.coverageGap());
            }
            for(var stage:replies)stage.toCompletableFuture().get(2,TimeUnit.SECONDS);
            assertTrue(d.pending()>0);
        }
        try(var d=new NativeSpool(cfg())){assertTrue(d.coverageGap());assertTrue(d.pending()>0);}
    }
    @Test void gracefulFenceDrainsAlreadySubmittedWork() throws Exception {
        var d=new NativeSpool(cfg());
        var a=d.defer(oiFrame(1));
        var b=d.defer(oiFrame(2));
        d.close();
        assertTrue(a.toCompletableFuture().get());
        assertTrue(b.toCompletableFuture().get());
        assertThrows(IOException.class,()->d.admit(oiFrame(3)));
        try(var next=new NativeSpool(cfg())){
            assertFalse(next.coverageGap());
            assertEquals(2,next.pending());
        }
    }

    @Test void brokerFailureThenDiskReserveAndShutdownLeaveOriginalFile() throws Exception {
        try(var disk=new NativeSpool(cfg())){assertTrue(disk.admit(oiFrame(1)));}
        var limits=settings(1024,4096,2,2,32,Long.MAX_VALUE);
        var owner=mock(com.marketdata.connectivity.ownership.LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var manager=mock(com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager.class);
        when(manager.isReadyForProductionFrames()).thenReturn(true);
        when(manager.observeGroup(anyList())).thenThrow(new IOException("broker unavailable"));
        var metrics=new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        try(var d=new NativeSpool(limits);var relay=new NativeRelay(limits,d,manager,owner,metrics)){
            verify(manager,timeout(2000)).observeGroup(anyList());
            assertFalse(relay.deferDhan(oi(2),"fixture").toCompletableFuture().get(2,TimeUnit.SECONDS));
            assertEquals(1,d.pending());
            assertEquals("DOWN",relay.health().getStatus().getCode());
        }
        assertEquals(1,metrics.get("native.shadow.shutdown").tag("result","pending").counter().count());
        try(var d=new NativeSpool(cfg())){
            assertTrue(d.coverageGap());
            assertTrue(d.step(f->{assertEquals(oiFrame(1),f);return ack(f);}));
            assertEquals(0,d.pending());
        }
    }

    @Test void simultaneousReplayQuarantineAndExactAdmissionSerialize() throws Exception {
        var bad=kite(1,"0000");
        var delivery=new CountDownLatch(1);
        var release=new CountDownLatch(1);
        try(var d=new NativeSpool(cfg());var pool=Executors.newSingleThreadExecutor()){
            assertTrue(d.admit(bad));
            var result=pool.submit(()->d.step(f->{
                delivery.countDown();
                release.await(3,TimeUnit.SECONDS);
                throw new NativeSpool.MalformedFrame();
            }));
            assertTrue(delivery.await(2,TimeUnit.SECONDS));
            assertFalse(d.admit(bad));
            assertThrows(IllegalStateException.class,()->d.admit(kite(1,"0001")));
            assertTrue(d.admit(oiFrame(2)));
            release.countDown();
            assertInstanceOf(NativeSpool.MalformedFrame.class,assertThrows(ExecutionException.class,result::get).getCause());
            assertThrows(IOException.class,()->d.admit(bad));
            assertTrue(d.step(this::ack));
            assertEquals(1,d.quarantineCount());
        }
    }
    @Test void interruptedIsolationRetainsEvidenceForRetry() throws Exception {
        try(var d=new NativeSpool(cfg())){
            assertTrue(d.admit(kite(1,"0000")));
            var original=find("*.ready");
            var held=dir.resolve("fixture-held");
            assertThrows(IOException.class,()->d.step(f->{
                Files.move(original,held);
                throw new NativeSpool.MalformedFrame();
            }));
            assertEquals(1,d.pending());
            assertEquals(0,d.quarantineCount());
            Files.move(held,original);
            isolate(d);
        }
    }

    @Test void abandonedNonceReservesLeaderWithoutClosingOtherAdmissions() throws Exception {
        Path torn=dir.resolve("capture-"+new UUID(3,4)+"-0000000000000000001.group.ready."+UUID.randomUUID()+".writing");
        Files.write(torn,new byte[]{7},StandardOpenOption.CREATE_NEW);
        try(var d=new NativeSpool(cfg())){
            assertThrows(IOException.class,()->d.admit(oiFrame(1)));
            assertTrue(d.admit(oiFrame(3)));
            assertTrue(d.step(this::ack));
            assertTrue(d.coverageGap());
            assertArrayEquals(new byte[]{7},Files.readAllBytes(torn));
        }
    }
}
