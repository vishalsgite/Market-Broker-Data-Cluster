package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.rust.*;
import com.marketdata.connectivity.websocket.DhanWebSocketFrameListener;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.net.http.WebSocket;
import java.nio.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static com.marketdata.rustsidecar.nativefeed.NativeContractTest.*;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static java.util.concurrent.TimeUnit.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AdmissionContinuityTest {
    @TempDir Path dir;
    static final int GROUP=32, QUEUE=512, EXTRA=236, BASE=GROUP+QUEUE, TOTAL=BASE+EXTRA+1;
    static final ObjectMapper JSON=new ObjectMapper();

    static NativeSettings settings(Path root) {
        return new NativeSettings(root,"native-test","isolated",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,CANON,"X","S",0)),
                1024,4096,8192,33554432,0,64,20000,2,250,5000,4000,
                new NativeSettings.Flush(GROUP,22000,QUEUE,true));
    }
    static final class Hold implements Runnable {
        final CountDownLatch entered=new CountDownLatch(1), release=new CountDownLatch(1);
        public void run() {
            entered.countDown();
            try {
                if (!release.await(15,SECONDS)) throw new IllegalStateException("test barrier expired");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }
    static int value(Frame f) {
        return ByteBuffer.wrap(Base64.getDecoder().decode(f.payload())).order(ByteOrder.LITTLE_ENDIAN).getInt(8);
    }
    static SidecarMessage.Observed receipt(Frame f) {
        var p=new Packet(3,f.capture(),0,f.capture().id(0,0).key(),1,2,CANON,"OI_ONLY",5,12,f.payload(),
                JSON.createObjectNode().put("OI",value(f)),"OBSERVED");
        return new SidecarMessage.Observed("test",List.of(new SidecarMessage.Outcome(p,"ACKNOWLEDGED")),1,2);
    }
    static void verifyDisk(NativeSettings cfg,String path,long refused,long elapsed) throws Exception {
        var seen=new ArrayList<Integer>();
        var ids=new HashSet<String>();
        try(var disk=new NativeSpool(cfg)) {
            int recovered=disk.pending();
            while(disk.pending()>0)assertTrue(disk.step(f->{
                int i=value(f);
                assertArrayEquals(oi(i),Base64.getDecoder().decode(f.payload()));
                assertTrue(ids.add(f.capture().id(0,0).key()));
                seen.add(i);
                if (path.equals("direct")) assertEquals(frame(cfg,i,oi(i)),f);
                return receipt(f);
            }));
            System.out.printf("SATURATION %s held=32 queue=512 additional=236 next=1 refused=%d recovered=%d unique=%d last=%d gap=%s stallNs=%d%n",
                    path,refused,recovered,ids.size(),seen.getLast(),disk.coverageGap(),elapsed);
            assertEquals(TOTAL,refused+recovered);
            assertEquals(TOTAL,seen.getLast());
            assertEquals(0,refused);
            assertFalse(disk.coverageGap());
            assertEquals(java.util.stream.IntStream.rangeClosed(1,TOTAL).boxed().toList(),seen);
            assertEquals(TOTAL,disk.acknowledgements());
        }
    }

    @Test void heldWriterResumesAllOriginalIdentities() throws Exception {
        var cfg=settings(dir);
        var hold=new Hold();
        var frames=java.util.stream.IntStream.rangeClosed(1,TOTAL).mapToObj(i->frame(cfg,i,oi(i))).toList();
        var completions=new ArrayList<CompletionStage<Boolean>>();
        long elapsed;
        int refused;
        try(var disk=new NativeSpool(cfg,hold);var producer=Executors.newSingleThreadExecutor()) {
            // This fixture uses a single submitting thread and an independent disk writer.
            try {
                for(int i=0;i<GROUP;i++)completions.add(disk.defer(frames.get(i)));
                assertTrue(hold.entered.await(5,SECONDS));
                assertEquals(0,disk.queued());
                for(int i=GROUP;i<BASE;i++) {
                    assertEquals(i-GROUP,disk.queued());
                    completions.add(disk.defer(frames.get(i)));
                }
                assertEquals(QUEUE,disk.queued());
                assertTrue(completions.stream().noneMatch(t->t.toCompletableFuture().isDone()));
                var start=new CountDownLatch(1);
                var overflow=producer.submit(()->{
                    int failed=0;
                    start.countDown();
                    for(int i=BASE;i<BASE+EXTRA;i++) {
                        try { completions.add(disk.defer(frames.get(i))); }
                        catch(IOException expected){ failed++; }
                    }
                    return failed;
                });
                assertTrue(start.await(5,SECONDS));
                long t=System.nanoTime();
                assertFalse(hold.release.await(800,MILLISECONDS));
                elapsed=System.nanoTime()-t;
                hold.release.countDown();
                refused=overflow.get(5,SECONDS);
                for(var c:completions)assertTrue(c.toCompletableFuture().get(5,SECONDS));
                assertTrue(disk.defer(frames.getLast()).toCompletableFuture().get(5,SECONDS));
            } finally { hold.release.countDown(); }
        }
        verifyDisk(cfg,"direct",refused,elapsed);
    }

    @Test void socketDemandResumesWithoutSkippingTheTail() throws Exception {
        var cfg=settings(dir);
        var hold=new Hold();
        var manager=mock(RustSidecarLifecycleManager.class);
        when(manager.observeGroup(anyList())).thenThrow(new IOException("offline"));
        var owner=mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var metrics=new SimpleMeterRegistry();
        var drops=new AtomicLong();
        long elapsed;
        try(var disk=new NativeSpool(cfg,hold);
            var relay=new NativeRelay(cfg,disk,manager,owner,metrics);
            var bridge=new RustFrameForwardingBridge(Optional.empty(),mock(MarketDataIngestionService.class),
                    mock(RawFrameDiskSpooler.class),Optional.of(relay));
            var sender=Executors.newSingleThreadExecutor()) {
            var ws=mock(WebSocket.class);
            var demand=new Semaphore(0);
            doAnswer(call->{demand.release();return null;}).when(ws).request(1);
            var listener=new DhanWebSocketFrameListener(new WebSocketConnection(new ConnectionIdentifier("fixture")),
                    mock(HeartbeatMonitor.class,withSettings().stubOnly()),()->{},bridge,i->fail(),drops);
            listener.onOpen(ws);
            var tail=new CountDownLatch(1);
            try {
                var sent=sender.submit(()->{
                    for(int i=1;i<TOTAL;i++){
                        if(i==BASE)tail.countDown();
                        assertTrue(demand.tryAcquire(6,SECONDS));
                        listener.onBinary(ws,ByteBuffer.wrap(oi(i)),true);
                    }
                    return true;
                });
                assertTrue(hold.entered.await(5,SECONDS));
                assertTrue(tail.await(5,SECONDS));
                long t=System.nanoTime();
                assertFalse(hold.release.await(1500,MILLISECONDS));
                elapsed=System.nanoTime()-t;
                hold.release.countDown();
                assertTrue(sent.get(6,SECONDS));
                org.awaitility.Awaitility.await().atMost(6,SECONDS).until(()->
                        metrics.get("native.shadow.memory.unconfirmed").gauge().value()==0);
                assertTrue(demand.tryAcquire(5,SECONDS));
                listener.onBinary(ws,ByteBuffer.wrap(oi(TOTAL)),true);
            } finally { hold.release.countDown(); }
        }
        verifyDisk(cfg,"socket",drops.get(),elapsed);
    }
}
