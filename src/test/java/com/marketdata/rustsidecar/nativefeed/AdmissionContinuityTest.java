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
    public static void main(String[] args) throws Exception {
        var cfg=settings(Path.of(args[0]));
        var hold=new Hold();
        var seals=new AtomicInteger();
        var disk=new NativeSpool(cfg,()->{if(seals.incrementAndGet()>1)hold.run();});
        assertTrue(disk.defer(frame(cfg,1,oi(1))).toCompletableFuture().get(5,SECONDS));
        var submitted=new ArrayList<CompletableFuture<Boolean>>();
        submitted.add(disk.defer(frame(cfg,2,oi(2))).toCompletableFuture());
        assertTrue(hold.entered.await(5,SECONDS));
        for(int i=3;i<=4;i++)submitted.add(disk.defer(frame(cfg,i,oi(i))).toCompletableFuture());
        assertTrue(submitted.stream().noneMatch(CompletableFuture::isDone));
        assertEquals(2,disk.queued());
        System.out.println("R2 CRASH durable=1 held=1 queued=2");
        System.out.flush();
        Runtime.getRuntime().halt(19);
    }

    @Test void abruptExitDoesNotPromoteMemoryOrLosePendingCustody() throws Exception {
        var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-cp",System.getProperty("java.class.path"),getClass().getName(),dir.toString())
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try {
            assertTrue(child.waitFor(20,SECONDS));
            assertEquals(19,child.exitValue());
            assertTrue(child.inputReader().lines().anyMatch("R2 CRASH durable=1 held=1 queued=2"::equals));
        } finally { if(child.isAlive())child.destroyForcibly(); }
        var cfg=settings(dir);
        try(var disk=new NativeSpool(cfg)) {
            assertTrue(disk.coverageGap());
            assertEquals(1,disk.pending());
            assertTrue(disk.step(f->{assertEquals(frame(cfg,1,oi(1)),f);return receipt(f);}));
            assertEquals(0,disk.pending());
        }
        try(var disk=new NativeSpool(cfg)) {
            assertEquals(0,disk.pending());
            assertTrue(disk.coverageGap());
            System.out.println("R2 CRASH durable=1 replayed=1 unconfirmed=3 pending=0 gap=true");
        }
    }

    private NativeSettings small(int waitMs) {
        var s=settings(dir);
        return new NativeSettings(dir,s.topic(),s.group(),s.master(),s.mapping(),s.bindings(),
                1024,4096,64,4096*64,0,8,1000,1,50,2000,3000,new NativeSettings.Flush(2,1000,2,true,waitMs));
    }

    @Test void hardLimitDetailsSurviveQueueDrainAndRepeatedCleanOwners() throws Exception {
        assertThrows(IllegalArgumentException.class,()->small(0));
        var cfg=small(50);
        var barrier=new Hold();
        try(var disk=new NativeSpool(cfg,barrier)) {
            try {
                var head=disk.defer(frame(cfg,1,oi(1)));
                assertTrue(barrier.entered.await(5,SECONDS));
                for(int i=2;i<=3;i++)disk.defer(frame(cfg,i,oi(i)));
                assertEquals(2,disk.queued());
                assertThrows(IOException.class,()->disk.defer(frame(cfg,4,oi(4))));
                assertFalse(head.toCompletableFuture().isDone());
                assertEquals(1,disk.admissionWaits());
                assertTrue(disk.coverageGap());
                assertFalse(disk.coverageDetailFailed());
            } finally { barrier.release.countDown(); }
        }
        var path=dir.resolve("coverage.refusals");
        var bytes=java.nio.file.Files.readAllBytes(path);
        var item=JSON.readTree(bytes);
        assertEquals(4,item.at("/capture/frame").longValue());
        assertEquals(1,item.at("/members/0/security").longValue());
        assertEquals(2,item.at("/members/0/segment").intValue());
        assertEquals("ADMISSION_REJECTED",item.path("reason").asText());
        assertEquals("UNRESOLVED",item.path("status").asText());
        assertTrue(item.path("missingTicks").isNull());
        assertEquals(NativeWire.digest(oi(4)),item.path("payloadSha256").textValue());
        for(int turn=0;turn<2;turn++)try(var disk=new NativeSpool(cfg)){
            while(disk.pending()>0)assertTrue(disk.step(AdmissionContinuityTest::receipt));
            assertTrue(disk.coverageGap());
        }
        assertArrayEquals(bytes,java.nio.file.Files.readAllBytes(path));
        System.out.println("HARD received=4 queued=2 refused=1 drained=3 retained=1 owners=3");
    }

    @Test void cancellationWakesBlockedProducersAndPreservesHeldGroup() throws Exception {
        var cfg=small(4000);
        var hold=new Hold();
        try(var disk=new NativeSpool(cfg,hold);var producers=Executors.newFixedThreadPool(2)){
            try {
                disk.defer(frame(cfg,1,oi(1)));
                assertTrue(hold.entered.await(5,SECONDS));
                disk.defer(frame(cfg,2,oi(2)));
                disk.defer(frame(cfg,3,oi(3)));
                var a=producers.submit(()->assertThrows(IOException.class,()->disk.defer(frame(cfg,4,oi(4)))));
                var b=producers.submit(()->assertThrows(IOException.class,()->disk.defer(frame(cfg,5,oi(5)))));
                org.awaitility.Awaitility.await().atMost(3,SECONDS).until(()->disk.waiting()==2);
                disk.fence();
                a.get(2,SECONDS);
                b.get(2,SECONDS);
                assertFalse(disk.writerAvailable());
            } finally { hold.release.countDown(); }
        }
        try(var disk=new NativeSpool(cfg)){
            assertEquals(3,disk.pending());
            assertTrue(disk.coverageGap());
            assertEquals(2,java.nio.file.Files.readAllLines(dir.resolve("coverage.refusals")).size());
        }
    }

    @Test void missingDetailCannotEraseAnOpenWitness() throws Exception {
        var s=small(50);
        var detail=dir.resolve("coverage.refusals");
        try(var d=new NativeSpool(s)) {
            java.nio.file.Files.createDirectory(detail);
            d.lost(frame(s,90,oi(90)),"STORAGE_UNAVAILABLE");
            assertTrue(d.coverageDetailFailed());
            assertFalse(d.writerAvailable());
            assertTrue(d.coverageGap());
            java.nio.file.Files.delete(detail);
        }
        try(var next=new NativeSpool(s)){assertTrue(next.coverageGap());}
    }

    @Test void incompleteMessageCannotBeCountedAsAnExactRefusal() throws Exception {
        var cfg=small(50);
        try(var disk=new NativeSpool(cfg);
            var relay=new NativeRelay(cfg,disk,mock(RustSidecarLifecycleManager.class),
                    mock(LiveGatewayOwnership.class),new SimpleMeterRegistry());
            var bridge=new RustFrameForwardingBridge(Optional.empty(),mock(MarketDataIngestionService.class),
                    mock(RawFrameDiskSpooler.class),Optional.of(relay))) {
            var ws=mock(WebSocket.class);
            var listener=new DhanWebSocketFrameListener(new WebSocketConnection(new ConnectionIdentifier("fixture")),
                    mock(HeartbeatMonitor.class),()->{},bridge,i->fail(),new AtomicLong());
            listener.onOpen(ws);
            listener.onBinary(ws,ByteBuffer.wrap(oi(1),0,5),false);
            listener.onError(ws,new IOException("link"));
            listener.onClose(ws,1000,"late");
            assertTrue(disk.coverageGap());
            assertEquals(0,disk.pending());
        }
        var lines=java.nio.file.Files.readAllLines(dir.resolve("coverage.refusals"));
        assertEquals(1,lines.size());
        var item=JSON.readTree(lines.getFirst());
        assertTrue(item.path("receivedFrames").isNull());
        assertTrue(item.path("missingTicks").isNull());
        assertEquals("TRUNCATED_MESSAGE",item.path("reason").asText());
        try(var disk=new NativeSpool(cfg)){assertTrue(disk.coverageGap());}
    }

    @Test void inlineDemandCannotReenterTheDiskWriter() throws Exception {
        var cfg=small(4000);
        var owner=mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var manager=mock(RustSidecarLifecycleManager.class);
        when(manager.observeGroup(anyList())).thenThrow(new IOException("offline"));
        var metrics=new SimpleMeterRegistry();
        var hold=new Hold();
        try(var disk=new NativeSpool(cfg,hold);
            var relay=new NativeRelay(cfg,disk,manager,owner,metrics);
            var bridge=new RustFrameForwardingBridge(Optional.empty(),mock(MarketDataIngestionService.class),
                    mock(RawFrameDiskSpooler.class),Optional.of(relay))) {
            var ws=mock(WebSocket.class);
            var drops=new AtomicLong();
            var listener=new DhanWebSocketFrameListener(new WebSocketConnection(new ConnectionIdentifier("inline")),
                    mock(HeartbeatMonitor.class),()->{},bridge,i->fail(),drops);
            var deliver=new AtomicBoolean();
            var thread=new AtomicReference<String>();
            var returned=new CountDownLatch(1);
            doAnswer(call->{
                if(deliver.compareAndSet(true,false)){
                    thread.set(Thread.currentThread().getName());
                    listener.onBinary(ws,ByteBuffer.wrap(oi(4)),true);
                    returned.countDown();
                }
                return null;
            }).when(ws).request(1);
            listener.onOpen(ws);
            try {
                listener.onBinary(ws,ByteBuffer.wrap(oi(1)),true);
                assertTrue(hold.entered.await(5,SECONDS));
                listener.onBinary(ws,ByteBuffer.wrap(oi(2)),true);
                listener.onBinary(ws,ByteBuffer.wrap(oi(3)),true);
                assertEquals(2,disk.queued());
                deliver.set(true);
            } finally {hold.release.countDown();}
            assertTrue(returned.await(6,SECONDS));
            org.awaitility.Awaitility.await().atMost(5,SECONDS).until(()->
                    metrics.get("native.shadow.memory.unconfirmed").gauge().value()==0);
            System.out.printf("INLINE callback=%s drops=%d durable=%d%n",thread.get(),drops.get(),disk.pending());
            assertNotEquals("native-group-writer",thread.get());
            assertEquals(0,drops.get());
            assertEquals(4,disk.pending());
            assertFalse(disk.coverageGap());
        }
    }

    @Test void twoLanesKeepOrderAcrossRepeatedPressure() throws Exception {
        var cfg=small(4000);
        try(var d=new NativeSpool(cfg);var pool=Executors.newFixedThreadPool(2)) {
            var start=new CyclicBarrier(2);
            var threads=new ArrayList<Future<?>>();
            for(int k=0;k<2;k++){
                int lane=k;
                threads.add(pool.submit(()->{
                    start.await(5,SECONDS);
                    var done=new ArrayList<CompletionStage<Boolean>>();
                    for(int i=1;i<=24;i++){
                        int v=i+lane*24;
                        done.add(d.defer(frame(cfg,v,oi(v))));
                    }
                    for(var f:done)assertTrue(f.toCompletableFuture().get(4,SECONDS));
                    return true;
                }));
            }
            for(var t:threads)t.get(15,SECONDS);
            int[] counts={0,0};
            while(d.pending()>0)assertTrue(d.step(f->{
                int v=value(f),lane=(v-1)/24;
                assertEquals(++counts[lane]+24*lane,v);
                return receipt(f);
            }));
            assertArrayEquals(new int[]{24,24},counts);
            assertFalse(d.coverageGap());
        }
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"create","permission","write","partial","force","close","rename"})
    void storageFailureKeepsEarlierEvidenceAndNeverConfirms(String failure) throws Exception {
        var cfg=small(25).grouped(1,0,1);
        var original=frame(cfg,1,oi(1));
        var second=frame(cfg,2,oi(2));
        var injected=new AtomicBoolean();
        try(var d=new NativeSpool(cfg)) {
            assertTrue(d.admit(original));
            Class<java.nio.channels.FileChannel> type=java.nio.channels.FileChannel.class;
            try(var channels=mockStatic(type,c->{
                    if(!c.getMethod().getName().equals("open") ||
                            !c.getArgument(0).toString().endsWith(".writing"))return c.callRealMethod();
                    if(failure.equals("permission") || failure.equals("create")){
                        injected.set(true);
                        if(failure.equals("permission"))throw new java.nio.file.AccessDeniedException("test");
                        throw new IOException("create");
                    }
                    var file=(java.nio.channels.FileChannel)c.callRealMethod();
                    return mock(type,call->{
                        var m=call.getMethod().getName();
                        if(m.equals(failure) || m.equals("write") && failure.equals("partial")){
                            if(failure.equals("partial")) {
                                var data=(ByteBuffer)call.getArgument(0);
                                file.write(data.slice(0,data.remaining()/2));
                            }
                            if(failure.equals("close"))file.close();
                            injected.set(true);
                            throw new IOException(failure);
                        }
                        return org.mockito.AdditionalAnswers.delegatesTo(file).answer(call);
                    });
                });var files=mockStatic(java.nio.file.Files.class,c->{
                    if(c.getMethod().getName().equals("move") && failure.equals("rename")){
                        injected.set(true);
                        throw new IOException("rename");
                    }
                    return c.callRealMethod();
                })) {
                assertThrows(IOException.class,()->d.admit(second));
                assertTrue(injected.get());
            }
            assertFalse(d.writerAvailable());
            assertTrue(d.coverageGap());
        }
        try(var recovered=new NativeSpool(cfg)) {
            assertEquals(1,recovered.pending());
            assertTrue(recovered.step(f->{assertEquals(original,f);return receipt(f);}));
            assertTrue(recovered.coverageGap());
            assertEquals(0,recovered.pending());
            System.out.println("R2 IO "+failure+" recovered=1 confirmedFailed=0 gap=true");
        }
    }

    @Test void identicalCaptureRefusalHasOneDurableCoordinateAcrossOwners() throws Exception {
        var cfg=small(50);
        var same=frame(cfg,90,oi(90));
        for(int run=0;run<2;run++)try(var disk=new NativeSpool(cfg)) {
            disk.lost(same,"STORAGE_UNAVAILABLE");
            disk.lost(same,"STORAGE_UNAVAILABLE");
            assertTrue(disk.coverageGap());
        }
        var lines=java.nio.file.Files.readAllLines(dir.resolve("coverage.refusals"));
        System.out.printf("D2 REFUSAL attempts=4 identities=1 rows=%d%n",lines.size());
        assertEquals(1,lines.size());
        assertTrue(JSON.readTree(lines.getFirst()).path("missingTicks").isNull());
    }

    @Test void sameCaptureConflictingRefusalIsRetainedWithoutDoubleCounting() throws Exception {
        var cfg=small(50);
        var first=frame(cfg,90,oi(90));
        try(var disk=new NativeSpool(cfg)) {
            disk.lost(first,"STORAGE_UNAVAILABLE");
            var conflict=new Frame(first.capture(),Base64.getEncoder().encodeToString(oi(91)));
            disk.lost(conflict,"ADMISSION_REJECTED");
            disk.lost(conflict,"ADMISSION_REJECTED");
            assertFalse(disk.coverageDetailFailed());
        }
        var rows=java.nio.file.Files.readAllLines(dir.resolve("coverage.refusals"));
        assertEquals(2,rows.size());
        var other=JSON.readTree(rows.getLast());
        assertEquals(0,other.path("receivedFrames").intValue());
        assertTrue(other.path("identityConflict").asBoolean());
        assertEquals(NativeWire.digest(oi(91)),other.path("payloadSha256").asText());
    }

    /** Stop only a disposable child, at a source-matched bytecode location in the unmodified spool. */
    public static class CustodyChild {
        public static void main(String[] args) throws Exception {
            var cfg=settings(Path.of(args[0]));
            var disk=new NativeSpool(cfg);
            var ack=disk.defer(frame(cfg,1,oi(1))).toCompletableFuture().get(15,SECONDS);
            if (!ack) throw new IllegalStateException();
            disk.step(AdmissionContinuityTest::receipt);
            throw new AssertionError("Missing interruption");
        }
    }

    private static void terminateAt(Path data, String sourcePoint) throws Exception {
        var lines=java.nio.file.Files.readAllLines(Path.of(
                "src/main/java/com/marketdata/rustsidecar/nativefeed/NativeSpool.java"));
        var match=java.util.stream.IntStream.range(0,lines.size()).filter(i->lines.get(i).contains(sourcePoint)).boxed().toList();
        assertEquals(1,match.size(),sourcePoint);
        int line=match.getFirst()+1;
        var connector=com.sun.jdi.Bootstrap.virtualMachineManager().listeningConnectors().stream()
                .filter(c->c.name().equals("com.sun.jdi.SocketListen")).findFirst().orElseThrow();
        var args=connector.defaultArguments();
        args.get("localAddress").setValue("127.0.0.1");
        args.get("timeout").setValue("15000");
        String address=connector.startListening(args);
        Process child=null;
        try {
            var cp=data.resolveSibling("worker.args");
            java.nio.file.Files.writeString(cp,"-classpath \""+System.getProperty("java.class.path").replace((char)92,'/')+"\"");
            child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                    "-agentlib:jdwp=transport=dt_socket,server=n,suspend=y,address="+address,
                    "@"+cp,CustodyChild.class.getName(),data.toString())
                    .redirectErrorStream(true).redirectOutput(data.resolveSibling("worker.log").toFile()).start();
            var vm=connector.accept(args);
            var events=vm.eventRequestManager();
            var load=events.createClassPrepareRequest();
            load.addClassFilter(NativeSpool.class.getName());
            load.enable();
            for (;;) {
                var set=vm.eventQueue().remove(15000);
                assertNotNull(set,sourcePoint);
                for (var e:set) {
                    if (e instanceof com.sun.jdi.event.ClassPrepareEvent loaded) {
                        events.createBreakpointRequest(loaded.referenceType().locationsOfLine(line).getFirst()).enable();
                    } else if (e instanceof com.sun.jdi.event.BreakpointEvent stop) {
                        assertEquals(line,stop.location().lineNumber());
                        child.destroyForcibly();
                        assertTrue(child.waitFor(15,SECONDS));
                        // A signalled process handle need not mean its file lock has been
                        // released yet. Require release of this child's existing lease
                        // before the single recovery attempt. Never replace the lock file.
                        assertTimeoutPreemptively(java.time.Duration.ofSeconds(15), () -> {
                            try (var file = java.nio.channels.FileChannel.open(data.resolve("native.lock"),
                                    java.nio.file.StandardOpenOption.WRITE);
                                 var released = file.lock()) {
                                assertTrue(released.isValid(), sourcePoint);
                            }
                        });
                        return;
                    } else if (e instanceof com.sun.jdi.event.VMDeathEvent) fail(sourcePoint);
                }
                set.resume();
            }
        } finally {
            if (child!=null && child.isAlive()) child.destroyForcibly().waitFor(15,SECONDS);
            connector.stopListening(args);
        }
    }

    @Test void realProcessTerminationAtSealingAndRetirement() throws Exception {
        var sites=List.of("return writer.submit(frame)","authorizeGroup.run()", "PathTiming.start(SERIALIZE, position)",
                "stream.force(true)", "forceNanos.add(", "long moving=", "bytes+=length", "Files.delete(path)");
        for (int n=0;n<sites.size();n++) {
            String point="ABCDEFGM".substring(n,n+1);
            var location=dir.resolve(point);
            terminateAt(location,sites.get(n));
            long recoverable=n<6?0:1;
            var cfg=settings(location);
            try(var restarted=new NativeSpool(cfg)) {
                assertTrue(restarted.coverageGap(),point);
                assertEquals(recoverable,restarted.pending(),point);
                assertEquals(n>=3 && n<6?1:0,restarted.quarantineCount(),point);
                if (recoverable>0) assertTrue(restarted.step(frame->{
                    assertEquals(frame(cfg,1,oi(1)),frame);
                    return receipt(frame);
                }));
                System.out.printf("D2 KILL %s replay=%d quarantine=%d pending=%d gap=%s%n",
                        point,recoverable,restarted.quarantineCount(),restarted.pending(),restarted.coverageGap());
            }
            try(var next=new NativeSpool(cfg)) {
                assertTrue(next.coverageGap());
                assertEquals(0,next.pending());
            }
        }
    }

    @Test void boundedAdmissionsAndConcurrentReplay() throws Exception {
        for (int rate:List.of(300,700,1000,0)) {
            int count=rate==0?300:rate;
            var cfg=settings(dir.resolve("load-"+rate));
            var expected=new ArrayList<Frame>();
            for (int i=1;i<=count;i++) expected.add(Frame.of(cfg,"dhan","lane-"+(i%2),oi(i%17),
                    new com.marketdata.observation.Delivery.Capture(new UUID(3,rate),i),RECEIPT.plusNanos(i),i));
            // An interrupted sender leaves one sealed group. It must precede the live tail.
            try(var spool=new NativeSpool(cfg)) {
                var acks=new ArrayList<CompletableFuture<Boolean>>();
                for (var f:expected.subList(0,GROUP)) acks.add(spool.defer(f).toCompletableFuture());
                for (var ack:acks) assertTrue(ack.get(10,SECONDS));
                assertThrows(IOException.class,()->spool.stepGroup(group->{throw new IOException("lost reply");}));
                assertEquals(GROUP,spool.pending());
            }
            try(var disk=new NativeSpool(cfg);var pool=Executors.newSingleThreadExecutor()) {
                var index=new AtomicInteger();
                var stop=new AtomicBoolean();
                var done=new AtomicInteger();
                var replay=pool.submit(()->{
                    long timeout=System.nanoTime()+SECONDS.toNanos(30);
                    while (!stop.get() || disk.pending()>0) {
                        if (System.nanoTime()>timeout) throw new AssertionError("replay did not drain");
                        int retired=disk.stepGroup(group->group.stream().map(f->{
                            int i=index.getAndIncrement();
                            assertEquals(expected.get(i),f);
                            assertEquals((i+1)%17,value(f));
                            return receipt(f);
                        }).toList());
                        done.addAndGet(retired);
                        if (retired==0) java.util.concurrent.locks.LockSupport.parkNanos(500000);
                    }
                    return index.get();
                });
                int during;
                var admitted=new ArrayList<CompletableFuture<Boolean>>();
                try {
                    long start=System.nanoTime();
                    for (int i=GROUP;i<count;i++) {
                        if (rate>0) {
                            long target=start+(i-GROUP)*1000000000L/rate;
                            while (target>System.nanoTime()) java.util.concurrent.locks.LockSupport.parkNanos(target-System.nanoTime());
                        }
                        admitted.add(disk.defer(expected.get(i)).toCompletableFuture());
                    }
                    during=done.get();
                    for (var ack:admitted) assertTrue(ack.get(10,SECONDS));
                } finally {stop.set(true);}
                assertEquals(count,replay.get(30,SECONDS));
                assertEquals(count,disk.verifiedReceipts());
                assertEquals(count,done.get());
                assertEquals(0,disk.pending());
                assertFalse(disk.coverageGap());
                System.out.printf("D2 LOAD rate=%d total=%d old=%d live=%d byLastOffer=%d tail=%d pending=0 gap=false%n",
                        rate,count,GROUP,count-GROUP,during,count-during);
            }
        }
    }
}
