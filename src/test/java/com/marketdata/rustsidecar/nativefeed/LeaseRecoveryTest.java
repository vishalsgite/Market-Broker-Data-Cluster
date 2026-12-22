package com.marketdata.rustsidecar.nativefeed;

import java.io.IOException;
import java.net.URLClassLoader;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import static com.marketdata.rustsidecar.nativefeed.OwnershipReviewTest.*;
import static org.junit.jupiter.api.Assertions.*;

class LeaseRecoveryTest {
    @TempDir Path dir;

    @Test void startupRollbackAndIndependentSpringContexts() throws Exception {
        var bad=Files.createDirectory(dir.resolve("capture-invalid"));
        assertThrows(IOException.class,()->new NativeSpool(cfg(dir)));
        Files.delete(bad);
        try (var first=new AnnotationConfigApplicationContext();
             var second=new AnnotationConfigApplicationContext()) {
            first.registerBean(NativeSpool.class,()->open(dir));
            first.refresh();
            second.registerBean(NativeSpool.class,()->open(dir));
            assertThrows(org.springframework.beans.BeansException.class,second::refresh);
            assertTrue(first.getBean(NativeSpool.class).holdsLease());
            assertEquals("EXCLUDED",challenge(dir,"check",null));
        }
        try(var successor=new NativeSpool(cfg(dir))){ assertTrue(successor.holdsLease()); }
    }

    private NativeSpool open(Path p){
        try { return new NativeSpool(cfg(p)); }
        catch(IOException e){throw new IllegalStateException(e);}
    }

    @Test void independentClassLoaderCannotOpenSecondChannel() throws Exception {
        var type=NativeDirectoryLease.class;
        var url=type.getProtectionDomain().getCodeSource().getLocation();
        try(var a=new NativeSpool(cfg(dir));
            var other=new URLClassLoader(new java.net.URL[]{url},type.getClassLoader()){
                @Override protected Class<?> loadClass(String n,boolean resolve)throws ClassNotFoundException{
                    return n.startsWith(type.getPackageName()+".") ? findClass(n) : super.loadClass(n,resolve);
                }
            }){
            // Load the entire native package privately for package-visible NativeWire.
            var c=other.loadClass(type.getName()).getDeclaredConstructor(Path.class);
            c.setAccessible(true);
            assertInstanceOf(OverlappingFileLockException.class,assertThrows(
                    java.lang.reflect.InvocationTargetException.class,()->c.newInstance(dir.toRealPath())).getCause());
            assertEquals("EXCLUDED",challenge(dir,"check",a));
        }
    }

    @Test void simultaneousAliasesAndLateClose() throws Exception {
        Files.createDirectory(dir.resolve("sub"));
        var random=new Random(4101);
        try(var pool=Executors.newFixedThreadPool(8)){
            for(int generation=0;generation<12;generation++){
                var start=new CyclicBarrier(8);
                var futures=new ArrayList<Future<NativeSpool>>();
                for(int i=0;i<8;i++){
                    var path=random.nextBoolean()?dir:dir.resolve("sub/..");
                    futures.add(pool.submit(()->{
                        start.await(10,TimeUnit.SECONDS);
                        try{return new NativeSpool(cfg(path));}
                        catch(OverlappingFileLockException excluded){return null;}
                    }));
                }
                var owners=new ArrayList<NativeSpool>();
                for(var f:futures) { var owner=f.get(20,TimeUnit.SECONDS); if(owner!=null) owners.add(owner); }
                assertEquals(1,owners.size());
                var a=owners.getFirst();
                a.close();
                try(var b=new NativeSpool(cfg(dir))){
                    a.close();
                    assertTrue(b.writerAvailable());
                    assertThrows(OverlappingFileLockException.class,()->new NativeSpool(cfg(dir)));
                    assertFalse(b.coverageGap());
                }
            }
        }
    }

    @Test void actualCrashAndSuccessiveUnresolvedGenerations()throws Exception {
        assertEquals("CRASH gap=false completed=false,false pending=0",challenge(dir,"memory",null));
        var marker=dir.resolve("coverage.open");
        var before=Files.readString(marker);
        assertEquals("CRASH gap=true completed=false,false pending=0",challenge(dir,"memory",null));
        try(var d=new NativeSpool(cfg(dir))){
            assertTrue(d.coverageGap());
            assertTrue(d.admit(input(cfg(dir),4)));
            assertTrue(d.step(OwnershipReviewTest::ack));
        }
        assertEquals(before,Files.readString(marker));
        Files.delete(marker);
        for(int i=0;i<3;i++)try(var d=new NativeSpool(cfg(dir))){assertTrue(d.coverageGap());}
    }

    @Test void legacyAndDamagedWitnessesAreNeverAdopted()throws Exception {
        for(String file:List.of("native.lock","coverage.open","coverage.closing")){
            var folder=Files.createDirectory(dir.resolve(file));
            var damaged=Files.writeString(folder.resolve(file),"unresolved");
            for(int i=0;i<2;i++)try(var d=new NativeSpool(cfg(folder))){assertTrue(d.coverageGap());}
            assertEquals("unresolved",Files.readString(damaged));
        }
    }

    @Test void writerTimeoutAndRelease()throws Exception {
        var s=cfg(dir);
        var d=new NativeSpool(s);
        CompletableFuture<Boolean> admission;
        synchronized(d){
            admission=d.defer(input(s,1)).toCompletableFuture();
            assertThrows(IOException.class,d::close);
            assertFalse(admission.isDone());
            assertThrows(OverlappingFileLockException.class,()->new NativeSpool(s));
            assertEquals("EXCLUDED",challenge(dir,"check",d));
        }
        assertTrue(admission.get(10,TimeUnit.SECONDS));
        d.close();
        try(var next=new NativeSpool(s)){assertEquals(1,next.pending());}
    }

    @Test void activeWorkIsNotAStallOrProofOfFreshness()throws Exception {
        var owner=org.mockito.Mockito.mock(com.marketdata.connectivity.ownership.LiveGatewayOwnership.class);
        org.mockito.Mockito.when(owner.acceptsLiveWork()).thenReturn(true);
        var manager=org.mockito.Mockito.mock(com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager.class);
        org.mockito.Mockito.when(manager.isReadyForProductionFrames()).thenReturn(true);
        var gate=new CountDownLatch(1);
        var entered=new CountDownLatch(1);
        org.mockito.Mockito.when(manager.observeGroup(org.mockito.Mockito.anyList())).thenAnswer(args->{
            entered.countDown();
            gate.await(10,TimeUnit.SECONDS);
            List<NativeWire.Frame> frames=args.getArgument(0);
            return List.of(ack(frames.getFirst()));
        });
        var s=cfg(dir);
        var metrics=new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        try(var d=new NativeSpool(s);var relay=new NativeRelay(s,d,manager,owner,metrics)){
            try {
                assertTrue(d.admit(input(s,1)));
                assertTrue(entered.await(5,TimeUnit.SECONDS));
                var health=relay.health();
                assertEquals("UP",health.getStatus().getCode());
                assertEquals(false,health.getDetails().get("reconciled"));
                assertEquals("UNKNOWN",health.getDetails().get("marketFreshness"));
                assertEquals("UNKNOWN",health.getDetails().get("broker"));
                org.awaitility.Awaitility.await().atMost(6,TimeUnit.SECONDS)
                        .until(()->Boolean.TRUE.equals(relay.health().getDetails().get("replayStalled")));
                assertEquals("DOWN",relay.health().getStatus().getCode());
            } finally { gate.countDown(); }
            org.awaitility.Awaitility.await().atMost(5,TimeUnit.SECONDS).until(()->d.pending()==0);
            assertEquals(1,metrics.get("native.shadow.retired.frames").gauge().value());
        }
    }

    @Test void consumerSignalsRemainIndependent() {
        var jdbc=new org.springframework.jdbc.core.JdbcTemplate(
                org.mockito.Mockito.mock(javax.sql.DataSource.class));
        var inbox=new NativeInbox(jdbc,null,cfg(dir),java.time.Clock.systemUTC());
        var props=new org.springframework.kafka.listener.ContainerProperties("isolated");
        var factory=new org.springframework.kafka.core.DefaultKafkaConsumerFactory<String,String>(Map.of());
        var listener=new org.springframework.kafka.listener.KafkaMessageListenerContainer<>(factory,props);
        var indicator=new NativeConfiguration().nativeConsumerHealth(listener,inbox);
        assertEquals(false,indicator.health().getDetails().get("assigned"));
        assertEquals("UNKNOWN",indicator.health().getDetails().get("fetchLagMax"));
        assertEquals("UNKNOWN",indicator.health().getDetails().get("sql"));
        inbox.committed();
        assertTrue(inbox.lastCommitMillis()>0);
        inbox.failed();
        assertEquals("FAILED",indicator.health().getDetails().get("sql"));
        assertEquals("DOWN",indicator.health().getStatus().getCode());
    }

    @Test void interruptedReadAndDiagnosticRenameLeaveOriginalCharge()throws Exception {
        var s=cfg(dir);
        try(var d=new NativeSpool(s)){
            var malformed=NativeWire.Frame.of(s,"dhan","fixture",new byte[]{5},
                    new com.marketdata.observation.Delivery.Capture(new UUID(3,4),1),java.time.Instant.now(),0);
            assertTrue(d.admit(malformed));
            Path key;
            try(var files=Files.list(dir)){key=files.filter(x->x.toString().endsWith(".ready")).findFirst().orElseThrow();}
            long bytes=d.bytes();
            var held=dir.resolve("held");
            Files.move(key,held);
            assertThrows(IOException.class,()->d.step(f->fail("missing file reached sender")));
            Files.move(held,key);
            assertThrows(IOException.class,()->d.step(f->{
                Files.move(key,held);
                throw new NativeSpool.MalformedFrame();
            }));
            Files.move(held,key);
            assertEquals(1,d.pending());
            assertEquals(0,d.quarantineCount());
            assertEquals(bytes,d.bytes());
            assertThrows(NativeSpool.MalformedFrame.class,()->d.step(f->{throw new NativeSpool.MalformedFrame();}));
            assertEquals(0,d.pending());
            assertEquals(1,d.quarantineCount());
            assertEquals(bytes,d.bytes());
            assertEquals(0,d.acknowledgements());
        }
    }

    @Test void partialFailureRestartsFromSurvivor()throws Exception {
        var s=cfg(dir);
        try(var d=new NativeSpool(s)){
            for(int j=1;j<=2;j++)assertTrue(d.admit(input(s,j)));
            Path key;
            try(var files=Files.list(dir)){key=files.filter(x->x.toString().endsWith(".ready")).sorted().toList().getLast();}
            var held=dir.resolve("held");
            assertThrows(IOException.class,()->d.stepGroup(frames->{
                Files.move(key,held);
                return frames.stream().map(OwnershipReviewTest::ack).toList();
            }));
            Files.move(held,key);
            assertEquals(1,d.acknowledgements());
            assertEquals(1,d.unresolvedRetirement());
            assertEquals(1,d.pending());
        }
        try(var d=new NativeSpool(s)){
            assertEquals(1,d.pending());
            assertEquals(0,d.acknowledgements());
            assertTrue(d.step(f->{assertEquals(2,f.capture().frame());return ack(f);}));
            assertEquals(0,d.pending());
        }
    }

    @Test void cursorFailureAndRecovery() throws Exception {
        var s=cfg(dir);
        try(var d=new NativeSpool(s)){
            d.seal(List.of(input(s,1),input(s,5)));
            for(int i=2;i<=4;i++)assertTrue(d.admit(input(s,i)));
            Path key;
            try(var files=Files.list(dir)){ key=files.filter(x->x.toString().endsWith("group.ready")).findFirst().orElseThrow(); }
            var held=dir.resolve("held");
            assertThrows(IOException.class,()->d.stepGroup(frames->{
                Files.move(key,held);
                return frames.stream().map(OwnershipReviewTest::ack).toList();
            }));
            Files.move(held,key);
            assertEquals(5,d.pending());
            assertEquals(4,d.unresolvedRetirement());
            assertEquals(4,d.verifiedReceipts());
            assertEquals(0,d.retiredFiles());
            assertTrue(d.retirementFault());
            assertEquals(4,d.stepGroup(frames->frames.stream().map(OwnershipReviewTest::ack).toList()));
            assertEquals(0,d.unresolvedRetirement());
            assertEquals(8,d.verifiedReceipts());
            assertEquals(4,d.acknowledgements());
            assertEquals(3,d.retiredFiles());
            assertEquals(4,d.retiredFrames());
        }
        try(var d=new NativeSpool(s)){
            assertEquals(1,d.pending());
            assertTrue(d.step(f->{assertEquals(5,f.capture().frame());return ack(f);}));
            assertEquals(0,d.bytes());
        }
    }
}
