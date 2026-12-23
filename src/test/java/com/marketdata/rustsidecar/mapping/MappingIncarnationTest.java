package com.marketdata.rustsidecar.mapping;

import com.marketdata.instrument.canonical.*;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.lifecycle.*;
import com.marketdata.rustsidecar.protocol.*;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class MappingIncarnationTest {
    static MappingSnapshotEntry entry(int version) {
        return new MappingSnapshotEntry(ProviderName.KITE,"50001",
                com.marketdata.instrument.service.MasterOverlapTest.expected(version).toString(),MappingEntryStatus.ACTIVE);
    }

    @Test void missingPartialWrongAndReplacedAcknowledgementsCannotAuthorize() throws Exception {
        var source=mock(CanonicalInstrumentMappingService.class);
        var manager=mock(RustSidecarLifecycleManager.class);
        var epoch=new AtomicLong(1);
        var gate=new CountDownLatch(1);
        var release=new CountDownLatch(1);
        when(manager.currentState()).thenReturn(RustSidecarLifecycleManager.State.HEALTHY);
        when(manager.incarnation()).thenAnswer(i->epoch.get());
        when(source.buildFullSnapshot()).thenReturn(new MappingSnapshot(2,List.of(entry(2))));
        var sync=new RustMappingSyncService(Optional.of(manager),source);
        var seq=new AtomicInteger();
        when(manager.pushMappingSnapshot(anyLong(),anyList())).thenAnswer(i->switch(seq.incrementAndGet()){
            case 1 -> null;
            case 2 -> new SidecarMessage.MappingSnapshotAck("2",1,1,true);
            case 3 -> new SidecarMessage.MappingSnapshotAck("3",2,0,true);
            case 4 -> new SidecarMessage.MappingSnapshotAck("4",2,1,false);
            case 5 -> {
                gate.countDown();
                assertTrue(release.await(10,TimeUnit.SECONDS));
                yield new SidecarMessage.MappingSnapshotAck("5",2,1,true);
            }
            default -> new SidecarMessage.MappingSnapshotAck("6",2,1,true);
        });
        for(int i=0;i<4;i++) sync.reconcile();
        verify(manager,never()).confirmMapping(anyLong(),anyLong(),anyLong());
        var receipts=new ConcurrentLinkedQueue<Long>();
        when(manager.confirmMapping(anyLong(),anyLong(),anyLong())).thenAnswer(i->{
            long sourceEpoch=i.getArgument(0);
            return sourceEpoch==epoch.get() && receipts.add(sourceEpoch);
        });
        try(var threads=Executors.newVirtualThreadPerTaskExecutor()){
            var delayed=threads.submit(sync::reconcile);
            assertTrue(gate.await(10,TimeUnit.SECONDS));
            epoch.incrementAndGet();
            var newer=threads.submit(()->sync.onSidecarHealthy(new RustSidecarHealthyEvent(manager)));
            release.countDown();
            delayed.get(10,TimeUnit.SECONDS);
            newer.get(10,TimeUnit.SECONDS);
        }
        assertEquals(List.of(2L),List.copyOf(receipts));
        when(source.buildDeltaSince(2)).thenReturn(Optional.of(new MappingDelta(2,3,List.of(entry(1)))));
        when(manager.pushMappingDelta(anyLong(),anyLong(),anyList()))
                .thenReturn(new SidecarMessage.MappingDeltaAck("7",2,1,true));
        sync.onMappingChanged(new MappingChangedEvent(3,null));
        assertEquals(1,receipts.size());
        verify(manager,atLeast(7)).invalidateMapping();
    }

    @Test void realSnapshotDeltaAndSupervisorReplacement() throws Exception {
        var exe=Path.of("rust/target/debug/rust-sidecar").toAbsolutePath();
        assertEquals(0,new ProcessBuilder("cargo","build","--locked","--offline","-p","sidecar")
                .directory(Path.of("rust").toFile()).inheritIO().start().waitFor());
        var broker=new EmbeddedKafkaKraftBroker(1,1,"mapping-only");
        broker.afterPropertiesSet();
        try {
            int port;
            try(var socket=new ServerSocket(0)){port=socket.getLocalPort();}
            var properties=new RustSidecarProperties(true,exe.toString(),"127.0.0.1",port,broker.getBrokersAsString(),
                    "unused",Duration.ofSeconds(10),Duration.ofSeconds(30),3,null,null);
            var source=mock(CanonicalInstrumentMappingService.class);
            var version=new AtomicInteger(1);
            var available=new AtomicBoolean(false);
            when(source.buildFullSnapshot()).thenAnswer(i->{
                if(!available.get()) throw new IllegalStateException("Synthetic outage");
                return new MappingSnapshot(version.get(),List.of(entry(version.get())));
            });
            when(source.buildDeltaSince(1)).thenReturn(Optional.of(new MappingDelta(1,2,List.of(entry(2)))));
            var sync=new AtomicReference<RustMappingSyncService>();
            var healthy=new AtomicInteger();
            var manager=new RustSidecarLifecycleManager(properties,event->{
                if (event instanceof RustSidecarHealthyEvent ready) {
                    sync.get().onSidecarHealthy(ready);
                    healthy.incrementAndGet();
                }
            });
            sync.set(new RustMappingSyncService(Optional.of(manager),source));
            var await=org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(50));
            manager.start();
            try {
                await.until(()->healthy.get()==1);
                assertFalse(manager.isReadyForProductionFrames());
                available.set(true);
                sync.get().reconcile();
                assertTrue(manager.isReadyForProductionFrames());
                version.set(2);
                sync.get().onMappingChanged(new MappingChangedEvent(2,null));
                assertTrue(manager.isReadyForProductionFrames());
                verify(source).buildDeltaSince(1);
                var empty=List.<ControlMessage.MappingEntry>of();
                assertInstanceOf(SidecarMessage.MappingDeltaRejected.class,manager.pushMappingDelta(1,2,empty));
                long process=manager.incarnation();
                available.set(false);
                assertTrue(manager.currentProcessForTesting().destroyForcibly().waitFor(10,TimeUnit.SECONDS));
                version.set(3);
                sync.get().onMappingChanged(new MappingChangedEvent(3,null));
                await.until(()->healthy.get()>=2);
                assertFalse(manager.isReadyForProductionFrames());
                assertFalse(manager.confirmMapping(process,0,2));
                available.set(true);
                sync.get().reconcile();
                assertTrue(manager.isReadyForProductionFrames());
                assertTrue(manager.incarnation()>process);
                assertInstanceOf(SidecarMessage.MappingDeltaRejected.class,manager.pushMappingDelta(2,3,empty));
                System.out.printf("R22 NATIVE 1,%s,2,%s,3,%s%n",entry(1).canonicalInstrumentId(),
                        entry(2).canonicalInstrumentId(),entry(3).canonicalInstrumentId());
            } finally {manager.stop();}
        } finally {broker.destroy();}
    }

    @Test void committedRosterAndRollbackReachActualSidecar() throws Exception {
        var exe=Path.of("rust/target/debug/rust-sidecar").toAbsolutePath();
        assertEquals(0,new ProcessBuilder("cargo","build","--locked","--offline","-p","sidecar")
                .directory(Path.of("rust").toFile()).inheritIO().start().waitFor());
        var broker=new EmbeddedKafkaKraftBroker(1,1,"activation-only");
        broker.afterPropertiesSet();
        try (var pg=io.zonky.test.db.postgres.embedded.EmbeddedPostgres.builder().start()) {
            com.marketdata.instrument.service.MasterOverlapTest.migrate(
                    new org.springframework.jdbc.core.JdbcTemplate(pg.getPostgresDatabase()));
            try (var run=new com.marketdata.instrument.service.MasterOverlapTest.Run(pg.getPostgresDatabase())) {
                run.activate(1);
                run.run(1);
                int port;
                try(var socket=new ServerSocket(0)){port=socket.getLocalPort();}
                var properties=new RustSidecarProperties(true,exe.toString(),"127.0.0.1",port,broker.getBrokersAsString(),
                        "unused",Duration.ofSeconds(10),Duration.ofSeconds(30),3,null,null);
                var manager=new RustSidecarLifecycleManager(properties,e->{});
                var sync=new RustMappingSyncService(Optional.of(manager),run.delegate);
                org.springframework.test.util.ReflectionTestUtils.setField(manager,"authority",run.authority);
                org.springframework.test.util.ReflectionTestUtils.setField(sync,"authority",run.authority);
                manager.start();
                try {
                    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30))
                            .until(()->manager.currentState()==RustSidecarLifecycleManager.State.HEALTHY);
                    for(int i:new int[]{1,2,1}) {
                        if (manager.isReadyForProductionFrames()) {
                            run.activate(i);
                            assertFalse(manager.isReadyForProductionFrames());
                            sync.reconcile();
                            assertFalse(manager.isReadyForProductionFrames());
                            run.run(i);
                        }
                        assertFalse(manager.isReadyForProductionFrames());
                        sync.reconcile();
                        assertTrue(manager.isReadyForProductionFrames());
                        var roster=run.delegate.buildFullSnapshot();
                        assertEquals(3,roster.entries().size());
                        assertEquals(entry(i),roster.entries().stream().filter(e->e.providerInstrumentId().equals("50001"))
                                .findFirst().orElseThrow());
                        var rejected=assertInstanceOf(SidecarMessage.MappingDeltaRejected.class,
                                manager.pushMappingDelta(0,1,List.of()));
                        assertEquals(roster.version(),rejected.currentVersion());
                        System.out.printf("R22 MIRROR %d,%d,%d,%s%n",i,run.authority.current().orElseThrow().id(),
                                roster.version(),entry(i).canonicalInstrumentId());
                    }
                } finally {manager.stop();}
            }
        } finally {broker.destroy();}
    }
}
