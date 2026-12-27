package com.marketdata.rustsidecar.mapping;

import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.net.ServerSocket;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.awaitility.Awaitility.await;

public class ShadowRestart {
    static final Path executable=Path.of("../rust-sidecar.exe").toAbsolutePath().normalize();
    static RustSidecarLifecycleManager manager(int port) {
        return new RustSidecarLifecycleManager(new RustSidecarProperties(true,executable.toString(),
                "127.0.0.1",port,"127.0.0.1:1","unused",Duration.ofSeconds(12),Duration.ofSeconds(30),
                0,Duration.ofMillis(500),Duration.ofSeconds(2)),event->{});
    }
    static void sync(RustSidecarLifecycleManager m, int version) throws Exception {
        await().atMost(Duration.ofSeconds(35)).until(()->m.currentState()==RustSidecarLifecycleManager.State.HEALTHY);
        assertFalse(m.isReadyForProductionFrames());
        assertThrows(java.io.IOException.class,()->m.observe(null));
        var approved=new ControlMessage.MappingEntry("kite",50001,new UUID(10,version).toString());
        var ack=m.pushMappingSnapshot(version,List.of(approved));
        assertEquals(version,ack.snapshotVersion());
        assertEquals(1,ack.acceptedEntries());
        assertTrue(m.confirmMapping(m.incarnation(),0,version));
        assertTrue(m.isReadyForProductionFrames());
    }
    public static void main(String[] args) throws Exception {
        if (args.length==2) {
            var m=manager(Integer.parseInt(args[0]));
            try {
                m.start();
                sync(m,1);
                Files.writeString(Path.of(args[1]),Long.toString(m.currentProcessForTesting().pid()));
                Runtime.getRuntime().halt(42);
            } finally {m.stop();}
        }
        int port;
        try(var s=new ServerSocket(0)){port=s.getLocalPort();}
        var witness=Files.createTempFile(Path.of("target"),"sidecar-owner",".pid");
        var old=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java.exe").toString(),
                "-XX:+UseSerialGC","-Xmx92m","@../cp.args",ShadowRestart.class.getName(),Integer.toString(port),
                witness.toString()).inheritIO().start();
        assertTrue(old.waitFor(55,TimeUnit.SECONDS));
        assertEquals(42,old.exitValue());
        var retired=ProcessHandle.of(Long.parseLong(Files.readString(witness))).orElseThrow();
        assertTrue(Files.isSameFile(Path.of(retired.info().command().orElseThrow()),executable));
        var next=manager(port);
        try {
            assertTrue(retired.isAlive());
            next.start();
            await().atMost(Duration.ofSeconds(20)).until(()->next.currentState()==RustSidecarLifecycleManager.State.DEGRADED);
            assertFalse(next.isReadyForProductionFrames());
            assertThrows(java.io.IOException.class,()->next.observe(null));
            assertTrue(retired.isAlive());
            assertTrue(retired.destroyForcibly());
            retired.onExit().get(10,TimeUnit.SECONDS);
            sync(next,2);
            assertNotEquals(retired.pid(),next.currentProcessForTesting().pid());
            System.out.println("LAKE-04 PASS JVM halt left G1 alive. G2 degraded and refused forward until verified orphan removal and fresh G2 roster ack.");
        } finally {
            next.stop();
            if(retired.isAlive()) retired.destroyForcibly();
        }
    }
}
