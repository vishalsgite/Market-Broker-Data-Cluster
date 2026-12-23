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

class DemandProbe {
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
    private NativeSettings small(int waitMs) {
        var s=settings(dir);
        return new NativeSettings(dir,s.topic(),s.group(),s.master(),s.mapping(),s.bindings(),
                1024,4096,64,4096*64,0,8,1000,1,50,2000,3000,new NativeSettings.Flush(2,1000,2,true,waitMs));
    }

    public static void main(String[] args) throws Exception {
        var probe=new DemandProbe();
        probe.dir=java.nio.file.Files.createTempDirectory("r2-inline-");
        probe.inlineDemandCannotReenterTheDiskWriter();
    }
}
