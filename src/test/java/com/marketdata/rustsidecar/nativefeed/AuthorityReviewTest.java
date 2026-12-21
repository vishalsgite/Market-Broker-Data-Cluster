package com.marketdata.rustsidecar.nativefeed;


import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.connectivity.websocket.DhanWebSocketFrameListener;
import com.marketdata.observation.Delivery;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.time.Instant;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AuthorityReviewTest {
    @TempDir Path dir;
    final UUID canonical = new UUID(0,4);
    final Instant time = Instant.ofEpochSecond(1750000000,123456789);
    final WebSocketConnection conn = new WebSocketConnection(ConnectionIdentifier.of("synthetic"));
    final HeartbeatMonitor hb = mock(HeartbeatMonitor.class);
    final RustFrameForwardingBridge bridge = mock(RustFrameForwardingBridge.class);
    final List<Integer> reasons = new ArrayList<>();
    final AtomicLong closed = new AtomicLong();
    final WebSocket a=mock(WebSocket.class), b=mock(WebSocket.class);
    final byte[] disconnect={50,10,0,2,0,0,0,0,39,3};

    DhanWebSocketFrameListener listener() {
        return new DhanWebSocketFrameListener(conn,hb,closed::incrementAndGet,bridge,reasons::add,new AtomicLong());
    }

    @Test void staleOwnerCannotDispatch() {
        var first=listener();
        first.onOpen(a);
        listener().onOpen(b);
        assertSame(b,conn.getSocket());
        first.onBinary(a,ByteBuffer.wrap(NativeContractTest.oi(1001)),true);
        first.onBinary(a,ByteBuffer.wrap(disconnect),true);
        first.onClose(a,1000,"closing");
        long forwarded=mockingDetails(bridge).getInvocations().stream()
                .filter(x->x.getMethod().getName().equals("tryForward")).count();
        System.out.printf("CHECK owner forwarded=%d activity=%d reasons=%s closed=%d%n",
                forwarded,mockingDetails(hb).getInvocations().size(),reasons,closed.get());
        assertEquals(0,forwarded);
        verifyNoInteractions(hb);
        assertTrue(reasons.isEmpty());
        assertEquals(0,closed.get());
    }

    @Test void noMalformedCredentialRevocation() {
        var l=listener();
        l.onOpen(a);
        var wrong=disconnect.clone();
        wrong[1]=0;
        l.onBinary(a,ByteBuffer.wrap(new byte[]{50}),true);
        l.onBinary(a,ByteBuffer.wrap(wrong),true);
        System.out.println("CHECK malformed="+reasons);
        assertTrue(reasons.isEmpty());
        for(int i=1;i<10;i++) l.onBinary(a,ByteBuffer.wrap(Arrays.copyOf(disconnect,i)),true);
        for(int i:new int[]{1,8,9,11,127,255}) {
            wrong[1]=(byte)i;
            l.onBinary(a,ByteBuffer.wrap(wrong),true);
        }
        l.onBinary(a,ByteBuffer.wrap(Arrays.copyOf(disconnect,11)),true);
        assertTrue(reasons.isEmpty());
        l.onBinary(a,ByteBuffer.wrap(disconnect),true);
        l.onBinary(a,ByteBuffer.wrap(disconnect),true);
        assertEquals(List.of(807),reasons);
    }

    NativeSettings settings(String venue,int scale) {
        return new NativeSettings(dir,"synthetic","isolated",new UUID(0,1),1,
            List.of(new NativeSettings.Binding("KITE",257,null,canonical,venue,"EQ",scale)),
            1024,4096,2,8192,0,1,100,10,100,1000,2000);
    }
    Frame input() {
        return Frame.of(settings("NSE",2),"KITE","synthetic",HexFormat.of().parseHex("000100080000010100002ee1"),
                new Delivery.Capture(new UUID(0,2),1),time,1);
    }
    Packet packet(int price) {
        var c=input().capture();
        return new Packet(3,c,0,c.id(0,0).key(),257,null,canonical,"LAST_PRICE",null,8,
                Base64.getEncoder().encodeToString(HexFormat.of().parseHex("0000010100002ee1")),
                new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode().put("PRICE",price),"OBSERVED");
    }

    String project(Packet packet,String venue,int scale) {
        try {
            var m=packet.project(settings(venue,scale),time).getFirst();
            return m.scope().venue()+"/"+m.fields().values().iterator().next();
        } catch(IllegalStateException | IllegalArgumentException failure){return "withheld";}
    }

    @Test void immutableInterpretation() {
        var p=packet(12001);
        String original=project(p,"NSE",2), scale=project(p,"NSE",0), venue=project(p,"BSE",2);
        System.out.printf("CHECK authority original=%s scale=%s venue=%s%n",original,scale,venue);
        assertTrue(original.contains("120.01"));
        assertEquals("withheld",scale);
        assertEquals("withheld",venue);
    }

    @Test void forgedReceiptCannotRetire() throws Exception {
        var forged=packet(77777);
        var response=new SidecarMessage.Observed("x",List.of(new SidecarMessage.Outcome(forged,"ACKNOWLEDGED")),1,2);
        boolean accepted=true;
        try {NativeSpool.check(input(),response);} catch(java.io.IOException denied){accepted=false;}
        System.out.printf("CHECK forged accepted=%s result=%s%n",accepted,project(forged,"NSE",2));
        assertFalse(accepted);
        assertEquals("withheld",project(forged,"NSE",2));
        try(var spool=new NativeSpool(settings("NSE",2))) {
            spool.admit(input());
            assertThrows(java.io.IOException.class,()->spool.step(x->response));
            assertEquals(1,spool.pending());
        }
    }

    @Test void safeDiagnostics() {
        var log=(ch.qos.logback.classic.Logger)org.slf4j.LoggerFactory.getLogger(DhanWebSocketFrameListener.class);
        var app=new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
        boolean old=log.isAdditive();
        app.start();log.setAdditive(false);log.addAppender(app);
        try {
            String marker=UUID.randomUUID().toString();
            var l=listener();l.onOpen(a);
            l.onText(a,marker,true);l.onClose(a,1000,marker);
            var other=listener();other.onOpen(b);other.onError(b,new RuntimeException(marker));
            long leaks=app.list.stream().filter(e->e.getFormattedMessage().contains(marker)
                    || e.getThrowableProxy()!=null && e.getThrowableProxy().getMessage().contains(marker)).count();
            System.out.println("CHECK diagnostics leaks="+leaks);
            assertEquals(0,leaks);
        }finally{log.detachAppender(app);log.setAdditive(old);app.stop();}
    }

    @Test void replacementWaitsForBusinessDispatchAndOldFragmentsExpire() throws Exception {
        var first=listener();
        first.onOpen(a);
        var entered=new java.util.concurrent.CountDownLatch(1);
        var release=new java.util.concurrent.CountDownLatch(1);
        var replacing=new java.util.concurrent.CountDownLatch(1);
        when(bridge.tryForward(any(),anyString(),anyString())).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(release.await(5,java.util.concurrent.TimeUnit.SECONDS));
            return true;
        });
        var dispatch=java.util.concurrent.CompletableFuture.runAsync(()->
                first.onBinary(a,ByteBuffer.wrap(NativeContractTest.oi(17)),true));
        assertTrue(entered.await(5,java.util.concurrent.TimeUnit.SECONDS));
        var replace=java.util.concurrent.CompletableFuture.runAsync(()->{
            replacing.countDown();
            listener().onOpen(b);
        });
        try {
            assertTrue(replacing.await(5,java.util.concurrent.TimeUnit.SECONDS));
            assertThrows(java.util.concurrent.TimeoutException.class,
                    ()->replace.get(100,java.util.concurrent.TimeUnit.MILLISECONDS));
        } finally { release.countDown(); }
        dispatch.join();
        replace.join();
        first.onOpen(a);
        first.onPing(a,ByteBuffer.allocate(0));
        first.onPong(a,ByteBuffer.allocate(0));
        first.onText(a,"ignored",true);
        first.onError(a,new RuntimeException());
        assertSame(b,conn.getSocket());
        verify(hb,times(1)).recordActivity(any());
        assertEquals(0,closed.get());

        var old=listener();
        old.onOpen(a);
        old.onBinary(a,ByteBuffer.wrap(disconnect,0,5),false);
        listener().onOpen(b);
        old.onBinary(a,ByteBuffer.wrap(disconnect,5,5),true);
        assertTrue(reasons.isEmpty());
    }

    @Test void economicRosterMustSurviveRestart() throws Exception {
        var s=settings("NSE",2);
        try(var spool=new NativeSpool(s)) {spool.admit(input());}
        for(var other:List.of(settings("NSE",0),settings("BSE",2))) {
            try(var spool=new NativeSpool(other)) {
                assertThrows(java.io.IOException.class,()->spool.step(x->fail("drifted replay")));
                assertEquals(1,spool.pending());
            }
        }
        var ops=new NativeSettings(dir,s.topic(),s.group(),s.master(),s.mapping(),s.bindings(),
                1024,4096,2,8192,0,2,30,40,100,50,500);
        assertEquals(s.authority(),ops.authority());
        var terms=new NativeSettings.Terms("2","2026","lots","tick","lot","calendar","option");
        var revised=new NativeSettings(dir,s.topic(),s.group(),s.master(),s.mapping(),
                List.of(new NativeSettings.Binding("KITE",257,null,canonical,"NSE","EQ",2,terms)),
                1024,4096,2,8192,0,1,30,40,100,50,500);
        assertNotEquals(revised.authority(),s.authority());
        try(var spool=new NativeSpool(ops)){
            assertTrue(spool.step(x->new SidecarMessage.Observed("x",List.of(
                    new SidecarMessage.Outcome(packet(12001),"ACKNOWLEDGED")),1,2)));
        }
    }

    @Test void missingExtraAndChangedWordsFailClosed() {
        var p=packet(12001);
        var json=new com.fasterxml.jackson.databind.ObjectMapper();
        for(var fields:List.of(json.createObjectNode(),json.createObjectNode().put("PRICE",12001).put("OI",0),
                json.createObjectNode().put("PRICE",12001.0))) {
            var bad=new Packet(3,p.capture(),0,p.delivery(),257,null,canonical,"LAST_PRICE",null,8,p.raw(),fields,"OBSERVED");
            assertThrows(IllegalArgumentException.class,()->bad.project(settings("NSE",2),time));
        }
    }

    @Test void unknownControlAndMixedSequenceDoNotForgeAuth() {
        var l=listener(); l.onOpen(a);
        l.onBinary(a,ByteBuffer.allocate(22).put(disconnect).put(NativeContractTest.oi(1)).flip(),true);
        l.onBinary(a,ByteBuffer.allocate(22).put(NativeContractTest.oi(1)).put(disconnect).flip(),true);
        assertTrue(reasons.isEmpty());
        var other=disconnect.clone();other[8]=-1;other[9]=-1;
        doThrow(new RuntimeException()).when(bridge).captureDisconnect(any(),anyString());
        l.onBinary(a,ByteBuffer.wrap(other),true);
        assertEquals(List.of(65535),reasons);
    }
}
