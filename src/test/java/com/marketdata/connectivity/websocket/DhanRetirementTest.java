package com.marketdata.connectivity.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.DhanConnectionStateManager;
import com.marketdata.connectivity.dhan.DhanFeedDisconnect;
import com.marketdata.connectivity.dhan.DhanFeedDisconnectedEvent;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.session.BrokerSessionClient.Credentials;
import com.marketdata.connectivity.session.HttpBrokerSessionClient;
import com.marketdata.dhan.DhanGateway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Actual JDK receive credit, including the close event. The peer never uses a broker. */
class DhanRetirementTest {
    enum Traffic {
        DIRECT(), BINARY(0x82), PING(0x89), PONG(0x8a), TEXT(0x81),
        FRAGMENTS(1,0x89,0x80,2,0x8a,0x80), MIXED(0x82,0x81,0x89,0x8a,0x82),
        DELAYED(0x89), HANDSHAKE(0x81), HANDSHAKE_DIRECT(), LOST_AUTHORITY(0x82), DISCONNECT(0x89,0x8a,0x81);
        final int[] frames;
        Traffic(int... frames) { this.frames=frames; }
    }

    @ParameterizedTest
    @EnumSource(Traffic.class)
    void managedRetirement(Traffic traffic) throws Exception {
        try (var server = new ServerSocket(0,1,InetAddress.getByName("127.0.0.1"));
             var http = HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build()) {
            server.setSoTimeout(5000);
            var app=mock(ApplicationProperties.class,RETURNS_DEEP_STUBS);
            var config=app.provider().dhan();
            when(config.managed()).thenReturn(true);
            when(config.liveFeedEnabled()).thenReturn(true);
            when(config.clientId()).thenReturn("123");
            when(config.brokerSession().consumer()).thenReturn("mbdc");
            when(config.brokerSession().socketCloseTimeout()).thenReturn(Duration.ofMillis(250));
            when(config.websocketUrl()).thenReturn("ws://127.0.0.1:"+server.getLocalPort());
            var bss=mock(HttpBrokerSessionClient.class);
            when(bss.current()).thenReturn(grant(1));
            when(bss.claimSockets(1)).thenReturn(true);
            var beans=new DefaultListableBeanFactory();
            beans.registerSingleton("mapper",new ObjectMapper());
            DhanAuthServiceImpl auth;
            try (var factory=mockStatic(HttpBrokerSessionClient.class)) {
                factory.when(() -> HttpBrokerSessionClient.dhan(eq(config),any(),any())).thenReturn(bss);
                auth=new DhanAuthServiceImpl(app,beans.getBeanProvider(ObjectMapper.class),
                        beans.getBeanProvider(Clock.class),"GATEWAY");
            }
            assertTrue(auth.claim(1));
            var monitor=mock(HeartbeatMonitor.class);
            var gateway=mock(DhanGateway.class);
            var old=auth.current().orElseThrow();
            when(gateway.authorized(old)).thenAnswer(call -> auth.active(old));
            var disconnect=new CompletableFuture<Integer>();
            var wire=new JavaNetDhanWebSocketClient(http,monitor,new DhanConnectionStateManager(e -> {}),
                    null,e -> { if (e instanceof DhanFeedDisconnectedEvent d) disconnect.complete(d.reasonCode()); },null,app);
            ReflectionTestUtils.setField(wire,"gateway",gateway);
            var connection=new WebSocketConnection(ConnectionIdentifier.of("fixture"));
            var opening=wire.connectManaged(connection,old,auth);
            try (var peer=server.accept()) {
                peer.setSoTimeout(5000);
                String key=readUpgrade(peer);
                java.net.http.WebSocket original=null;
                if (traffic==Traffic.HANDSHAKE || traffic==Traffic.HANDSHAKE_DIRECT || traffic==Traffic.LOST_AUTHORITY) {
                    when(bss.current()).thenReturn(grant(2));
                    if (traffic!=Traffic.LOST_AUTHORITY)
                        wire.disconnect(connection,1000,"replaced").get(2,TimeUnit.SECONDS);
                    upgrade(peer,key);
                    assertThrows(ExecutionException.class,()->opening.get(5,TimeUnit.SECONDS));
                    assertNull(connection.getSocket());
                    assertEquals(com.marketdata.connectivity.model.ConnectionState.DISCONNECTED,connection.getState());
                    assertTrue(wire.peerClosurePending(connection));
                } else {
                    upgrade(peer,key);
                    opening.get(5,TimeUnit.SECONDS);
                    original=connection.getSocket();
                    if (traffic==Traffic.DISCONNECT) {
                        peer.getOutputStream().write(new byte[]{(byte)0x82,10,50,10,0,0,0,0,0,0,32,3});
                        assertEquals(800,disconnect.get(3,TimeUnit.SECONDS));
                    } else {
                        when(bss.current()).thenReturn(grant(2));
                        wire.disconnect(connection,1000,"replaced").get(2,TimeUnit.SECONDS);
                        wire.disconnect(connection,1000,"duplicate").get(2,TimeUnit.SECONDS);
                    }
                }
                assertFalse(auth.drained());
                assertThrows(IllegalStateException.class,()->auth.reserve(auth.current().orElseThrow()));
                if (traffic==Traffic.DELAYED) {
                    var timeout=assertThrows(ExecutionException.class,
                            () -> wire.awaitPeerClose(connection).get(2,TimeUnit.SECONDS));
                    assertInstanceOf(TimeoutException.class,timeout.getCause());
                    assertFalse(auth.drained());
                }
                var frames=new java.io.ByteArrayOutputStream();
                for (int opcode:traffic.frames) frames.writeBytes(new byte[]{(byte)opcode,1,65});
                frames.writeBytes(new byte[]{(byte)0x88,2,3,(byte)232});
                peer.getOutputStream().write(frames.toByteArray());
                boolean drained=awaitDrain(auth);
                boolean rescued=false;
                if (!drained && original!=null) {
                    // Diagnostic only. The initial failure remains an assertion failure.
                    original.request(1);
                    rescued=awaitDrain(auth);
                    if (!rescued) original.abort();
                }
                System.out.printf("E09R1 loopback=%s drained=%b extraRequestReleased=%b%n",traffic,drained,rescued);
                assertTrue(drained,"peer close must drain the permit without external demand");
                wire.awaitPeerClose(connection).get(1,TimeUnit.SECONDS);
                if (traffic==Traffic.DISCONNECT) verify(monitor).recordActivity(connection.getConnectionId());
                else {
                    verifyNoInteractions(monitor);
                    assertEquals(2,auth.current().orElseThrow().generation());
                    assertFalse(disconnect.isDone());
                    verify(gateway,never()).receive(any(),any(),anyLong(),any(),anyLong(),any());
                }
                var next=auth.reserve(auth.current().orElseThrow());
                assertFalse(auth.drained());
                next.closed();
                assertTrue(auth.drained());
            }
        }
    }

    private static Optional<Credentials> grant(long generation) {
        return Optional.of(new Credentials("MANUAL","synthetic-only-"+generation,generation,UUID.randomUUID()));
    }

    private static boolean awaitDrain(DhanAuthServiceImpl auth) throws InterruptedException {
        long deadline=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(3700);
        while (!auth.drained() && System.nanoTime()<deadline) Thread.sleep(10);
        return auth.drained();
    }

    private static String readUpgrade(Socket socket) throws Exception {
        var reader=new BufferedReader(new InputStreamReader(socket.getInputStream(),StandardCharsets.US_ASCII));
        String key=null;
        for (String line; (line=reader.readLine())!=null && !line.isEmpty();) {
            if (line.regionMatches(true,0,"Sec-WebSocket-Key:",0,18)) key=line.substring(18).trim();
        }
        assertNotNull(key);
        return key;
    }

    private static void upgrade(Socket peer,String key) throws Exception {
        var accept=MessageDigest.getInstance("SHA-1").digest(
                (key+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII));
        peer.getOutputStream().write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"+
                "Connection: Upgrade\r\nSec-WebSocket-Accept: "+Base64.getEncoder().encodeToString(accept)+
                "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
    }

    @Test void feedDenialIsIndependentOfAuthentication() {
        for (int code:new int[]{800,804,805,806,807,808,809,810,999}) {
            byte[] frame={50,10,0,0,0,0,0,0,(byte)code,(byte)(code>>8)};
            int parsed=DhanFeedDisconnect.parseReasonCode(frame).orElseThrow();
            assertEquals(code,parsed);
            System.out.printf("E09R1 disconnect=%d authentication=%b nonRetryable=%b%n",
                    code,DhanFeedDisconnect.isAuthenticationFailure(parsed),DhanFeedDisconnect.isNonRetryable(parsed));
            assertEquals(code>=804 && code<=810,DhanFeedDisconnect.isNonRetryable(parsed));
            assertEquals(code==806,DhanFeedDisconnect.isEntitlementDenial(parsed));
            assertEquals(code>=807 && code<=810,DhanFeedDisconnect.isAuthenticationFailure(parsed));
        }
        assertFalse(DhanFeedDisconnect.isAuthenticationFailure(806));
        assertTrue(DhanFeedDisconnect.isAuthenticationFailure(807));
    }
}
