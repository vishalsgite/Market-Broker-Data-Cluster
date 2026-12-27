package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.junit.jupiter.api.Test;

import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DhanWebSocketFrameListenerTest {

    private static final byte[] TICKER = {
            2, 16, 0, 1, 0x35, 0x05, 0, 0,          // header: Ticker, len 16, NSE_EQ, security id 1333
            0x66, (byte) 0xE6, (byte) 0xF6, 0x42,   // float32 LE 123.45
            0x00, 0x00, 0x00, 0x66                  // LTT
    };

    private final WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.of("DHAN_WS_CONN_0"));
    private final HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
    private final RustFrameForwardingBridge bridge = mock(RustFrameForwardingBridge.class);
    private final WebSocket webSocket = mock(WebSocket.class);
    private final List<Integer> disconnectReasons = new ArrayList<>();
    private final AtomicLong unforwarded = new AtomicLong();

    // REC-15. A distinct JVM exits at the first application handoff, before the gateway can force anything.
    public static class BeforeCustody {
        public static void main(String[] args) throws Exception {
            var connection=new WebSocketConnection(ConnectionIdentifier.of("DHAN_WS_CONN_0"));
            var listener=new DhanWebSocketFrameListener(connection,mock(HeartbeatMonitor.class),()->{},
                    null,i->{},new AtomicLong());
            var gateway=mock(com.marketdata.dhan.DhanGateway.class);
            org.mockito.Mockito.doAnswer(c->{
                assertEquals(1L,c.<Long>getArgument(2));
                org.junit.jupiter.api.Assertions.assertArrayEquals(TICKER,c.getArgument(5,byte[].class));
                Runtime.getRuntime().halt(85);
                return null;
            }).when(gateway).receive(anyString(),any(),org.mockito.Mockito.anyLong(),any(),
                    org.mockito.Mockito.anyLong(),any());
            listener.gateway(gateway);
            var peer=java.net.URI.create(args[0]);
            assertEquals("127.0.0.1",peer.getHost());
            try(var client=java.net.http.HttpClient.newBuilder().proxy(java.net.http.HttpClient.Builder.NO_PROXY).build()) {
                client.newWebSocketBuilder().buildAsync(peer,listener).join();
                new java.util.concurrent.CountDownLatch(1).await(30,java.util.concurrent.TimeUnit.SECONDS);
            }
        }
    }

    @Test void abruptExitBeforeGatewayForceIsAnUnresolvedReceipt() throws Exception {
        boolean received=false;
        try (var peer=new com.marketdata.fixture.LoopbackWs()) {
            var child=new ProcessBuilder(java.nio.file.Path.of(System.getProperty("java.home"),"bin","java").toString(),
                    "-Xmx192m","-cp",System.getProperty("java.class.path"),BeforeCustody.class.getName(),
                    peer.uri().toString()).inheritIO().start();
            try {
                // The peer owns the expected frame and waits until the application has upgraded.
                peer.awaitUpgrade();
                peer.binary(TICKER);
                assertTrue(child.waitFor(45,java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(85,child.exitValue());
                received=true;
                System.out.println("REC-15 external=1 received=1 durable=0 unconfirmed=1");
            } finally { if(child.isAlive()) child.destroyForcibly(); }
        } catch (java.util.concurrent.ExecutionException resetOnPeerClose) {
            // A halted client can end with TCP reset instead of EOF. Never accept a failed upgrade.
            assertTrue(received && resetOnPeerClose.getCause() instanceof java.net.SocketException);
        }
    }

    private DhanWebSocketFrameListener listener() {
        var l = new DhanWebSocketFrameListener(connection, heartbeatMonitor, () -> {}, bridge,
                disconnectReasons::add, unforwarded);
        l.onOpen(webSocket);
        org.mockito.Mockito.clearInvocations(webSocket);
        return l;
    }

    @Test
    void forwardsCompleteBinaryMessageToRustBridgeUnchanged() {
        when(bridge.tryForward(any(), anyString(), anyString())).thenReturn(true);

        listener().onBinary(webSocket, ByteBuffer.wrap(TICKER), true);

        verify(bridge).tryForward(eq(TICKER), eq("DHAN_WS_CONN_0/1"), eq("dhan"));
        verify(heartbeatMonitor).recordActivity(connection.getConnectionId());
        verify(webSocket).request(1);
        assertEquals(1, connection.getTotalFramesReceived());
        assertEquals(0, unforwarded.get());
        assertEquals("dhan", DhanWebSocketFrameListener.PROVIDER_ID);
    }

    @Test
    void reassemblesFragmentsBeforeForwarding() {
        when(bridge.tryForward(any(), anyString(), anyString())).thenReturn(true);
        DhanWebSocketFrameListener listener = listener();

        listener.onBinary(webSocket, ByteBuffer.wrap(TICKER, 0, 5), false);
        listener.onBinary(webSocket, ByteBuffer.wrap(TICKER, 5, TICKER.length - 5), true);

        verify(bridge, times(1)).tryForward(eq(TICKER), eq("DHAN_WS_CONN_0/1"), eq("dhan"));
        assertEquals(1, connection.getTotalFramesReceived());
    }

    @Test
    void feedDisconnectIsHandledAsControlAndNeverForwarded() {
        byte[] disconnect = {50, 10, 0, 1, 0, 0, 0, 0, 0x25, 0x03}; // reason 805

        listener().onBinary(webSocket, ByteBuffer.wrap(disconnect), true);

        assertEquals(List.of(805), disconnectReasons);
        verify(bridge, never()).tryForward(any(), anyString(), anyString());
    }

    @Test
    void unforwardedFramesAreCountedAndDroppedWithoutKiteFallback() {
        when(bridge.tryForward(any(), anyString(), anyString())).thenReturn(false);
        DhanWebSocketFrameListener listener = listener();

        listener.onBinary(webSocket, ByteBuffer.wrap(TICKER), true);
        listener.onBinary(webSocket, ByteBuffer.wrap(TICKER), true);

        assertEquals(2, unforwarded.get());
        assertTrue(disconnectReasons.isEmpty());
    }

    @Test
    void nullBridgeCountsFramesAsUnforwarded() {
        DhanWebSocketFrameListener listener = new DhanWebSocketFrameListener(connection, heartbeatMonitor, () -> {},
                null, disconnectReasons::add, unforwarded);

        listener.onOpen(webSocket);
        listener.onBinary(webSocket, ByteBuffer.wrap(TICKER), true);

        assertEquals(1, unforwarded.get());
    }

    @Test
    void textFramesAreNotTreatedAsMarketData() {
        listener().onText(webSocket, "{\"note\":\"x\"}", true);

        verify(bridge, never()).tryForward(any(), anyString(), anyString());
        assertEquals(0, connection.getTotalFramesReceived());
    }

    @Test
    void oversizedFragmentedMessageIsRejectedAndTrailingFragmentsNeverReassembled() {
        MarketDataMetricsFacade metrics = mock(MarketDataMetricsFacade.class);
        DhanWebSocketFrameListener listener = new DhanWebSocketFrameListener(connection, heartbeatMonitor, () -> {},
                bridge, disconnectReasons::add, unforwarded, metrics);

        // First fragment pushes the buffer past the 64 KiB limit -> rejected, buffer reset.
        listener.onOpen(webSocket);
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[70_000]), false);
        // Trailing fragments of the SAME oversized message must be silently discarded, not
        // treated as the start of a new message.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[100]), false);
        // The eventual "last" fragment must not be reassembled into a truncated "complete" frame.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[50]), true);

        verify(bridge, never()).tryForward(any(), anyString(), anyString());
        verify(metrics).incrementOversizedFramesRejected("dhan", "size_limit_exceeded");
        verify(metrics, times(2)).incrementOversizedFramesRejected("dhan", "discarded_tail_after_overflow");

        // A genuinely new, correctly sized message after the discard must still be processed
        // normally, proving the discard-state resets correctly on "last".
        when(bridge.tryForward(any(), anyString(), anyString())).thenReturn(true);
        listener.onBinary(webSocket, ByteBuffer.wrap(TICKER), true);

        verify(bridge, times(1)).tryForward(eq(TICKER), eq("DHAN_WS_CONN_0/1"), eq("dhan"));
        assertEquals(1, connection.getTotalFramesReceived());
    }
}
