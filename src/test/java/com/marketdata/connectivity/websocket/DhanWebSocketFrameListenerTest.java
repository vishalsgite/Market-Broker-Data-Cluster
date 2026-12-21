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
