package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.junit.jupiter.api.Test;

import java.net.http.WebSocket;
import java.nio.ByteBuffer;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class WebSocketFrameListenerTest {

    @Test
    void opensWithTransportActivityBeforeTheFirstProviderFrame() {
        var connection = new WebSocketConnection(ConnectionIdentifier.primary());
        var socket = mock(WebSocket.class);
        var heartbeat = mock(HeartbeatMonitor.class);
        var ingestion = mock(MarketDataIngestionService.class);
        var health = mock(WebSocketLivenessHealthIndicator.class);
        var listener = new WebSocketFrameListener(connection, ingestion, heartbeat, health, () -> {});

        listener.onOpen(socket);

        verify(heartbeat).recordActivity(connection.getConnectionId());
        verify(socket).request(1);
        org.mockito.Mockito.verifyNoInteractions(ingestion, health);
    }

    @Test
    void closeFromTheCurrentActiveSocketInvokesTheClosedCallback() {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        WebSocket currentSocket = mock(WebSocket.class);
        connection.setSocket(currentSocket);
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        WebSocketLivenessHealthIndicator liveness = mock(WebSocketLivenessHealthIndicator.class);
        java.util.concurrent.atomic.AtomicInteger closedCount = new java.util.concurrent.atomic.AtomicInteger(0);
        WebSocketFrameListener listener = new WebSocketFrameListener(
                connection, ingestion, heartbeatMonitor, liveness, closedCount::incrementAndGet);

        listener.onClose(currentSocket, 1000, "normal");

        org.junit.jupiter.api.Assertions.assertEquals(1, closedCount.get());
    }

    @Test
    void closeFromAStaleSupersededSocketIsIgnoredAndDoesNotCorruptTheNewerConnectionState() {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        WebSocket staleSocket = mock(WebSocket.class);
        WebSocket newSocket = mock(WebSocket.class);
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        WebSocketLivenessHealthIndicator liveness = mock(WebSocketLivenessHealthIndicator.class);
        java.util.concurrent.atomic.AtomicInteger closedCount = new java.util.concurrent.atomic.AtomicInteger(0);
        // Listener instance is bound to the OLD (stale) socket's connect() attempt, but a reconnect
        // has already installed a newer socket on the same WebSocketConnection by the time this
        // delayed callback fires.
        WebSocketFrameListener listener = new WebSocketFrameListener(
                connection, ingestion, heartbeatMonitor, liveness, closedCount::incrementAndGet);
        connection.setSocket(newSocket);

        listener.onClose(staleSocket, 1000, "delayed close from superseded socket");
        listener.onError(staleSocket, new RuntimeException("delayed error from superseded socket"));

        org.junit.jupiter.api.Assertions.assertEquals(0, closedCount.get(),
                "stale socket callbacks must not invoke the closed callback for a connection that has moved on");
    }

    @Test
    void forwardsOneByteBinaryHeartbeatToIngestionWithoutTreatingTextAsMarketData() {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        WebSocketLivenessHealthIndicator liveness = mock(WebSocketLivenessHealthIndicator.class);
        WebSocket webSocket = mock(WebSocket.class);
        connection.setSocket(webSocket);
        WebSocketFrameListener listener =
                new WebSocketFrameListener(connection, ingestion, heartbeatMonitor, liveness, () -> {});

        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[]{0}), true);
        listener.onText(webSocket, "control", true);

        verify(ingestion).handleIncomingBinaryFrame(eq(new byte[]{0}), eq("WS_CONN_0"));
        verify(heartbeatMonitor, org.mockito.Mockito.times(2)).recordActivity(connection.getConnectionId());
        verify(liveness).recordPacketReceived();
        verify(ingestion, never()).handleIncomingBinaryFrame(eq("control".getBytes()), any());
        verify(webSocket, org.mockito.Mockito.times(2)).request(1);
        org.junit.jupiter.api.Assertions.assertEquals(1, connection.getTotalFramesReceived());
    }

    @Test
    void reassemblesBeforeValidationAndNeverForwardsCorruptPrefixToSidecar() {
        var connection = new WebSocketConnection(ConnectionIdentifier.primary());
        var socket = mock(WebSocket.class);
        connection.setSocket(socket);
        var ingestion = mock(MarketDataIngestionService.class);
        var bridge = mock(com.marketdata.connectivity.rust.RustFrameForwardingBridge.class);
        var listener = new WebSocketFrameListener(connection, ingestion, mock(HeartbeatMonitor.class),
                mock(WebSocketLivenessHealthIndicator.class), () -> {}, bridge);
        var bad = java.util.HexFormat.of().parseHex("000200080000000100000064");
        var good = java.util.HexFormat.of().parseHex("000100080000000100000064");
        listener.onBinary(socket, ByteBuffer.wrap(bad), false);
        org.mockito.Mockito.verifyNoInteractions(bridge, ingestion);
        listener.onBinary(socket, ByteBuffer.allocate(0), true);
        verify(ingestion).handleIncomingBinaryFrame(eq(bad), eq("WS_CONN_0"));
        org.mockito.Mockito.verifyNoInteractions(bridge);
        org.mockito.Mockito.when(bridge.tryForward(any(), any(), any())).thenReturn(true);
        listener.onBinary(socket, ByteBuffer.allocateDirect(3).put(good, 0, 3).flip(), false);
        listener.onBinary(socket, ByteBuffer.wrap(good, 3, good.length - 3), true);
        verify(bridge).tryForward(eq(good), eq("WS_CONN_0"), eq("kite"));
        org.mockito.Mockito.verifyNoMoreInteractions(ingestion, bridge);
    }

    @Test
    void oversizedFragmentedMessageIsRejectedAndTrailingFragmentsNeverReassembled() {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        WebSocketLivenessHealthIndicator liveness = mock(WebSocketLivenessHealthIndicator.class);
        MarketDataMetricsFacade metrics = mock(MarketDataMetricsFacade.class);
        WebSocket webSocket = mock(WebSocket.class);
        connection.setSocket(webSocket);
        WebSocketFrameListener listener = new WebSocketFrameListener(
                connection, ingestion, heartbeatMonitor, liveness, () -> {}, null, metrics);

        // First fragment pushes the buffer past the 64 KiB limit -> rejected, buffer reset.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[70_000]), false);
        // Trailing fragments of the SAME oversized message must be silently discarded.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[100]), false);
        // The eventual "last" fragment must not be reassembled into a truncated "complete" frame.
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[50]), true);

        verify(ingestion, never()).handleIncomingBinaryFrame(any(), any());
        verify(metrics).incrementOversizedFramesRejected("kite", "size_limit_exceeded");
        verify(metrics, times(2)).incrementOversizedFramesRejected("kite", "discarded_tail_after_overflow");

        // A genuinely new, correctly sized message after the discard must still be processed
        // normally, proving the discard-state resets correctly on "last".
        listener.onBinary(webSocket, ByteBuffer.wrap(new byte[]{9}), true);

        verify(ingestion).handleIncomingBinaryFrame(eq(new byte[]{9}), eq("WS_CONN_0"));
    }

    @Test
    void binaryFrameFromAStaleSupersededSocketIsIgnoredAndNeverReachesIngestion() {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        WebSocket staleSocket = mock(WebSocket.class);
        WebSocket newSocket = mock(WebSocket.class);
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
        WebSocketLivenessHealthIndicator liveness = mock(WebSocketLivenessHealthIndicator.class);
        WebSocketFrameListener listener = new WebSocketFrameListener(
                connection, ingestion, heartbeatMonitor, liveness, () -> {});
        // Reconnect has already installed a newer socket on this connection by the time a
        // delayed/in-flight binary frame from the old socket arrives.
        connection.setSocket(newSocket);

        listener.onBinary(staleSocket, ByteBuffer.wrap(new byte[]{1, 2, 3}), true);

        verify(ingestion, never()).handleIncomingBinaryFrame(any(), any());
        verify(heartbeatMonitor, never()).recordActivity(any());
        verify(liveness, never()).recordPacketReceived();
        org.junit.jupiter.api.Assertions.assertEquals(0, connection.getTotalFramesReceived(),
                "a stale socket's binary frame must not be recorded as activity on the current connection");
    }

    @Test void aReplacementSocketNeverCompletesAnotherSocketsPartialMessage() {
        var connection=new WebSocketConnection(ConnectionIdentifier.primary());
        var old=mock(WebSocket.class);
        var replacement=mock(WebSocket.class);
        var ingestion=mock(MarketDataIngestionService.class);
        var listener=new WebSocketFrameListener(connection,ingestion,mock(HeartbeatMonitor.class),
                mock(WebSocketLivenessHealthIndicator.class),()->{});
        listener.onOpen(old);
        listener.onBinary(old,ByteBuffer.wrap(new byte[]{9}),false);
        listener.onOpen(replacement);
        listener.onBinary(replacement,ByteBuffer.wrap(new byte[]{1}),false);
        listener.onClose(old,1006,"synthetic");
        listener.onBinary(old,ByteBuffer.wrap(new byte[]{8}),true);
        listener.onBinary(replacement,ByteBuffer.wrap(new byte[]{2}),true);
        var frame=org.mockito.ArgumentCaptor.forClass(byte[].class);
        verify(ingestion).handleIncomingBinaryFrame(frame.capture(),any());
        System.out.println("D2 SOCKET bytes="+java.util.Arrays.toString(frame.getValue()));
        org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[]{1,2},frame.getValue());
    }
}
