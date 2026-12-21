package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.DhanFeedDisconnect;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntConsumer;

/**
 * Dhan-specific WebSocket listener. A parallel class to {@link WebSocketFrameListener}
 * (which is deliberately left untouched) because the shared listener is Kite-specific in
 * three ways that would be wrong for Dhan:
 * <ol>
 *   <li>its non-forwarded fallback is {@code MarketDataIngestionService.handleIncomingBinaryFrame},
 *       i.e. the Kite Java decoder, which would mis-decode Dhan's Little Endian packets;</li>
 *   <li>its text-frame handling expects Kite's {@code {"type":"error","data":...}} shape;</li>
 *   <li>it feeds {@code WebSocketLivenessHealthIndicator}, the Kite connection liveness signal.</li>
 * </ol>
 * Dhan responses are binary; one WebSocket message carries one response message
 * (https://dhanhq.co/docs/v2/live-market-feed/). Fragments are reassembled here before
 * the complete message is handed on.
 */
public class DhanWebSocketFrameListener implements WebSocket.Listener {

    public static final String PROVIDER_ID = "dhan";

    private static final Logger log = LoggerFactory.getLogger(DhanWebSocketFrameListener.class);
    private static final int MAX_WEBSOCKET_MESSAGE_SIZE = 65536;
    private static final long UNFORWARDED_LOG_EVERY = 10_000;

    private final WebSocketConnection connection;
    private final HeartbeatMonitor heartbeatMonitor;
    private final Runnable onClosedCallback;
    private final RustFrameForwardingBridge rustForwardingBridge;
    private final IntConsumer feedDisconnectHandler;
    private final AtomicLong unforwardedFrames;
    private final MarketDataMetricsFacade metrics;

    private final ByteArrayOutputStream fragmentBuffer = new ByteArrayOutputStream(512);
    // A3 remediation: once an in-progress fragmented message overflows the size limit, its
    // buffer is reset but the still-arriving trailing fragments (which belong to that SAME
    // oversized message) must not be mistaken for the start of a brand new message. This flag
    // makes every fragment until the next `last=true` an explicit discard, so the eventual
    // "last" fragment never gets reassembled into a truncated, corrupted "complete" payload.
    private boolean discardingOversizedMessage = false;

    public DhanWebSocketFrameListener(
            WebSocketConnection connection,
            HeartbeatMonitor heartbeatMonitor,
            Runnable onClosedCallback,
            RustFrameForwardingBridge rustForwardingBridge,
            IntConsumer feedDisconnectHandler,
            AtomicLong unforwardedFrames
    ) {
        this(connection, heartbeatMonitor, onClosedCallback, rustForwardingBridge, feedDisconnectHandler,
                unforwardedFrames, null);
    }

    public DhanWebSocketFrameListener(
            WebSocketConnection connection,
            HeartbeatMonitor heartbeatMonitor,
            Runnable onClosedCallback,
            RustFrameForwardingBridge rustForwardingBridge,
            IntConsumer feedDisconnectHandler,
            AtomicLong unforwardedFrames,
            MarketDataMetricsFacade metrics
    ) {
        this.connection = connection;
        this.heartbeatMonitor = heartbeatMonitor;
        this.onClosedCallback = onClosedCallback;
        this.rustForwardingBridge = rustForwardingBridge;
        this.feedDisconnectHandler = feedDisconnectHandler;
        this.unforwardedFrames = unforwardedFrames;
        this.metrics = metrics;
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        log.info("Dhan WebSocket transport channel OPENED for {}", connection.getConnectionId());
        connection.setSocket(webSocket);
        webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
        int length = data.remaining();
        if (length > 0) {
            if (discardingOversizedMessage) {
                // Already rejected this message; every remaining fragment up to and including
                // its "last" chunk is protocol-level discard, never accumulated.
                if (metrics != null) {
                    metrics.incrementOversizedFramesRejected(PROVIDER_ID, "discarded_tail_after_overflow");
                }
            } else if (fragmentBuffer.size() + length > MAX_WEBSOCKET_MESSAGE_SIZE) {
                log.error("Dhan WebSocket fragmented message exceeded {} bytes on [{}]. Discarding message (protocol rejection, bounded memory protection).",
                        MAX_WEBSOCKET_MESSAGE_SIZE, connection.getConnectionId());
                if (metrics != null) {
                    metrics.incrementOversizedFramesRejected(PROVIDER_ID, "size_limit_exceeded");
                }
                fragmentBuffer.reset();
                discardingOversizedMessage = true;
            } else {
                byte[] chunk = new byte[length];
                data.get(chunk);
                fragmentBuffer.writeBytes(chunk);
            }
        }

        if (last) {
            boolean wasDiscarding = discardingOversizedMessage;
            discardingOversizedMessage = false;
            byte[] completePayload = fragmentBuffer.toByteArray();
            fragmentBuffer.reset();
            if (!wasDiscarding && completePayload.length > 0) {
                handleCompleteMessage(completePayload);
            }
        }

        webSocket.request(1);
        return null;
    }

    private void handleCompleteMessage(byte[] completePayload) {
        connection.recordFrame(completePayload.length);
        heartbeatMonitor.recordActivity(connection.getConnectionId());

        if (DhanFeedDisconnect.isFeedDisconnect(completePayload)) {
            int reason = DhanFeedDisconnect.parseReasonCode(completePayload).orElse(-1);
            log.error("Dhan Feed Disconnect received on [{}]: reason {} ({})", connection.getConnectionId(),
                    reason, DhanFeedDisconnect.describe(reason));
            if (rustForwardingBridge != null)
                rustForwardingBridge.captureDisconnect(completePayload, connection.getConnectionId().value());
            feedDisconnectHandler.accept(reason);
            return;
        }

        String connectionId = connection.getConnectionId().value();
        boolean forwarded = rustForwardingBridge != null
                && rustForwardingBridge.tryForward(completePayload, connectionId, PROVIDER_ID);
        if (!forwarded) {
            // There is no Java Dhan decoder, and the Java ingestion pipeline's decoder is
            // Kite-only, so a frame the sidecar cannot take is counted and dropped - never
            // handed to the Kite decoder.
            long dropped = unforwardedFrames.incrementAndGet();
            if (dropped == 1 || dropped % UNFORWARDED_LOG_EVERY == 0) {
                log.warn("Dhan frame not forwarded (Rust sidecar unavailable); {} Dhan frames dropped so far on [{}]",
                        dropped, connection.getConnectionId());
            }
        }
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        // Dhan documents no text responses on the market feed; log anything received.
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());
        log.info("Dhan WebSocket text frame received on [{}]: {}", connection.getConnectionId(), data);
        webSocket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
        // java.net.http.WebSocket sends the pong automatically; the default implementation
        // requests the next message.
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());
        return WebSocket.Listener.super.onPing(webSocket, message);
    }

    @Override
    public CompletionStage<?> onPong(WebSocket webSocket, ByteBuffer message) {
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());
        webSocket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
        log.warn("Dhan WebSocket channel CLOSED by remote server on [{}]: status={}, reason='{}'",
                connection.getConnectionId(), statusCode, reason);
        fragmentBuffer.reset();
        discardingOversizedMessage = false;
        onClosedCallback.run();
        return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        log.error("Dhan WebSocket transport error on channel [{}]", connection.getConnectionId(), error);
        fragmentBuffer.reset();
        discardingOversizedMessage = false;
        onClosedCallback.run();
    }
}
