package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.ingestion.parser.KiteFrameParser;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;

public class WebSocketFrameListener implements WebSocket.Listener {

    private static final Logger log = LoggerFactory.getLogger(WebSocketFrameListener.class);
    private static final int MAX_WEBSOCKET_MESSAGE_SIZE = 65536; // 64 KB limit
    private static final int ABNORMAL_CLOSURE = 1006;
    private static final ObjectMapper TEXT_FRAME_MAPPER = new ObjectMapper();
    private static final String PROVIDER_ID = "kite";

    private final WebSocketConnection connection;
    private final MarketDataIngestionService ingestionService;
    private final HeartbeatMonitor heartbeatMonitor;
    private final WebSocketLivenessHealthIndicator livenessHealthIndicator;
    private final RustFrameForwardingBridge rustForwardingBridge;
    private final MarketDataMetricsFacade metrics;
    private final BooleanSupplier sessionUsable;
    private final BiConsumer<WebSocket, Boolean> terminated;

    private final ByteArrayOutputStream fragmentBuffer = new ByteArrayOutputStream(4096);
    // A3 remediation: see DhanWebSocketFrameListener for rationale.
    private boolean discardingOversizedMessage = false;
    private WebSocket fragmentOwner;

    public WebSocketFrameListener(
            WebSocketConnection connection,
            MarketDataIngestionService ingestionService,
            HeartbeatMonitor heartbeatMonitor,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            Runnable onClosedCallback
    ) {
        this(connection, ingestionService, heartbeatMonitor, livenessHealthIndicator, onClosedCallback, null);
    }

    /**
     * @param rustForwardingBridge when non-null and {@link RustFrameForwardingBridge#isSidecarHealthy()}
     *                             reports healthy, raw binary frames are forwarded to the Rust sidecar
     *                             instead of being decoded by the existing Java pipeline (Phase 2
     *                             mandate: no double-decoding of the same packet on the production hot
     *                             path). {@code null} preserves the original pure-Java decode path
     *                             unconditionally (used by existing tests and whenever the sidecar is
     *                             disabled).
     */
    public WebSocketFrameListener(
            WebSocketConnection connection,
            MarketDataIngestionService ingestionService,
            HeartbeatMonitor heartbeatMonitor,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            Runnable onClosedCallback,
            RustFrameForwardingBridge rustForwardingBridge
    ) {
        this(connection, ingestionService, heartbeatMonitor, livenessHealthIndicator, onClosedCallback,
                rustForwardingBridge, null);
    }

    public WebSocketFrameListener(
            WebSocketConnection connection,
            MarketDataIngestionService ingestionService,
            HeartbeatMonitor heartbeatMonitor,
            WebSocketLivenessHealthIndicator livenessHealthIndicator,
            Runnable onClosedCallback,
            RustFrameForwardingBridge rustForwardingBridge,
            MarketDataMetricsFacade metrics
    ) {
        this(connection, ingestionService, heartbeatMonitor, livenessHealthIndicator, rustForwardingBridge,
                metrics, () -> true, (socket, confirmed) -> {
                    if (connection.getSocket() == socket) onClosedCallback.run();
                });
    }

    WebSocketFrameListener(WebSocketConnection connection, MarketDataIngestionService ingestionService,
                           HeartbeatMonitor heartbeatMonitor, WebSocketLivenessHealthIndicator livenessHealthIndicator,
                           RustFrameForwardingBridge rustForwardingBridge, MarketDataMetricsFacade metrics,
                           BooleanSupplier sessionUsable, BiConsumer<WebSocket, Boolean> terminated) {
        this.connection = connection;
        this.ingestionService = ingestionService;
        this.heartbeatMonitor = heartbeatMonitor;
        this.livenessHealthIndicator = livenessHealthIndicator;
        this.rustForwardingBridge = rustForwardingBridge;
        this.metrics = metrics;
        this.sessionUsable = sessionUsable;
        this.terminated = terminated;
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        log.info("WebSocket transport channel OPENED for {}", connection.getConnectionId());
        synchronized (connection) {
            if (sessionUsable.getAsBoolean()) {
                if (fragmentOwner!=webSocket) discardPartial(false);
                connection.setSocket(webSocket);
                heartbeatMonitor.recordActivity(connection.getConnectionId());
            }
        }
        webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
        // The socket check, fragment state and handoff share the same per-connection
        // fence as replacement. Request additional demand outside that fence.
        synchronized (connection) {
            receive(webSocket,data,last);
        }
        webSocket.request(1);
        return null;
    }

    private void interrupted() {
        if (ingestionService instanceof com.marketdata.ingestion.service.ReceivedFrameSink sink)
            sink.deliveryInterrupted();
    }

    private void discardPartial(boolean unclean) {
        if (unclean || fragmentBuffer.size()!=0 || discardingOversizedMessage) interrupted();
        fragmentBuffer.reset();
        discardingOversizedMessage=false;
        fragmentOwner=null;
    }

    private void receive(WebSocket webSocket, ByteBuffer data, boolean last) {
        if (connection.getSocket() != webSocket) {
            // Guards against a delayed/in-flight binary frame from an old, superseded socket
            // (e.g. one whose close/abort is still propagating) being processed after a reconnect
            // has already installed a newer socket on this connection: it must not be forwarded to
            // ingestion, must not update heartbeat/activity, and must not affect connection state.
            log.debug("Ignoring binary frame from a stale, superseded socket on [{}]", connection.getConnectionId());
            // Continue receiving so a retired transport can still observe a peer Close.
            return;
        }
        if (fragmentOwner!=null && fragmentOwner!=webSocket) discardPartial(false);
        fragmentOwner=last ? null : webSocket;
        if (!sessionUsable.getAsBoolean()) {
            interrupted();
            fragmentBuffer.reset();
            discardingOversizedMessage = !last;
            return;
        }
        byte[] single = null;
        int length = data.remaining();
        if (length > 0) {
            if (discardingOversizedMessage) {
                // Already rejected this message; trailing fragments through "last" are
                // protocol-level discard, never accumulated (A3 remediation).
                if (metrics != null) {
                    metrics.incrementOversizedFramesRejected(PROVIDER_ID, "discarded_tail_after_overflow");
                }
            } else if (length > MAX_WEBSOCKET_MESSAGE_SIZE - fragmentBuffer.size()) {
                log.error("CRITICAL: WebSocket fragmented message exceeded max size limit of {} bytes on [{}]. Discarding message (protocol rejection, bounded memory protection).",
                        MAX_WEBSOCKET_MESSAGE_SIZE, connection.getConnectionId());
                if (metrics != null) {
                    metrics.incrementOversizedFramesRejected(PROVIDER_ID, "size_limit_exceeded");
                }
                fragmentBuffer.reset();
                interrupted();
                discardingOversizedMessage = true;
            } else {
                if (last && fragmentBuffer.size() == 0) {
                    // The WebSocket owns the source buffer. Transfer one independent copy to ingestion.
                    single = new byte[length];
                    data.get(single);
                } else if (data.hasArray()) {
                    fragmentBuffer.write(data.array(), data.arrayOffset() + data.position(), length);
                    data.position(data.limit());
                } else {
                    byte[] chunk = new byte[length];
                    data.get(chunk);
                    fragmentBuffer.writeBytes(chunk);
                }
            }
        }

        if (last) {
            boolean wasDiscarding = discardingOversizedMessage;
            discardingOversizedMessage = false;
            byte[] completePayload = single != null ? single : fragmentBuffer.toByteArray();
            fragmentBuffer.reset();

            int totalLength = completePayload.length;
            if (!wasDiscarding && totalLength > 0) {
                connection.recordFrame(totalLength);
                heartbeatMonitor.recordActivity(connection.getConnectionId());
                livenessHealthIndicator.recordPacketReceived();

                String connectionId = connection.getConnectionId().value();
                // Phase 2: prefer the Rust sidecar's decode/validate/dedup/publish path when
                // healthy, never decoding the same raw frame in both languages. tryForward
                // returns false (sidecar absent/unhealthy/its bounded queue is full) when the
                // frame must instead take the original synchronous Java decode path below -
                // this guarantees every frame is processed exactly once, by exactly one path.
                boolean forwardedToRust = rustForwardingBridge != null
                        // Send malformed messages through Java rejection accounting only.
                        && KiteFrameParser.validate(completePayload, 0, totalLength) == null
                        && rustForwardingBridge.tryForward(completePayload, connectionId, "kite");
                if (!forwardedToRust) {
                    ingestionService.handleIncomingBinaryFrame(completePayload, connectionId);
                }
            }
        }
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        if (!recordControlActivity(webSocket)) return null;

        // A provider error can echo credential fields. Classify the frame without logging its contents.
        try {
            JsonNode node = TEXT_FRAME_MAPPER.readTree(data.toString());
            if ("error".equalsIgnoreCase(node.path("type").asText())) {
                log.warn("Kite reported a WebSocket control error on [{}]", connection.getConnectionId());
            } else {
                log.debug("Kite WebSocket control frame on [{}]", connection.getConnectionId());
            }
        } catch (Exception parseFailure) {
            log.debug("Unreadable Kite WebSocket control frame on [{}]", connection.getConnectionId());
        }

        return null;
    }

    @Override
    public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
        recordControlActivity(webSocket);
        return null;
    }

    @Override
    public CompletionStage<?> onPong(WebSocket webSocket, ByteBuffer message) {
        recordControlActivity(webSocket);
        return null;
    }

    private boolean recordControlActivity(WebSocket webSocket) {
        webSocket.request(1);
        if (connection.getSocket() != webSocket || !sessionUsable.getAsBoolean()) return false;
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());
        return true;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
        log.info("WebSocket close on [{}]: status={}", connection.getConnectionId(), statusCode);
        synchronized (connection) {
            if (connection.getSocket()==webSocket || fragmentOwner==webSocket) discardPartial(statusCode != WebSocket.NORMAL_CLOSURE);
        }
        terminated.accept(webSocket, statusCode != ABNORMAL_CLOSURE);
        return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        log.warn("WebSocket transport error occurred on channel [{}]", connection.getConnectionId());
        synchronized (connection) {
            if (connection.getSocket()==webSocket || fragmentOwner==webSocket) discardPartial(true);
        }
        terminated.accept(webSocket, false);
    }
}
