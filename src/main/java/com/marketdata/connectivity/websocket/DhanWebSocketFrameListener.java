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
    private final long attempt;
    private com.marketdata.dhan.DhanGateway gateway;
    private final java.util.UUID source = java.util.UUID.randomUUID();
    private long position;

    void gateway(com.marketdata.dhan.DhanGateway route) { gateway = route; }
    private java.util.function.BooleanSupplier authorized = () -> true;
    private Runnable peerClosed;
    void managed(java.util.function.BooleanSupplier guard, Runnable release) {
        authorized=guard;
        peerClosed=release;
    }
    private boolean opened;
    private boolean terminal;
    private boolean disconnected;
    private boolean failedReceipt;

    long attempt() { return attempt; }

    private boolean owns(WebSocket socket) {
        return !terminal && opened && authorized.getAsBoolean() && connection.dhanAttempt() == attempt && connection.getSocket() == socket;
    }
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
        this.attempt = connection.beginDhanAttempt();
        this.heartbeatMonitor = heartbeatMonitor;
        this.onClosedCallback = onClosedCallback;
        this.rustForwardingBridge = rustForwardingBridge;
        this.feedDisconnectHandler = feedDisconnectHandler;
        this.unforwardedFrames = unforwardedFrames;
        this.metrics = metrics;
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        synchronized (connection) {
            if (!authorized.getAsBoolean() || (peerClosed != null && connection.dhanAttempt() != attempt)) {
                webSocket.sendClose(WebSocket.NORMAL_CLOSURE,"Retired").exceptionally(e -> null);
                webSocket.request(1);
                return;
            }
            if (terminal || connection.dhanAttempt() != attempt || opened) {
                if (!owns(webSocket)) webSocket.abort();
                return;
            }
            opened = true;
            connection.setSocket(webSocket);
        }
        webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
        synchronized (connection) {
            if (!owns(webSocket)) {
                return drainRetired(webSocket);
            }
            if (!disconnected) {
                var pause=accumulate(data,last);
                if (pause!=null) {
                    // Withhold the next callback until this specific frame has a terminal
                    // outcome. Never request work for a disconnected or replaced socket.
                    pause.whenComplete((ok,error)->{
                        if (error!=null || !Boolean.TRUE.equals(ok)) return;
                        rustForwardingBridge.resumeDhanDemand(captureConnection(),()->{
                            synchronized (connection) {
                                if (owns(webSocket) && !disconnected) webSocket.request(1);
                            }
                        });
                    });
                    return null;
                }
            }
            if (failedReceipt && !webSocket.isOutputClosed()) {
                // Returning an exceptional callback stage here makes JDK WebSocket
                // signal onError and can prevent the peer close from ever arriving.
                // Do not abort or release the permit on a local receipt failure.
                try {
                    webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Receipt unavailable")
                            .exceptionally(error -> {
                                log.warn("Dhan local close unconfirmed [{}]", connection.getConnectionId());
                                return null;
                            });
                } catch (RuntimeException unavailable) {
                    log.warn("Dhan local close unavailable [{}]", connection.getConnectionId());
                }
            }
        }
        if (!webSocket.isInputClosed()) webSocket.request(1);
        return null;
    }

    private CompletionStage<Boolean> accumulate(ByteBuffer data, boolean last) {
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
                continuityLost("MESSAGE_LIMIT");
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
                return handleCompleteMessage(completePayload);
            }
        }
        return null;
    }

    // This only identifies complete adjacent envelopes for shadow evidence.
    // Deliberately grant no connection or credential authority to any member.
    private static boolean framedSequence(byte[] bytes) {
        int members=0;
        for (int i=0;i<bytes.length;members++) {
            if (bytes.length-i<8) return false;
            int length=(bytes[i+1]&255) | (bytes[i+2]&255)<<8;
            if (length<8 || length>bytes.length-i) return false;
            i+=length;
        }
        return members>1;
    }

    private String captureConnection() {
        return connection.getConnectionId().value() + "/" + attempt;
    }

    private CompletionStage<Boolean> handleCompleteMessage(byte[] completePayload) {
        if (gateway != null) {
            try {
                gateway.receive(captureConnection(), source, ++position,
                        java.time.Instant.now(), System.nanoTime(), completePayload);
            } catch (RuntimeException failure) {
                failedReceipt = true;
                disconnected = true;
                gateway.receiverFailed();
                log.error("Dhan receipt unavailable [{}] source={} frame={} type={} sqlState={}",
                        connection.getConnectionId(), source, position, failure.getClass().getSimpleName(),
                        sqlState(failure));
                // A valid denial in this frame still applies if SQL failed.
            }
        }
        // Only a standalone v2 disconnect grants control authority. Mixed frames are evidence only.
        if (Byte.toUnsignedInt(completePayload[0]) == DhanFeedDisconnect.RESPONSE_CODE
                && !framedSequence(completePayload)) {
            var reason = DhanFeedDisconnect.parseReasonCode(completePayload);
            if (reason.isEmpty()) {
                log.warn("Dhan control rejected (invalid standalone length, bytes={})", completePayload.length);
                return null;
            }
            disconnected = true;
            continuityLost("PROVIDER_DISCONNECT");
            connection.recordFrame(completePayload.length);
            heartbeatMonitor.recordActivity(connection.getConnectionId());
            try {
                feedDisconnectHandler.accept(reason.getAsInt());
            } finally {
                if (gateway == null && rustForwardingBridge != null) {
                    try { rustForwardingBridge.captureDisconnect(completePayload, captureConnection()); }
                    catch (RuntimeException failed) { log.error("Dhan control evidence refused"); }
                }
            }
            return null;
        }
        if (failedReceipt) return null;
        connection.recordFrame(completePayload.length);
        heartbeatMonitor.recordActivity(connection.getConnectionId());
        if (gateway != null) return null;
        String connectionId = captureConnection();
        if (rustForwardingBridge!=null) {
            var pending=rustForwardingBridge.pendingDhan(completePayload,connectionId);
            if (pending.isPresent()) {
                // Failure accounting belongs only to this original
                // submission, never touch a replacement's socket state or liveness.
                pending.get().whenComplete((ok,error)->{
                    if (error!=null || !Boolean.TRUE.equals(ok)) unforwarded();
                });
                if (rustForwardingBridge.pauseDhanDemand() || pending.get().toCompletableFuture().isDone())
                    return pending.get();
                return null;
            }
            if (rustForwardingBridge.tryForward(completePayload,connectionId,PROVIDER_ID)) return null;
        }
        unforwarded();
        return null;
    }

    private static String sqlState(Throwable cause) {
        for (int i = 0; cause != null && i < 16; i++, cause = cause.getCause()) {
            if (cause instanceof java.sql.SQLException sql && sql.getSQLState() != null
                    && sql.getSQLState().matches("[0-9A-Z]{5}")) return sql.getSQLState();
        }
        return "UNKNOWN";
    }

    private void unforwarded() {
        long dropped=unforwardedFrames.incrementAndGet();
        if (dropped==1 || dropped%UNFORWARDED_LOG_EVERY==0)
            log.warn("Dhan shadow handoff unconfirmed (cumulative={})",dropped);
    }

    // Close also consumes receive demand. Replace exactly the credit spent by this
    // retired callback without accepting a frame or updating the active heartbeat.
    private CompletionStage<?> drainRetired(WebSocket socket) {
        if (peerClosed != null && !terminal && !socket.isInputClosed()) socket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        // Dhan documents no text responses on the market feed; log anything received.
        synchronized (connection) {
            if (!owns(webSocket) || disconnected) return drainRetired(webSocket);
            activity();
            log.info("Dhan text received (characters={}, final={})", data.length(), last);
        }
        webSocket.request(1);
        return null;
    }

    private void activity() {
        connection.recordActivity();
        heartbeatMonitor.recordActivity(connection.getConnectionId());
    }

    @Override public CompletionStage<?> onPing(WebSocket socket, ByteBuffer message) {
        synchronized (connection) {
            if (!owns(socket) || disconnected) return drainRetired(socket);
            activity();
        }
        return WebSocket.Listener.super.onPing(socket, message);
    }

    @Override public CompletionStage<?> onPong(WebSocket socket, ByteBuffer message) {
        synchronized (connection) {
            if (!owns(socket) || disconnected) return drainRetired(socket);
            activity();
        }
        socket.request(1);
        return null;
    }

    private void continuityLost(String reason) {
        if (gateway != null) gateway.transportInterrupted();
        else if (rustForwardingBridge!=null) rustForwardingBridge.dhanContinuityLost(captureConnection(),reason);
    }

    private void finish(WebSocket socket, int status) {
        synchronized (connection) {
            // Even during a temporary authority outage the exact transport
            // ending must be observed. No data or credential authority follows.
            if (terminal || !opened || connection.dhanAttempt() != attempt || connection.getSocket() != socket) return;
            terminal = true;
            if (!disconnected) {
                if (fragmentBuffer.size()!=0) continuityLost("TRUNCATED_MESSAGE");
                else if (status!=WebSocket.NORMAL_CLOSURE) continuityLost("TRANSPORT_LOSS");
            }
            fragmentBuffer.reset();
            log.warn("Dhan transport terminated (status={})", status);
            onClosedCallback.run();
        }
    }

    @Override public CompletionStage<?> onClose(WebSocket socket, int statusCode, String reason) {
        if (peerClosed!=null) peerClosed.run();
        finish(socket,statusCode);
        return null;
    }

    @Override public void onError(WebSocket socket, Throwable error) { finish(socket,-1); }
}
