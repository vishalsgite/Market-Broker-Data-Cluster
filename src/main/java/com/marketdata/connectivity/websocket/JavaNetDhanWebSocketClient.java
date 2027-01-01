package com.marketdata.connectivity.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.config.application.ApplicationProperties.DhanSubscriptionMode;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.DhanConnectionStateManager;
import com.marketdata.connectivity.dhan.DhanFeedDisconnectedEvent;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.connectivity.exception.ConnectionFailedException;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@code java.net.http} implementation of {@link DhanWebSocketClient}, modelled on
 * {@link JavaNetKiteWebSocketClient}. Protocol source:
 * https://dhanhq.co/docs/v2/live-market-feed/ and https://dhanhq.co/docs/v2/annexure/.
 */
@Component
public class JavaNetDhanWebSocketClient implements DhanWebSocketClient {

    private static final Logger log = LoggerFactory.getLogger(JavaNetDhanWebSocketClient.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    static final int DISCONNECT_FEED_REQUEST_CODE = 12;

    private final HttpClient httpClient;
    private final HeartbeatMonitor heartbeatMonitor;
    private final DhanConnectionStateManager stateManager;
    private final RustFrameForwardingBridge rustForwardingBridge;
    private final ApplicationEventPublisher eventPublisher;
    private final MarketDataMetricsFacade metrics;
    private final String wsBaseUrl;
    private final boolean managed;
    private final long closeTimeoutMillis;
    private final java.util.concurrent.ConcurrentMap<WebSocketConnection,CompletableFuture<Void>> peerClosures =
            new java.util.concurrent.ConcurrentHashMap<>();
    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private com.marketdata.dhan.DhanGateway gateway;
    private final AtomicLong unforwardedFrames = new AtomicLong();

    public JavaNetDhanWebSocketClient(
            HttpClient wsHttpClient,
            HeartbeatMonitor heartbeatMonitor,
            DhanConnectionStateManager stateManager,
            RustFrameForwardingBridge rustForwardingBridge,
            ApplicationEventPublisher eventPublisher,
            MarketDataMetricsFacade metrics,
            ApplicationProperties properties
    ) {
        this.httpClient = wsHttpClient;
        this.heartbeatMonitor = heartbeatMonitor;
        this.stateManager = stateManager;
        this.rustForwardingBridge = rustForwardingBridge;
        this.eventPublisher = eventPublisher;
        this.metrics = metrics;
        managed = properties.provider().dhan().managed();
        closeTimeoutMillis = managed ?
                properties.provider().dhan().brokerSession().socketCloseTimeout().toMillis() : 10_000;
        String configured = properties.provider().dhan().websocketUrl();
        this.wsBaseUrl = configured == null || configured.isBlank() ? "wss://api-feed.dhan.co" : configured.trim();
    }

    /** Builds the documented connect URL: {@code <base>?version=2&token=..&clientId=..&authType=2}. */
    static URI buildConnectUri(String wsBaseUrl, String accessToken, String clientId) {
        return URI.create(String.format("%s?version=2&token=%s&clientId=%s&authType=2",
                wsBaseUrl,
                URLEncoder.encode(accessToken, StandardCharsets.UTF_8),
                URLEncoder.encode(clientId, StandardCharsets.UTF_8)));
    }

    @Override
    public CompletableFuture<Void> connect(WebSocketConnection connection, String accessToken, String clientId) {
        if (managed) return CompletableFuture.failedFuture(new ConnectionFailedException("Session grant required"));
        return open(connection,accessToken,clientId,null,null);
    }

    @Override public CompletableFuture<Void> connectManaged(WebSocketConnection connection,
            DhanAuthService.Session session, DhanAuthService auth) {
        if (!managed || gateway==null || !gateway.authorized(session))
            return CompletableFuture.failedFuture(new ConnectionFailedException("Session grant unavailable"));
        return open(connection,session.token(),session.clientId(),session,auth);
    }

    // The JDK sendClose future only reports that the close frame was sent.
    private DhanAuthService.Permit reserve(WebSocketConnection connection, DhanAuthService.Session session,
                                           DhanAuthService auth) {
        var closed = new CompletableFuture<Void>();
        if (peerClosures.containsKey(connection)) throw new IllegalStateException("Prior transport not closed");
        var charge = auth.reserve(session);
        peerClosures.put(connection,closed);
        return () -> {
            charge.closed();
            peerClosures.remove(connection,closed);
            closed.complete(null);
        };
    }

    @Override public boolean peerClosurePending(WebSocketConnection connection) {
        return peerClosures.containsKey(connection);
    }

    @Override public CompletableFuture<Void> awaitPeerClose(WebSocketConnection connection) {
        var pending = peerClosures.get(connection);
        return pending == null ? CompletableFuture.completedFuture(null)
                : pending.copy().orTimeout(closeTimeoutMillis,java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    private CompletableFuture<Void> open(WebSocketConnection connection, String accessToken, String clientId,
                                         DhanAuthService.Session session, DhanAuthService auth) {
        if (accessToken == null || accessToken.isBlank() || clientId == null || clientId.isBlank()) {
            return CompletableFuture.failedFuture(
                    new ConnectionFailedException("Cannot connect to Dhan: access token or client id is empty"));
        }

        synchronized (connection) {
            DhanAuthService.Permit permit = managed ? reserve(connection,session,auth) : null;
            WebSocket old = connection.getSocket();
            var listener = new DhanWebSocketFrameListener(connection, heartbeatMonitor,
                    () -> stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Transport ended"),
                    rustForwardingBridge,
                    reason -> eventPublisher.publishEvent(new DhanFeedDisconnectedEvent(
                            connection.getConnectionId(), reason, connection.dhanAttempt())),
                    unforwardedFrames, metrics);
            if (gateway != null) listener.gateway(gateway);
            if (permit != null) listener.managed(() -> gateway.authorized(session),permit::closed);
            long attempt = listener.attempt();
            connection.setSocket(null);
            if (old != null && !old.isOutputClosed()) old.abort();
            stateManager.transitionState(connection, ConnectionState.CONNECTING, "Dhan handshake");
            CompletableFuture<WebSocket> pending;
            try {
                pending = httpClient.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(10))
                        .buildAsync(buildConnectUri(wsBaseUrl, accessToken, clientId), listener);
            } catch (RuntimeException failure) {
                if (permit!=null) permit.closed();
                pending = CompletableFuture.failedFuture(new ConnectionFailedException("Dhan connection setup failed"));
            }
            return pending.handle((socket, failure) -> {
                synchronized (connection) {
                    if (permit!=null && failure!=null) auth.failedHandshake(session,permit,failure);
                    if (attempt != connection.dhanAttempt() || connection.getState() != ConnectionState.CONNECTING) {
                        // A managed handshake can finish after retirement. Its listener sends
                        // the close and must remain able to receive the peer acknowledgement.
                        if (permit == null && socket != null && connection.getSocket() != socket) socket.abort();
                        throw new ConnectionFailedException("Superseded Dhan attempt");
                    }
                    // Losing authority before or immediately after onOpen must
                    // not leave the connection stuck in CONNECTING. A listener
                    // that declined the socket already requested peer closure.
                    if (managed && (!gateway.authorized(session)
                            || socket != null && connection.getSocket() != socket)) {
                        disconnect(connection, WebSocket.NORMAL_CLOSURE, "Grant unavailable");
                        throw new ConnectionFailedException("Dhan handshake no longer authorized");
                    }
                    if (failure != null || socket == null || connection.getSocket() != socket) {
                        connection.beginDhanAttempt();
                        if (socket != null) socket.abort();
                        stateManager.transitionState(connection, ConnectionState.FAILED, "Dhan handshake failed");
                        throw new ConnectionFailedException("Dhan handshake failed");
                    }
                    stateManager.transitionState(connection, ConnectionState.CONNECTED, "Handshake successful");
                    return null;
                }
            });
        }
    }

    @Override
    public CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason) {
        synchronized (connection) {
            long attempt = connection.beginDhanAttempt();
            WebSocket socket = connection.getSocket();
            if (socket == null || socket.isInputClosed() || socket.isOutputClosed()) {
                stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Socket already closed");
                return CompletableFuture.completedFuture(null);
            }
            try { sendDisconnectFeed(connection); }
            catch (RuntimeException unavailable) { log.debug("Dhan disconnect message unavailable"); }
            CompletableFuture<WebSocket> close;
            try { close = socket.sendClose(statusCode, "Closing"); }
            catch (RuntimeException failed) { close = CompletableFuture.failedFuture(new IllegalStateException()); }
            return close.orTimeout(closeTimeoutMillis,java.util.concurrent.TimeUnit.MILLISECONDS).handle((ignored, failed) -> {
                synchronized (connection) {
                    if (failed != null) socket.abort();
                    if (connection.dhanAttempt() == attempt)
                        stateManager.transitionState(connection, ConnectionState.DISCONNECTED, "Dhan socket closed");
                    return null;
                }
            });
        }
    }

    @Override
    public void sendSubscribe(WebSocketConnection connection, DhanSubscriptionMode mode, Collection<DhanInstrumentKey> instruments) {
        sendBatched(connection, mode.subscribeRequestCode(), instruments, "subscribe");
    }

    @Override
    public void sendUnsubscribe(WebSocketConnection connection, DhanSubscriptionMode mode, Collection<DhanInstrumentKey> instruments) {
        sendBatched(connection, mode.unsubscribeRequestCode(), instruments, "unsubscribe");
    }

    @Override
    public void sendDisconnectFeed(WebSocketConnection connection) {
        WebSocket socket = requireConnectedSocket(connection, "disconnect");
        dispatchTextSync(socket, connection, buildDisconnectMessage(), "disconnect");
    }

    /** Frames that could not be handed to the Rust sidecar and were dropped (no Java Dhan decoder exists). */
    public long unforwardedFrameCount() {
        return unforwardedFrames.get();
    }

    private void sendBatched(WebSocketConnection connection, int requestCode,
                             Collection<DhanInstrumentKey> instruments, String operation) {
        if (instruments == null || instruments.isEmpty()) return;
        WebSocket socket = requireConnectedSocket(connection, operation);
        for (String payload : buildInstrumentMessages(requestCode, instruments)) {
            log.debug("Dispatching Dhan {}", operation);
            dispatchTextSync(socket, connection, payload, operation);
        }
    }

    /**
     * Builds {@code {"RequestCode":n,"InstrumentCount":k,"InstrumentList":[{"ExchangeSegment":"NSE_EQ","SecurityId":"1333"}]}}
     * messages of at most {@link #MAX_INSTRUMENTS_PER_MESSAGE} instruments each.
     */
    static List<String> buildInstrumentMessages(int requestCode, Collection<DhanInstrumentKey> instruments) {
        List<DhanInstrumentKey> all = new ArrayList<>(instruments);
        List<String> messages = new ArrayList<>();
        for (int start = 0; start < all.size(); start += MAX_INSTRUMENTS_PER_MESSAGE) {
            List<DhanInstrumentKey> batch = all.subList(start, Math.min(all.size(), start + MAX_INSTRUMENTS_PER_MESSAGE));
            ObjectNode root = JSON.createObjectNode();
            root.put("RequestCode", requestCode);
            root.put("InstrumentCount", batch.size());
            ArrayNode list = root.putArray("InstrumentList");
            for (DhanInstrumentKey key : batch) {
                list.addObject()
                        .put("ExchangeSegment", key.segment().wireName())
                        .put("SecurityId", key.securityIdString());
            }
            messages.add(root.toString());
        }
        return messages;
    }

    static String buildDisconnectMessage() {
        return JSON.createObjectNode().put("RequestCode", DISCONNECT_FEED_REQUEST_CODE).toString();
    }

    private WebSocket requireConnectedSocket(WebSocketConnection connection, String operation) {
        if (connection == null) {
            throw new IllegalStateException("Cannot send Dhan " + operation + ": WebSocketConnection is null");
        }
        WebSocket socket = connection.getSocket();
        if (socket == null || connection.getState() != ConnectionState.CONNECTED || socket.isOutputClosed()) {
            throw new IllegalStateException(
                    "Cannot send Dhan " + operation + ": Socket [" + connection.getConnectionId() + "] is not CONNECTED");
        }
        return socket;
    }

    private void dispatchTextSync(WebSocket socket, WebSocketConnection connection, String payload, String operation) {
        try {
            socket.sendText(payload, true).get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to transmit Dhan " + operation + " frame over socket [" + connection.getConnectionId() + "]");
        }
    }
}
