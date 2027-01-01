package com.marketdata.connectivity.manager;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.config.application.ApplicationProperties.DhanSubscriptionMode;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.DhanConnectionStateManager;
import com.marketdata.connectivity.dhan.DhanConnectionStateManager.DhanConnectionStateChangedEvent;
import com.marketdata.connectivity.dhan.DhanFeedDisconnect;
import com.marketdata.connectivity.dhan.DhanFeedDisconnectedEvent;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.reconnect.ReconnectManager;
import com.marketdata.connectivity.websocket.DhanWebSocketClient;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Connection lifecycle for the DhanHQ v2 Live Market Feed, modelled on
 * {@link WebSocketConnectionManagerImpl} (connect, backoff reconnect via the shared
 * {@link ReconnectManager}, subscription replay after reconnect).
 *
 * <p>Intentionally does NOT implement {@link WebSocketConnectionManager}: that interface
 * is injected by type into Kite-specific beans, and a second implementation would make
 * that injection ambiguous. Dhan connections ({@code DHAN_WS_CONN_n}) are also kept out of
 * the shared Kite {@code ConnectionRegistry}, and their state events are scoped through
 * {@link DhanConnectionStateManager}, so nothing here can affect the Kite path.</p>
 *
 * <p>Subscriptions are held in memory (allocated across up to
 * {@code max-websocket-connections} connections, at most {@code max-tokens-per-connection}
 * each - Dhan documents 5 and 5000) and replayed after every (re)connect. The
 * Dhan gateway supplies a dated, independently qualified subscription roster.</p>
 *
 * <p>Inert unless {@code marketdata.provider.dhan.live-feed-enabled=true}.</p>
 */
@Service
public class DhanWebSocketConnectionManager {

    private static final Logger log = LoggerFactory.getLogger(DhanWebSocketConnectionManager.class);
    public static final String CONNECTION_ID_PREFIX = "DHAN_WS_CONN_";

    private final DhanWebSocketClient webSocketClient;
    private final DhanConnectionStateManager stateManager;
    private final ReconnectManager reconnectManager;
    private final DhanAuthService authService;
    private final Map<ConnectionIdentifier,DhanAuthService.Session> sessions = new ConcurrentHashMap<>();
    private DhanAuthService.Identity installed;
    private final ApplicationProperties.Dhan config;
    private final Map<ConnectionIdentifier, WebSocketConnection> connections = new LinkedHashMap<>();
    private final Map<ConnectionIdentifier, Set<DhanInstrumentKey>> allocations = new ConcurrentHashMap<>();
    private final Set<ConnectionIdentifier> suspended = ConcurrentHashMap.newKeySet();
    private final Set<ConnectionIdentifier> operatorReconnects = ConcurrentHashMap.newKeySet();
    private volatile boolean shuttingDown;
    private volatile boolean retiring;
    private record Wait(long attempt, String reason) {}
    private final Map<ConnectionIdentifier,Wait> deferred = new ConcurrentHashMap<>();

    public Map<String,String> recoveryWaits() {
        var result = new LinkedHashMap<String,String>();
        deferred.forEach((id, wait) -> result.put(id.value(), wait.reason()));
        if (config.managed()) connections.forEach((id, connection) -> {
            if (connection.getState() != ConnectionState.CONNECTED
                    && connection.getState() != ConnectionState.CONNECTING
                    && webSocketClient.peerClosurePending(connection))
                result.put(id.value(), "PEER_CLOSURE_REQUIRED");
        });
        return Map.copyOf(result);
    }

    /** The existing roster cadence is the only continuation after a
     * transient gate. One wait per connection, fenced by its attempt. */
    public void resumeDeferred() {
        deferred.forEach((id, wait) -> {
            var connection = connections.get(id);
            synchronized (connection) {
                if (!deferred.remove(id, wait) || connection.dhanAttempt() != wait.attempt()
                        || shuttingDown || retiring || operatorReconnects.contains(id)) return;
                executeReconnect(connection);
            }
        });
    }
    @org.springframework.beans.factory.annotation.Autowired
    private org.springframework.context.ApplicationContext owningContext;

    /**
     * Startup defect fix (discovered during live Kite acceptance testing, Section 4
     * environment verification): with two constructors present (this one, and the
     * package-private 5-arg constructor below used only by
     * {@code DhanWebSocketConnectionManagerTest} to inject a mock {@link ReconnectManager}),
     * Spring's {@code AutowiredAnnotationBeanPostProcessor} cannot implicitly pick a single
     * candidate constructor to autowire -- with multiple constructors and none annotated,
     * it falls back to plain no-arg instantiation and fails with "No default constructor
     * found", crashing the entire application context (Dhan is NOT conditionally
     * disabled/excluded; this bean is always created regardless of
     * {@code marketdata.provider.dhan.live-feed-enabled}). {@code @Autowired} here makes
     * Spring's choice explicit and deterministic.
     */
    @org.springframework.beans.factory.annotation.Autowired
    public DhanWebSocketConnectionManager(
            DhanWebSocketClient webSocketClient,
            DhanConnectionStateManager stateManager,
            DhanAuthService authService,
            ApplicationProperties properties
    ) {
        this(webSocketClient, stateManager, new ReconnectManager(stateManager.delegate()), authService, properties);
    }

    DhanWebSocketConnectionManager(
            DhanWebSocketClient webSocketClient,
            DhanConnectionStateManager stateManager,
            ReconnectManager reconnectManager,
            DhanAuthService authService,
            ApplicationProperties properties
    ) {
        this.webSocketClient = webSocketClient;
        this.stateManager = stateManager;
        this.reconnectManager = reconnectManager;
        this.authService = authService;
        this.config = properties.provider().dhan();
        int connectionCount = config.liveFeedEnabled() ? config.maxWebsocketConnections() : 0;
        for (int i = 0; i < connectionCount; i++) {
            ConnectionIdentifier id = ConnectionIdentifier.of(CONNECTION_ID_PREFIX + i);
            connections.put(id, new WebSocketConnection(id));
            allocations.put(id, Collections.synchronizedSet(new LinkedHashSet<>()));
        }
    }

    // No shadow profile is an authorized live consumer. Reject before ApplicationReady.
    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private com.marketdata.dhan.DhanGateway gateway;

    @jakarta.annotation.PostConstruct
    void requireAuthoritativeRoute() {
        if (isLiveFeedEnabled() && gateway == null)
            throw new IllegalStateException("Dhan live acquisition requires a qualified authoritative consumer");
    }

    public boolean isLiveFeedEnabled() {
        return config.liveFeedEnabled();
    }

    public DhanSubscriptionMode subscriptionMode() {
        return DhanSubscriptionMode.parse(config.subscriptionMode());
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        if (!isLiveFeedEnabled()) {
            log.info("Dhan live feed disabled (marketdata.provider.dhan.live-feed-enabled=false); not connecting.");
            return;
        }
        if (gateway != null) gateway.start(this);
        else startConnections();
    }

    public CompletableFuture<Void> startConnections() {
        if (gateway!=null) gateway.requireSubscription(List.of());
        if (!isLiveFeedEnabled()) {
            return CompletableFuture.completedFuture(null);
        }
        var credential = authService.current().filter(s -> !s.clientId().isBlank());
        if (credential.isEmpty()) {
            log.error("CANNOT START DHAN WEBSOCKET CONNECTIONS: no validated Dhan session.");
            connections.values().forEach(conn ->
                    stateManager.transitionState(conn, ConnectionState.SUSPENDED, "No usable Dhan credentials"));
            return gateway == null ? CompletableFuture.completedFuture(null)
                    : CompletableFuture.failedFuture(new IllegalStateException("Dhan session unavailable"));
        }
        var session=credential.get();
        if (session.managed() && !session.identity().equals(installed)) {
            suspended.clear();
            installed=session.identity();
        }
        List<CompletableFuture<Void>> futures = connections.values().stream()
                .map(conn -> connectConnection(conn,session))
                .toList();
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
    }

    public List<WebSocketConnection> getConnections() {
        return List.copyOf(connections.values());
    }

    public Optional<WebSocketConnection> getConnection(ConnectionIdentifier id) {
        return id == null ? Optional.empty() : Optional.ofNullable(connections.get(id));
    }

    public Optional<WebSocketConnection> getPrimaryConnection() {
        return connections.values().stream().findFirst();
    }

    /** Instruments currently allocated to {@code id} (snapshot). */
    public Set<DhanInstrumentKey> allocatedInstruments(ConnectionIdentifier id) {
        Set<DhanInstrumentKey> set = allocations.get(id);
        if (set == null) {
            return Set.of();
        }
        synchronized (set) {
            return Set.copyOf(set);
        }
    }

    /**
     * Allocates the instruments to connections with spare capacity and sends the subscribe
     * request on every allocated connection that is currently CONNECTED (the rest are sent
     * on connect/replay).
     *
     * @throws IllegalStateException if the configured connection/instrument capacity is exhausted
     */
    public synchronized void subscribe(Collection<DhanInstrumentKey> instruments) {
        if (gateway!=null) gateway.requireSubscription(instruments);
        Map<ConnectionIdentifier, List<DhanInstrumentKey>> newlyAllocated = new LinkedHashMap<>();
        List<DhanInstrumentKey> pending = new LinkedHashSet<>(instruments).stream().filter(key -> !isAllocated(key)).toList();
        long freeCapacity = allocations.values().stream()
                .mapToLong(set -> config.maxTokensPerConnection() - set.size())
                .sum();
        if (pending.size() > freeCapacity) {
            throw new IllegalStateException("Dhan subscription capacity exhausted: " + pending.size()
                    + " new instruments requested, " + freeCapacity + " free (" + connections.size()
                    + " connections x " + config.maxTokensPerConnection() + " instruments)");
        }
        for (DhanInstrumentKey key : pending) {
            ConnectionIdentifier target = connections.keySet().stream()
                    .filter(id -> allocations.get(id).size() < config.maxTokensPerConnection())
                    .findFirst()
                    .orElseThrow();
            allocations.get(target).add(key);
            newlyAllocated.computeIfAbsent(target, ignored -> new ArrayList<>()).add(key);
        }
        newlyAllocated.forEach((id, keys) -> {
            WebSocketConnection connection = connections.get(id);
            synchronized (connection) {
                if (dispatchable(connection)) dispatch(connection,keys,true);
            }
        });
    }

    public synchronized void unsubscribe(Collection<DhanInstrumentKey> instruments) {
        for (Map.Entry<ConnectionIdentifier, Set<DhanInstrumentKey>> entry : allocations.entrySet()) {
            List<DhanInstrumentKey> removed = instruments.stream().filter(entry.getValue()::remove).toList();
            WebSocketConnection connection = connections.get(entry.getKey());
            synchronized (connection) {
                if (!removed.isEmpty() && dispatchable(connection))
                    dispatch(connection,removed,false);
            }
        }
    }

    private void dispatch(WebSocketConnection connection, Collection<DhanInstrumentKey> keys, boolean subscribe) {
        if (subscribe && gateway!=null) gateway.requireSubscription(keys);
        // An index has no traded book. Keep its ticker subscription distinct from FULL.
        if (gateway == null || subscriptionMode() == DhanSubscriptionMode.TICKER) {
            send(connection,keys,subscriptionMode(),subscribe);
            return;
        }
        var parts = keys.stream().collect(java.util.stream.Collectors.partitioningBy(
                k -> k.segment() == com.marketdata.connectivity.dhan.DhanExchangeSegment.IDX_I));
        send(connection,parts.get(true),DhanSubscriptionMode.TICKER,subscribe);
        send(connection,parts.get(false),subscriptionMode(),subscribe);
    }

    private void send(WebSocketConnection connection, Collection<DhanInstrumentKey> keys,
                      DhanSubscriptionMode mode, boolean subscribe) {
        if (keys.isEmpty()) return;
        if (subscribe) webSocketClient.sendSubscribe(connection,mode,keys);
        else webSocketClient.sendUnsubscribe(connection,mode,keys);
    }

    private boolean dispatchable(WebSocketConnection connection) {
        return !shuttingDown && !authService.dataDenied() && (!config.managed() || authService.active(sessions.get(connection.getConnectionId())))
                && !operatorReconnects.contains(connection.getConnectionId())
                && !suspended.contains(connection.getConnectionId()) && connection.getState() == ConnectionState.CONNECTED;
    }

    private boolean isAllocated(DhanInstrumentKey key) {
        return allocations.values().stream().anyMatch(set -> set.contains(key));
    }

    @EventListener
    public void onConnectionStateChanged(DhanConnectionStateChangedEvent event) {
        ConnectionIdentifier id = event.change().connectionId();
        WebSocketConnection connection = connections.get(id);
        ConnectionState newState = event.change().newState();
        if (connection == null || shuttingDown || retiring || operatorReconnects.contains(id)
                || (newState != ConnectionState.DISCONNECTED && newState != ConnectionState.FAILED)) {
            return;
        }
        synchronized (connection) {
            if (shuttingDown || retiring || operatorReconnects.contains(id) || event.attempt() != connection.dhanAttempt()) return;
            if (suspended.contains(id) || authService.dataDenied()) {
                stateManager.transitionState(connection, ConnectionState.SUSPENDED,
                        "Dhan Feed Disconnect reason is not retryable; operator action required");
                return;
            }
            long authority = connection.dhanAttempt();
            reconnectManager.scheduleReconnect(connection, candidate -> {
                synchronized (candidate) {
                    if (candidate.dhanAttempt() == authority && !operatorReconnects.contains(id))
                        executeReconnect(candidate);
                }
            });
        }
    }

    @EventListener
    public void onFeedDisconnected(DhanFeedDisconnectedEvent event) {
        if (!connections.containsKey(event.connectionId())) {
            return;
        }
        var connection = connections.get(event.connectionId());
        synchronized (connection) {
            if (shuttingDown || event.attempt() != connection.dhanAttempt()) return;
            var session = sessions.get(event.connectionId());
            if (config.managed() && !authService.active(session)) return;
            int reason = event.reasonCode();
            if (DhanFeedDisconnect.isEntitlementDenial(reason)) {
                if (session != null) authService.denyData(session);
            } else if (DhanFeedDisconnect.isAuthenticationFailure(reason)) {
                if (session!=null) authService.reject(session,reason);
                else if (!config.managed()) authService.current().ifPresent(s -> authService.reject(s,reason));
            }
            if (DhanFeedDisconnect.isNonRetryable(reason)) {
                suspended.add(event.connectionId());
                log.error("Dhan connection [{}] will not auto-reconnect: Feed Disconnect reason {} ({})",
                        event.connectionId(), reason, DhanFeedDisconnect.describe(reason));
            }
        }
    }

    private void executeReconnect(WebSocketConnection connection) {
        var credential = authService.current().filter(s -> !s.clientId().isBlank());
        if (shuttingDown || retiring) return;
        if (authService.dataDenied() || suspended.contains(connection.getConnectionId())) {
            log.error("Dhan reconnect aborted on [{}]: credentials unusable or connection suspended", connection.getConnectionId());
            stateManager.transitionState(connection, ConnectionState.SUSPENDED, "Dhan credentials unusable");
            return;
        }
        if (credential.isEmpty()) {
            deferred.put(connection.getConnectionId(), new Wait(connection.dhanAttempt(), "AWAITING_SESSION"));
            return;
        }
        connectConnection(connection, credential.get());
    }

    private CompletableFuture<Void> connectConnection(WebSocketConnection connection, DhanAuthService.Session session) {
        // A handshake failure transitions the connection to FAILED inside the client, and
        // onConnectionStateChanged schedules the reconnect from that event - so this method
        // deliberately does not schedule a second one.
        synchronized (connection) {
            var id = connection.getConnectionId();
            if (shuttingDown || retiring || authService.dataDenied() || suspended.contains(id))
                return CompletableFuture.failedFuture(new IllegalStateException("Dhan transport suspended"));
            if (connection.getState() == ConnectionState.CONNECTED || connection.getState() == ConnectionState.CONNECTING)
                return CompletableFuture.failedFuture(new IllegalStateException("Dhan transport already active"));
            if (gateway != null && !gateway.canConnect()
                    || session.managed() && (gateway == null || !gateway.authorized(session)))
                return defer(connection, "AWAITING_GATEWAY");
            if (session.managed() && webSocketClient.peerClosurePending(connection))
                return defer(connection, "PEER_CLOSURE_REQUIRED");
            deferred.remove(id);
            sessions.put(id,session);
            CompletableFuture<Void> result;
            try {
                result = session.managed() ? webSocketClient.connectManaged(connection,session,authService)
                        : webSocketClient.connect(connection,session.token(),session.clientId());
            } catch (IllegalStateException unavailable) {
                return defer(connection, "RESERVATION_UNAVAILABLE");
            }
            long attempt = connection.dhanAttempt();
            return result.thenRun(() -> {
                synchronized (connection) {
                    if (shuttingDown || retiring || attempt != connection.dhanAttempt()
                            || gateway != null && (!dispatchable(connection) || connection.getSocket() == null
                            || !gateway.canConnect() || session.managed() && !gateway.authorized(session)))
                        throw new IllegalStateException("Dhan handshake superseded");
                    replaySubscriptions(id);
                    if (gateway != null) gateway.refreshSnapshots();
                }
            }).exceptionally(failure -> {
                log.warn("Dhan connection attempt or subscription restore failed [{}] attempt={}", id, attempt);
                if (gateway == null) return null; // Standalone legacy caller without a live route.
                synchronized (connection) {
                    if (connection.dhanAttempt() == attempt && !shuttingDown && !retiring) {
                        gateway.interrupted();
                        if (connection.getState() == ConnectionState.CONNECTED) {
                            // An ambiguous subscribe requires retirement. Never turn
                            // a local abort into evidence of peer closure.
                            webSocketClient.disconnect(connection, 1000, "Subscription unconfirmed");
                        } else if (session.managed() && !gateway.authorized(session)) {
                            defer(connection, "AWAITING_GATEWAY");
                        }
                    }
                }
                throw new IllegalStateException("Dhan connection or subscription unconfirmed");
            });
        }
    }

    private CompletableFuture<Void> defer(WebSocketConnection connection, String reason) {
        deferred.put(connection.getConnectionId(), new Wait(connection.dhanAttempt(), reason));
        return CompletableFuture.failedFuture(new IllegalStateException(reason));
    }

    public void replaySubscriptions(ConnectionIdentifier id) {
        WebSocketConnection connection = connections.get(id);
        Set<DhanInstrumentKey> keys = allocatedInstruments(id);
        if (connection == null || keys.isEmpty()) {
            return;
        }
        synchronized (connection) {
            if (shuttingDown || authService.dataDenied() || operatorReconnects.contains(id) || suspended.contains(id)
                    || config.managed() && !authService.active(sessions.get(id))) return;
            if (connection.getSocket() == null || connection.getState() != ConnectionState.CONNECTED) {
                log.warn("Cannot replay Dhan subscriptions on [{}]: socket is not CONNECTED", id);
                return;
            }
            log.info("REPLAYING {} Dhan subscriptions on [{}]", keys.size(), id);
            dispatch(connection,keys,true);
        }
    }

    public CompletableFuture<Void> forceReconnect(ConnectionIdentifier id) {
        if (authService.dataDenied())
            return CompletableFuture.failedFuture(new IllegalStateException("Dhan Data API entitlement denied"));
        WebSocketConnection connection = getConnection(id).orElseThrow();
        var credential = authService.current().filter(s -> !s.clientId().isBlank());
        if (credential.isEmpty()) {
            return CompletableFuture.failedFuture(new IllegalStateException("No usable Dhan credentials for reconnect"));
        }
        synchronized (connection) {
            if (shuttingDown || !operatorReconnects.add(id))
                return CompletableFuture.failedFuture(new IllegalStateException("Dhan reconnect unavailable"));
            suspended.remove(id);
            if (gateway != null) gateway.interrupted();
            var closing = webSocketClient.disconnect(connection, 1000, "Operator forced reconnect");
            if (config.managed()) closing = closing.thenCompose(ignored -> webSocketClient.awaitPeerClose(connection));
            long attempt = connection.dhanAttempt();
            return closing.handle((ignored,failure) -> {
                synchronized (connection) {
                    operatorReconnects.remove(id);
                    if (failure != null || shuttingDown || attempt != connection.dhanAttempt())
                        return CompletableFuture.<Void>failedFuture(new IllegalStateException("Reconnect superseded"));
                    return connectConnection(connection, credential.get());
                }
            }).thenCompose(result -> result);
        }
    }

    /** Invalidate listener attempts before installing a new security master. */
    public synchronized void clearRoster() {
        retiring = true;
        try {
            for (var connection : connections.values()) {
                if (connection.getSocket() != null || connection.dhanAttempt() > 0)
                    webSocketClient.disconnect(connection, 1000, "Roster replacement").join();
            }
        } finally {
            deferred.clear();
            sessions.clear();
            allocations.values().forEach(Set::clear);
            retiring = false;
        }
    }

    // Disconnect while the state listeners still exist. Publishing a transition during
    // singleton destruction can otherwise interrupt retirement before the next socket.
    @EventListener
    public void onContextClose(org.springframework.context.event.ContextClosedEvent event) {
        if (event.getApplicationContext() == owningContext) stopAllConnections();
    }

    @PreDestroy
    public void stopAllConnections() {
        synchronized (this) {
            if (shuttingDown) return;
            shuttingDown = true;
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (WebSocketConnection connection : connections.values()) {
            futures.add(webSocketClient.disconnect(connection, 1000, "Application shutdown")
                    .exceptionally(ex -> null));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
    }
}
