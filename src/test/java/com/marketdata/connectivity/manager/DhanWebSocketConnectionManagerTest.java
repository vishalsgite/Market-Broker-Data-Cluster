package com.marketdata.connectivity.manager;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.config.application.ApplicationProperties.DhanSubscriptionMode;
import com.marketdata.connectivity.connection.ConnectionStateManager.ConnectionStateChangedEvent;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.DhanConnectionStateManager;
import com.marketdata.connectivity.dhan.DhanConnectionStateManager.DhanConnectionStateChangedEvent;
import com.marketdata.connectivity.dhan.DhanExchangeSegment;
import com.marketdata.connectivity.dhan.DhanFeedDisconnectedEvent;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.reconnect.ReconnectManager;
import com.marketdata.connectivity.websocket.DhanWebSocketClient;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import java.net.http.WebSocket;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class DhanWebSocketConnectionManagerTest {

    private final DhanWebSocketClient client = mock(DhanWebSocketClient.class);
    private final DhanConnectionStateManager stateManager = mock(DhanConnectionStateManager.class);
    private final ReconnectManager reconnectManager = mock(ReconnectManager.class);
    private final DhanAuthService authService = mock(DhanAuthService.class);

    private DhanWebSocketConnectionManager manager(int connections, int tokensPerConnection) {
        return new DhanWebSocketConnectionManager(client, stateManager, reconnectManager, authService,
                DhanTestProperties.with(DhanTestProperties.liveDhan("token", "1000000001", connections,
                        tokensPerConnection, "FULL")));
    }

    private static List<DhanInstrumentKey> keys(int count) {
        return IntStream.range(0, count)
                .mapToObj(i -> new DhanInstrumentKey(DhanExchangeSegment.NSE_EQ, 1000 + i))
                .toList();
    }

    private static DhanConnectionStateChangedEvent stateEvent(ConnectionIdentifier id, ConnectionState state) {
        return new DhanConnectionStateChangedEvent(
                new ConnectionStateChangedEvent(id, ConnectionState.CONNECTED, state, Instant.now()));
    }

    @Test
    void createsNoConnectionsWhenLiveFeedDisabled() {
        DhanWebSocketConnectionManager manager = new DhanWebSocketConnectionManager(client, stateManager,
                reconnectManager, authService, HistoricalTestProperties.create());

        assertTrue(manager.getConnections().isEmpty());
        assertTrue(manager.getPrimaryConnection().isEmpty());
        manager.onApplicationReady();
        verifyNoInteractions(client);
    }

    @Test
    void unauthorizedSecondProviderFailsBeforeTransportOrAuthentication() {
        var unassigned=manager(1,10);
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,unassigned::requireAuthoritativeRoute);
        org.mockito.Mockito.verifyNoInteractions(client,authService,reconnectManager);
    }

    @Test
    void createsConfiguredNumberOfDhanScopedConnections() {
        DhanWebSocketConnectionManager manager = manager(3, 10);

        assertEquals(List.of("DHAN_WS_CONN_0", "DHAN_WS_CONN_1", "DHAN_WS_CONN_2"),
                manager.getConnections().stream().map(c -> c.getConnectionId().value()).toList());
        assertEquals(DhanSubscriptionMode.FULL, manager.subscriptionMode());
    }

    @Test
    void startSuspendsConnectionsWhenCredentialsAreUnusable() {
        when(authService.current()).thenReturn(Optional.empty());
        DhanWebSocketConnectionManager manager = manager(2, 10);

        manager.startConnections().join();

        verify(client, never()).connect(any(), any(), any());
        verify(stateManager, times(2)).transitionState(any(), eq(ConnectionState.SUSPENDED), anyString());
    }

    @Test
    void startConnectsEveryConnectionWithStaticCredentials() {
        var session=new DhanAuthService.Session("1000000001",null,null,0,"token");
        when(authService.current()).thenReturn(Optional.of(session));
        when(client.connect(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        DhanWebSocketConnectionManager manager = manager(2, 10);

        manager.startConnections().join();

        verify(client, times(2)).connect(any(), eq("token"), eq("1000000001"));
    }

    @Test
    void subscribeAllocatesFirstFitAcrossConnectionsAndSendsOnlyOnConnectedOnes() {
        DhanWebSocketConnectionManager manager = manager(2, 3);
        WebSocketConnection first = manager.getConnections().get(0);
        first.setState(ConnectionState.CONNECTED);
        List<DhanInstrumentKey> keys = keys(5);

        manager.subscribe(keys);

        assertEquals(3, manager.allocatedInstruments(first.getConnectionId()).size());
        assertEquals(2, manager.allocatedInstruments(manager.getConnections().get(1).getConnectionId()).size());
        verify(client).sendSubscribe(eq(first), eq(DhanSubscriptionMode.FULL), eq(keys.subList(0, 3)));
        verify(client, never()).sendSubscribe(eq(manager.getConnections().get(1)), any(), any());
    }

    @Test
    void subscribeIsIdempotentAndRejectsRequestsBeyondCapacity() {
        DhanWebSocketConnectionManager manager = manager(1, 3);
        manager.subscribe(keys(2));
        manager.subscribe(keys(3));

        assertEquals(3, manager.allocatedInstruments(manager.getConnections().getFirst().getConnectionId()).size());
        IllegalStateException error = assertThrows(IllegalStateException.class, () -> manager.subscribe(keys(4)));
        assertTrue(error.getMessage().contains("capacity exhausted"));
        assertEquals(3, manager.allocatedInstruments(manager.getConnections().getFirst().getConnectionId()).size());
    }

    @Test
    void unsubscribeReleasesCapacityAndSendsOnConnectedConnection() {
        DhanWebSocketConnectionManager manager = manager(1, 3);
        WebSocketConnection connection = manager.getConnections().getFirst();
        manager.subscribe(keys(3));
        connection.setState(ConnectionState.CONNECTED);

        manager.unsubscribe(keys(1));

        assertEquals(2, manager.allocatedInstruments(connection.getConnectionId()).size());
        verify(client).sendUnsubscribe(eq(connection), eq(DhanSubscriptionMode.FULL), eq(keys(1)));
    }

    @Test
    void disconnectSchedulesReconnectForDhanConnection() {
        DhanWebSocketConnectionManager manager = manager(1, 10);
        WebSocketConnection connection = manager.getConnections().getFirst();

        manager.onConnectionStateChanged(stateEvent(connection.getConnectionId(), ConnectionState.DISCONNECTED));

        verify(reconnectManager).scheduleReconnect(eq(connection), any());
    }

    @Test
    void ignoresStateEventsForUnknownConnectionsAndNonFailureStates() {
        DhanWebSocketConnectionManager manager = manager(1, 10);

        manager.onConnectionStateChanged(stateEvent(ConnectionIdentifier.of("WS_CONN_0"), ConnectionState.FAILED));
        manager.onConnectionStateChanged(stateEvent(manager.getConnections().getFirst().getConnectionId(),
                ConnectionState.CONNECTED));

        verifyNoInteractions(reconnectManager);
    }

    @Test
    @SuppressWarnings("unchecked")
    void aDeferredRetryResumesExactlyOnceForTheSameAuthority() {
        var manager = manager(1, 10);
        var gateway = mock(com.marketdata.dhan.DhanGateway.class);
        org.springframework.test.util.ReflectionTestUtils.setField(manager, "gateway", gateway);
        var session = new DhanAuthService.Session("1000000001", null, null, 0, "fixture");
        when(authService.current()).thenReturn(Optional.of(session));
        var connection = manager.getPrimaryConnection().orElseThrow();
        var id = connection.getConnectionId();
        manager.subscribe(keys(1));
        manager.onConnectionStateChanged(stateEvent(id, ConnectionState.DISCONNECTED));
        var retry = org.mockito.ArgumentCaptor.forClass(java.util.function.Consumer.class);
        verify(reconnectManager).scheduleReconnect(eq(connection),retry.capture());
        retry.getValue().accept(connection);
        manager.resumeDeferred();
        verifyNoInteractions(client);
        assertEquals("AWAITING_GATEWAY",manager.recoveryWaits().get(id.value()));
        when(gateway.canConnect()).thenReturn(true);
        when(client.connect(eq(connection),any(),any())).thenAnswer(call -> {
            connection.beginDhanAttempt();
            connection.setSocket(mock(WebSocket.class));
            connection.setState(ConnectionState.CONNECTED);
            return CompletableFuture.completedFuture(null);
        });
        manager.resumeDeferred();
        manager.resumeDeferred();
        retry.getValue().accept(connection);
        verify(client).connect(eq(connection),any(),any());
        verify(client).sendSubscribe(eq(connection),eq(DhanSubscriptionMode.FULL),any());
        assertTrue(manager.recoveryWaits().isEmpty());
    }

    @Test
    void gatewayCannotReportSuccessForAnUnavailableAttempt() {
        var manager=manager(1,10);
        var gateway=mock(com.marketdata.dhan.DhanGateway.class);
        org.springframework.test.util.ReflectionTestUtils.setField(manager, "gateway", gateway);
        var session=new DhanAuthService.Session("1000000001",null,null,0,"fixture");
        when(authService.current()).thenReturn(Optional.of(session));
        assertTrue(manager.startConnections().isCompletedExceptionally());
        when(authService.dataDenied()).thenReturn(true);
        when(gateway.canConnect()).thenReturn(true);
        manager.resumeDeferred();
        verifyNoInteractions(client);
    }

    @Test
    void nonRetryableFeedDisconnectSuspendsInsteadOfReconnecting() {
        DhanWebSocketConnectionManager manager = manager(1, 10);
        WebSocketConnection connection = manager.getConnections().getFirst();

        manager.onFeedDisconnected(new DhanFeedDisconnectedEvent(connection.getConnectionId(), 805));
        manager.onConnectionStateChanged(stateEvent(connection.getConnectionId(), ConnectionState.DISCONNECTED));

        verify(reconnectManager, never()).scheduleReconnect(any(), any());
        verify(stateManager).transitionState(eq(connection), eq(ConnectionState.SUSPENDED), anyString());
        verify(authService, never()).reject(any(),anyInt());
    }

    @Test
    void authenticationFeedDisconnectMarksStaticTokenRejected() {
        var session=new DhanAuthService.Session("fixture",null,null,0,"fixture");
        when(authService.current()).thenReturn(Optional.of(session));
        DhanWebSocketConnectionManager manager = manager(1, 10);

        manager.onFeedDisconnected(new DhanFeedDisconnectedEvent(
                manager.getConnections().getFirst().getConnectionId(), 807));

        verify(authService).reject(session,807);
    }

    @Test
    void retryableFeedDisconnectStillReconnects() {
        DhanWebSocketConnectionManager manager = manager(1, 10);
        WebSocketConnection connection = manager.getConnections().getFirst();

        manager.onFeedDisconnected(new DhanFeedDisconnectedEvent(connection.getConnectionId(), 800));
        manager.onConnectionStateChanged(stateEvent(connection.getConnectionId(), ConnectionState.FAILED));

        verify(reconnectManager).scheduleReconnect(eq(connection), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void replayResubscribesAllAllocatedInstrumentsOnceConnected() {
        DhanWebSocketConnectionManager manager = manager(1, 10);
        WebSocketConnection connection = manager.getConnections().getFirst();
        manager.subscribe(keys(4));

        manager.replaySubscriptions(connection.getConnectionId());
        verify(client, never()).sendSubscribe(any(), any(), any());

        connection.setSocket(mock(WebSocket.class));
        connection.setState(ConnectionState.CONNECTED);
        manager.replaySubscriptions(connection.getConnectionId());

        var captor = org.mockito.ArgumentCaptor.forClass(Collection.class);
        verify(client).sendSubscribe(eq(connection), eq(DhanSubscriptionMode.FULL), captor.capture());
        assertEquals(4, captor.getValue().size());
    }
    @Test void forcedReplacementFencesAttemptAndCredentialEvent() {
        var config=DhanTestProperties.with(DhanTestProperties.liveDhan("test","1000000001",1,10,"FULL"));
        var http=mock(java.net.http.HttpClient.class);
        var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
        when(http.newWebSocketBuilder()).thenReturn(builder);
        var listeners=new java.util.ArrayList<WebSocket.Listener>();
        var futures=new java.util.ArrayList<CompletableFuture<WebSocket>>();
        when(builder.buildAsync(any(),any())).thenAnswer(call->{
            listeners.add(call.getArgument(1));
            var pending=new CompletableFuture<WebSocket>();
            futures.add(pending);
            return pending;
        });
        var session=new DhanAuthService.Session("fixture",null,null,0,"fixture");
        when(authService.current()).thenReturn(Optional.of(session));
        var target=new java.util.concurrent.atomic.AtomicReference<DhanWebSocketConnectionManager>();
        org.springframework.context.ApplicationEventPublisher events=e->{
            if(e instanceof DhanFeedDisconnectedEvent disconnect)target.get().onFeedDisconnected(disconnect);
            if(e instanceof DhanConnectionStateChangedEvent change)target.get().onConnectionStateChanged(change);
        };
        var state=new DhanConnectionStateManager(events);
        var wire=new com.marketdata.connectivity.websocket.JavaNetDhanWebSocketClient(http,
                mock(com.marketdata.connectivity.heartbeat.HeartbeatMonitor.class),state,null,events,null,config);
        var manager=new DhanWebSocketConnectionManager(wire,state,reconnectManager,authService,config);
        target.set(manager);
        assertThrows(IllegalStateException.class,manager::requireAuthoritativeRoute);
        var conn=manager.getPrimaryConnection().orElseThrow();
        var id=conn.getConnectionId();
        var first=manager.startConnections();
        long expired=conn.dhanAttempt();
        var forced=manager.forceReconnect(id);
        var current=mock(WebSocket.class);
        listeners.get(1).onOpen(current);
        futures.get(1).complete(current);
        forced.join();
        var stale=mock(WebSocket.class);
        listeners.getFirst().onOpen(stale);
        futures.getFirst().complete(stale);
        first.join();
        manager.onFeedDisconnected(new DhanFeedDisconnectedEvent(id,807,expired));
        assertSame(current,conn.getSocket());
        assertEquals(ConnectionState.CONNECTED,conn.getState());
        byte[] invalid={50,0,0,2,0,0,0,0,39,3};
        var l=listeners.get(1);
        l.onBinary(current,java.nio.ByteBuffer.wrap(invalid),true);
        verify(authService,never()).reject(any(),anyInt());
        invalid[1]=10;
        l.onBinary(current,java.nio.ByteBuffer.wrap(invalid),true);
        verify(authService).reject(session,807);
        l.onClose(current,1000,"test");
        assertEquals(ConnectionState.SUSPENDED,conn.getState());
        verifyNoInteractions(reconnectManager);
    }

    @Test void handshakeDoesNotExposeOriginalThrowable() {
        var config=DhanTestProperties.with(DhanTestProperties.liveDhan("test","1000000001",1,10,"FULL"));
        var http=mock(java.net.http.HttpClient.class);
        var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
        when(http.newWebSocketBuilder()).thenReturn(builder);
        String secret=java.util.UUID.randomUUID().toString();
        when(builder.buildAsync(any(),any())).thenReturn(CompletableFuture.failedFuture(new RuntimeException(secret)));
        var wire=new com.marketdata.connectivity.websocket.JavaNetDhanWebSocketClient(http,
                mock(com.marketdata.connectivity.heartbeat.HeartbeatMonitor.class),new DhanConnectionStateManager(e->{}),
                null,e->{},null,config);
        var result=wire.connect(new WebSocketConnection(ConnectionIdentifier.of("test")),secret,secret);
        Throwable ex=assertThrows(java.util.concurrent.CompletionException.class,result::join);
        while(ex!=null){assertFalse(ex.toString().contains(secret));ex=ex.getCause();}
    }

    @Test
    void shutdownRetiresSecondPeerWhenFirstTransportFailedBeforeClose() throws Exception {
        try (var peer = new com.marketdata.fixture.LoopbackWs();
             var http = java.net.http.HttpClient.newBuilder().proxy(java.net.http.HttpClient.Builder.NO_PROXY).build();
             var context = new org.springframework.context.annotation.AnnotationConfigApplicationContext()) {
            var props = DhanTestProperties.with(DhanTestProperties.liveDhan("fixture", "1000000001", 2, 5, "FULL"));
            var changes = new DhanConnectionStateManager(context);
            var transport = new com.marketdata.connectivity.websocket.JavaNetDhanWebSocketClient(
                    http, null, changes, null, context, null, props);
            context.getBeanFactory().registerSingleton("dhanGateway", mock(com.marketdata.dhan.DhanGateway.class));
            context.registerBean(DhanWebSocketConnectionManager.class,
                    () -> new DhanWebSocketConnectionManager(transport, changes, reconnectManager, authService, props));
            context.refresh();
            var sockets = context.getBean(DhanWebSocketConnectionManager.class).getConnections();
            var early = sockets.getFirst();
            early.setState(ConnectionState.FAILED);
            var last = sockets.getLast();
            var socket = http.newWebSocketBuilder().buildAsync(peer.uri(), new WebSocket.Listener() {})
                    .get(10, java.util.concurrent.TimeUnit.SECONDS);
            try {
                last.setSocket(socket);
                last.setState(ConnectionState.CONNECTED);
                try (var child = new org.springframework.context.support.GenericApplicationContext(context)) {
                    child.refresh();
                }
                assertFalse(socket.isOutputClosed(), "Child reader shutdown must leave gateway sockets alone");
                context.close();
                assertTrue(socket.isOutputClosed(), "The second connection must receive a close attempt");
                peer.awaitClosed();
                assertEquals(List.of("{\"RequestCode\":12}"), peer.messages());
                assertEquals(ConnectionState.DISCONNECTED, last.getState());
                assertEquals(1, early.dhanAttempt());
                assertEquals(1, last.dhanAttempt());
                verifyNoInteractions(reconnectManager);
            } finally {
                socket.abort();
            }
        }
    }
}
