package com.marketdata.connectivity.websocket;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.config.application.ApplicationProperties.DhanSubscriptionMode;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;

import java.util.Collection;
import java.util.concurrent.CompletableFuture;

/**
 * Client for the DhanHQ v2 Live Market Feed WebSocket.
 *
 * <p>Protocol source: https://dhanhq.co/docs/v2/live-market-feed/ (connection URL,
 * JSON subscribe/unsubscribe/disconnect requests, binary Little Endian responses) and
 * https://dhanhq.co/docs/v2/annexure/ (request codes, exchange segments, disconnect
 * reason codes). Connect URL:
 * {@code wss://api-feed.dhan.co?version=2&token=<access_token>&clientId=<client_id>&authType=2};
 * up to 5 connections per user and 5000 instruments per connection; at most 100
 * instruments per subscribe message. Dhan pings every 10s and closes the socket after
 * 40s without a pong ({@code java.net.http.WebSocket} replies to pings automatically).</p>
 */
public interface DhanWebSocketClient {

    /** Dhan's documented cap on instruments per single subscribe/unsubscribe JSON message. */
    int MAX_INSTRUMENTS_PER_MESSAGE = 100;

    CompletableFuture<Void> connect(WebSocketConnection connection, String accessToken, String clientId);

    default CompletableFuture<Void> connectManaged(WebSocketConnection connection,
            DhanAuthService.Session session, DhanAuthService auth) {
        return CompletableFuture.failedFuture(new IllegalStateException("Dhan managed transport unsupported"));
    }

    CompletableFuture<Void> disconnect(WebSocketConnection connection, int statusCode, String reason);

    /** A charged transport cannot be replaced on a local close or timeout. */
    default boolean peerClosurePending(WebSocketConnection connection) { return true; }

    default CompletableFuture<Void> awaitPeerClose(WebSocketConnection connection) {
        return CompletableFuture.failedFuture(new IllegalStateException("Dhan closure unconfirmed"));
    }

    void sendSubscribe(WebSocketConnection connection, DhanSubscriptionMode mode, Collection<DhanInstrumentKey> instruments);

    void sendUnsubscribe(WebSocketConnection connection, DhanSubscriptionMode mode, Collection<DhanInstrumentKey> instruments);

    /** Sends {@code {"RequestCode": 12}} (Disconnect Feed). */
    void sendDisconnectFeed(WebSocketConnection connection);
}
