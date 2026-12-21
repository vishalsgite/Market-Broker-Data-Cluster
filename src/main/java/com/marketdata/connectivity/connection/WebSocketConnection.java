package com.marketdata.connectivity.connection;

import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;

import java.net.http.WebSocket;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class WebSocketConnection {

    // Dhan authority is changed and consumed under this connection's monitor.
    private long dhanAttempt;

    public synchronized long beginDhanAttempt() {
        clearReconnectPending();
        return ++dhanAttempt;
    }

    public synchronized long dhanAttempt() { return dhanAttempt; }

    private final ConnectionIdentifier connectionId;
    private final AtomicReference<WebSocket> activeWebSocket = new AtomicReference<>();
    private final AtomicReference<ConnectionState> currentState = new AtomicReference<>(ConnectionState.DISCONNECTED);
    private final AtomicReference<Instant> connectedAt = new AtomicReference<>();
    private final AtomicReference<Instant> lastActivityAt = new AtomicReference<>(Instant.now());

    private final AtomicLong totalFramesReceived = new AtomicLong(0);
    private final AtomicLong totalBytesReceived = new AtomicLong(0);
    private final AtomicLong reconnectCount = new AtomicLong(0);
    // Resets to 0 whenever this connection reaches CONNECTED (see setState below), so
    // ReconnectPolicy.maxAttempts bounds *consecutive* failures since the last healthy
    // connection, not a lifetime total that would eventually and incorrectly permanently
    // suspend a long-lived connection that has simply recovered from many transient blips.
    private final AtomicLong consecutiveReconnectFailures = new AtomicLong(0);
    // CAS guard used by ReconnectManager to atomically claim "a reconnect is pending for this
    // connection", closing the TOCTOU race where two genuinely concurrent callers could both
    // observe a non-RECONNECTING state and each schedule their own reconnect timer.
    private final AtomicBoolean reconnectPending = new AtomicBoolean(false);

    public WebSocketConnection(ConnectionIdentifier connectionId) {
        this.connectionId = connectionId;
    }

    public ConnectionIdentifier getConnectionId() {
        return connectionId;
    }

    public ConnectionState getState() {
        return currentState.get();
    }

    public void setState(ConnectionState newState) {
        this.currentState.set(newState);
        if (newState == ConnectionState.CONNECTED) {
            this.connectedAt.set(Instant.now());
            recordActivity();
            consecutiveReconnectFailures.set(0);
        } else if (newState == ConnectionState.DISCONNECTED || newState == ConnectionState.FAILED) {
            this.activeWebSocket.set(null);
        }
    }

    public WebSocket getSocket() {
        return activeWebSocket.get();
    }

    public void setSocket(WebSocket webSocket) {
        this.activeWebSocket.set(webSocket);
    }

    public void recordFrame(int byteCount) {
        totalFramesReceived.incrementAndGet();
        totalBytesReceived.addAndGet(byteCount);
        recordActivity();
    }

    public void recordActivity() {
        lastActivityAt.set(Instant.now());
    }

    public void incrementReconnectCount() {
        reconnectCount.incrementAndGet();
    }

    public Instant getLastActivityAt() {
        return lastActivityAt.get();
    }

    public Instant getConnectedAt() {
        return connectedAt.get();
    }

    public long getTotalFramesReceived() {
        return totalFramesReceived.get();
    }

    public long getTotalBytesReceived() {
        return totalBytesReceived.get();
    }

    public long getReconnectCount() {
        return reconnectCount.get();
    }

    /**
     * @return the number of consecutive failures since the last time this connection reached
     *         CONNECTED (incrementing, resettable), used by {@code ReconnectManager} to enforce
     *         {@code ReconnectPolicy.maxAttempts} without permanently suspending a connection
     *         that has already recovered.
     */
    public long incrementConsecutiveReconnectFailures() {
        return consecutiveReconnectFailures.incrementAndGet();
    }

    public long getConsecutiveReconnectFailures() {
        return consecutiveReconnectFailures.get();
    }

    /**
     * Atomically claims the right to schedule a reconnect for this connection.
     *
     * @return {@code true} if the caller successfully claimed it (no reconnect was already
     *         pending), {@code false} if another caller already has a reconnect pending and this
     *         request must be treated as a duplicate.
     */
    public boolean tryMarkReconnectPending() {
        return reconnectPending.compareAndSet(false, true);
    }

    /** Releases the pending-reconnect claim so a subsequent genuine failure can schedule again. */
    public void clearReconnectPending() {
        reconnectPending.set(false);
    }
}