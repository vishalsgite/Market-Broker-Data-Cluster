package com.marketdata.connectivity.dhan;

import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.ConnectionStateManager.ConnectionStateChangedEvent;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionState;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;

/**
 * Dhan-scoped wrapper around the shared {@link ConnectionStateManager} logic.
 *
 * <p>The shared bean publishes {@link ConnectionStateChangedEvent}, which existing
 * Kite-oriented listeners consume unconditionally (e.g. {@code GapRecoveryEventListener}
 * triggers Kite historical gap recovery for every active Kite subscription on any
 * reconnect). Dhan connections reuse the exact same transition logic through a private
 * delegate instance, but its events are re-published as {@link DhanConnectionStateChangedEvent}
 * so they never reach Kite listeners. Deliberately not a subclass, so it does not become
 * a second {@code ConnectionStateManager} bean candidate.</p>
 */
@Component
public class DhanConnectionStateManager {

    private final ConnectionStateManager delegate;
    private final ThreadLocal<Long> attempt = ThreadLocal.withInitial(() -> 0L);

    public DhanConnectionStateManager(ApplicationEventPublisher eventPublisher) {
        this.delegate = new ConnectionStateManager(event -> {
            if (event instanceof ConnectionStateChangedEvent changed) {
                eventPublisher.publishEvent(new DhanConnectionStateChangedEvent(changed, attempt.get()));
            } else {
                eventPublisher.publishEvent(event);
            }
        });
    }

    public void transitionState(WebSocketConnection connection, ConnectionState newState, String reason) {
        synchronized (connection) {
            long previous = attempt.get();
            attempt.set(connection.dhanAttempt());
            try { delegate.transitionState(connection, newState, reason); }
            finally { attempt.set(previous); }
        }
    }

    /** The Dhan-scoped delegate, for reuse by shared helpers such as {@code ReconnectManager}. */
    public ConnectionStateManager delegate() {
        return delegate;
    }

    public record DhanConnectionStateChangedEvent(ConnectionStateChangedEvent change, long attempt) {
        public DhanConnectionStateChangedEvent(ConnectionStateChangedEvent change) { this(change, 0); }
    }
}
