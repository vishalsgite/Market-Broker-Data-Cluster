package com.marketdata.connectivity.reconnect;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

@Component
public class ReconnectManager {

    private static final Logger log = LoggerFactory.getLogger(ReconnectManager.class);

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
            Thread.ofVirtual().name("WS-Reconnect-Scheduler").factory()
    );

    private final ConnectionStateManager stateManager;
    private final ReconnectPolicy policy;

    /**
     * Used by components that construct their own {@code ReconnectManager} directly (Dhan,
     * AngelOne) rather than relying on Spring injection, preserving their existing unlimited
     * attempts / fixed 500ms-10s backoff behaviour unchanged.
     */
    public ReconnectManager(ConnectionStateManager stateManager) {
        this(stateManager, ReconnectPolicy.defaultPolicy());
    }

    /** Spring-selected constructor for the Kite connection manager: policy is configured via
     *  {@code marketdata.health.reconnect-backoff-min/max/max-attempts}. */
    @Autowired
    public ReconnectManager(ConnectionStateManager stateManager, ApplicationProperties properties) {
        this(stateManager, policyFrom(properties));
    }

    private ReconnectManager(ConnectionStateManager stateManager, ReconnectPolicy policy) {
        this.stateManager = stateManager;
        this.policy = policy;
    }

    private static ReconnectPolicy policyFrom(ApplicationProperties properties) {
        ApplicationProperties.Health health = properties.health();
        int configuredMaxAttempts = health.reconnectMaxAttempts();
        int maxAttempts = configuredMaxAttempts <= 0 ? Integer.MAX_VALUE : configuredMaxAttempts;
        return new ReconnectPolicy(health.reconnectBackoffMin(), health.reconnectBackoffMax(), maxAttempts);
    }

    public void scheduleReconnect(
            WebSocketConnection connection,
            Consumer<WebSocketConnection> reconnectAction
    ) {
        // A single connect-failure can transition state (e.g. CONNECTING -> FAILED) which fires a
        // ConnectionStateChangedEvent that schedules a reconnect, while the caller that observed the
        // same failure (e.g. WebSocketConnectionManagerImpl's own exceptionally() handler) may also
        // call scheduleReconnect directly. A plain "is state already RECONNECTING?" check is not
        // safe against genuinely concurrent callers (both could observe the old state before either
        // transitions it), so this claims the right to schedule atomically via a CAS flag on the
        // connection itself: only the thread that successfully flips reconnectPending from false to
        // true proceeds; everyone else is treated as a duplicate and skipped.
        if (!connection.tryMarkReconnectPending()) {
            log.debug("Reconnect already scheduled/pending for [{}]; ignoring duplicate request",
                    connection.getConnectionId());
            return;
        }

        long attempt = connection.incrementConsecutiveReconnectFailures();
        connection.incrementReconnectCount();

        if (attempt > policy.maxAttempts()) {
            log.error("RECONNECT ATTEMPTS EXHAUSTED for [{}] after {} consecutive failures (limit {}). " +
                            "Suspending automatic reconnection; manual intervention (e.g. operator-triggered " +
                            "force-reconnect or a fresh authenticated session) is required to resume.",
                    connection.getConnectionId(), attempt, policy.maxAttempts());
            stateManager.transitionState(
                    connection,
                    ConnectionState.SUSPENDED,
                    "Reconnect attempts exhausted after " + attempt + " consecutive failures"
            );
            // No timer was scheduled, so the pending-claim must be released now, otherwise a later
            // manual/auth-triggered reconnect attempt would be permanently blocked by this guard.
            connection.clearReconnectPending();
            return;
        }

        Duration backoff = policy.computeBackoff(attempt);

        stateManager.transitionState(
                connection,
                ConnectionState.RECONNECTING,
                String.format("Scheduled attempt #%d in %dms", attempt, backoff.toMillis())
        );

        log.warn("SCHEDULING RECONNECT [{}]: Attempt #{} after backoff {}ms",
                connection.getConnectionId(), attempt, backoff.toMillis());

        long authority = connection.dhanAttempt();
        scheduler.schedule(() -> {
            // Release the claim before invoking the action: if the action itself fails again
            // synchronously (triggering another scheduleReconnect call through the normal
            // state-change event path), that genuinely new failure must be able to proceed.
            synchronized (connection) {
                if (connection.dhanAttempt() != authority) return;
                connection.clearReconnectPending();
            }
            try {
                reconnectAction.accept(connection);
            } catch (Exception e) {
                log.error("Execution of reconnect action failed for [{}]", connection.getConnectionId(), e);
            }
        }, backoff.toMillis(), TimeUnit.MILLISECONDS);
    }
}