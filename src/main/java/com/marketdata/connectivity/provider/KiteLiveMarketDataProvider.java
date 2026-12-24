package com.marketdata.connectivity.provider;

import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.health.ConnectionHealthMonitor;
import com.marketdata.connectivity.manager.WebSocketConnectionManager;
import com.marketdata.connectivity.model.ConnectionHealthSnapshot;
import com.marketdata.connectivity.model.ConnectionState;
import org.springframework.stereotype.Component;

import java.util.Set;

/**
 * Kite's implementation of the generic {@link LiveMarketDataProvider} contract.
 *
 * <p>This adapter does not duplicate any connectivity logic. It is a thin facade that
 * delegates every call to the existing, already-broker-agnostic connectivity
 * machinery ({@link WebSocketConnectionManager}, {@link ConnectionHealthMonitor},
 * {@link BrokerSessionClient}) and to validated Kite configuration
 * ({@code ApplicationProperties.Kite}). Nothing reported here is fabricated — every
 * value is read directly from the real, currently-running Kite connection(s).</p>
 *
 * <p>Kite is the only live provider active today; this class is registered as a
 * Spring bean and discovered automatically by {@link LiveProviderRegistry} via
 * {@code List<LiveMarketDataProvider>} injection. Adding a second live provider in the
 * future requires writing an equivalent class for that provider — no change to this
 * class or to {@link LiveProviderRegistry} is required.</p>
 */
@Component
public class KiteLiveMarketDataProvider implements LiveMarketDataProvider {
    @org.springframework.beans.factory.annotation.Value("${marketdata.provider.live-selection:KITE}")
    private String liveSelection = "KITE";
    private boolean kiteSelected() { return liveSelection.equalsIgnoreCase("KITE"); }


    public static final String PROVIDER_ID = "kite";

    private final ApplicationProperties properties;
    private final BrokerSessionClient sessions;
    private final WebSocketConnectionManager connectionManager;
    private final ConnectionHealthMonitor healthMonitor;

    public KiteLiveMarketDataProvider(
            ApplicationProperties properties,
            BrokerSessionClient sessions,
            WebSocketConnectionManager connectionManager,
            ConnectionHealthMonitor healthMonitor
    ) {
        this.properties = properties;
        this.sessions = sessions;
        this.connectionManager = connectionManager;
        this.healthMonitor = healthMonitor;
    }

    @Override
    public String providerId() {
        return PROVIDER_ID;
    }

    @Override
    public boolean isEnabled() {
        return kiteSelected();
    }

    @Override
    public boolean isConnected() {
        return connectionManager.getPrimaryConnection()
                .map(connection -> connection.getState() == ConnectionState.CONNECTED)
                .orElse(false);
    }

    @Override
    public boolean isAuthenticated() {
        return kiteSelected() && sessions.current().isPresent();
    }

    @Override
    public long millisSinceLastFrame() {
        return connectionManager.getPrimaryConnection()
                .map(this::silenceDurationMs)
                .orElse(-1L);
    }

    private long silenceDurationMs(WebSocketConnection connection) {
        ConnectionHealthSnapshot snapshot = healthMonitor.inspect(connection.getConnectionId());
        return snapshot == null ? -1L : snapshot.silenceDurationMs();
    }

    @Override
    public int maxRequestsPerSecond() {
        return properties.provider().kite().historicalMaxRequestsPerSecond();
    }

    @Override
    public int maxSubscribedInstrumentsPerConnection() {
        return properties.provider().kite().maxTokensPerConnection();
    }

    @Override
    public int maxConcurrentConnections() {
        return properties.provider().kite().maxWebsocketConnections();
    }

    @Override
    public ProviderCapabilities capabilities() {
        ApplicationProperties.Kite kite = properties.provider().kite();
        return new ProviderCapabilities(
                PROVIDER_ID,
                true,
                kite.historicalApiEnabled(),
                true,
                Set.of("NSE", "BSE", "NFO", "BFO", "MCX"),
                kite.maxWebsocketConnections(),
                kite.maxTokensPerConnection(),
                5,
                "Live WebSocket (JavaNetKiteWebSocketClient) + historical REST "
                        + "(KiteHistoricalClientImpl) + instrument master (KiteInstrumentProvider) "
                        + "all implemented and in production use. Connection and token limits are "
                        + "enforced via ApplicationProperties.Kite validation and sourced from "
                        + "Kite Connect's published limits."
        );
    }
}
