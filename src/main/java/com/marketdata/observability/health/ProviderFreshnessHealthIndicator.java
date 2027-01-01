package com.marketdata.observability.health;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.connectivity.provider.LiveMarketDataProvider;
import com.marketdata.connectivity.provider.LiveProviderRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.actuate.health.Status;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Per-provider, market-session-aware freshness health indicator.
 *
 * <p>Unlike {@link WebSocketLivenessHealthIndicator} (a single Kite-only connection
 * liveness gauge), this indicator iterates every bean registered in
 * {@link LiveProviderRegistry} and reports connectivity, authentication and tick
 * freshness independently per provider id (e.g. {@code kite}, {@code dhan},
 * {@code angel_one}). This closes two gaps found during the Phase 3 operational
 * reliability review:</p>
 * <ul>
 *   <li>Dhan and Angel One connection drops were previously invisible to actuator
 *       health, because only {@code WebSocketConnectionManagerImpl} (Kite) updated
 *       {@link WebSocketLivenessHealthIndicator};</li>
 *   <li>a provider going silent outside its trading session (when no ticks are
 *       expected at all) must not be reported as unhealthy — this indicator checks
 *       {@link TradingCalendarService#getCurrentSessionState(MarketSegment)} before
 *       applying the freshness threshold.</li>
 * </ul>
 *
 * <p>Disabled providers ({@link LiveMarketDataProvider#isEnabled()} {@code == false})
 * are reported for visibility but never cause this indicator to go {@link Status#DOWN}:
 * a disabled provider is expected to be disconnected.</p>
 */
@Component
public class ProviderFreshnessHealthIndicator implements HealthIndicator, SubsystemHealthIndicator {

    private final LiveProviderRegistry providerRegistry;
    private final TradingCalendarService tradingCalendarService;
    private final MarketSegment freshnessSegment;
    private final Duration maxSilenceDuration;

    public ProviderFreshnessHealthIndicator(
            LiveProviderRegistry providerRegistry,
            TradingCalendarService tradingCalendarService,
            @Value("${marketdata.health.provider-freshness-segment:NSE_EQUITY}") MarketSegment freshnessSegment,
            @Value("${marketdata.health.provider-freshness-max-silence-seconds:15}") long maxSilenceSeconds
    ) {
        this.providerRegistry = providerRegistry;
        this.tradingCalendarService = tradingCalendarService;
        this.freshnessSegment = freshnessSegment;
        this.maxSilenceDuration = Duration.ofSeconds(maxSilenceSeconds);
    }

    @Override
    public String getSubsystemName() {
        return "provider-freshness";
    }

    @Override
    public Health health() {
        return checkHealth();
    }

    @Override
    public Health checkHealth() {
        MarketSessionState sessionState = tradingCalendarService.getCurrentSessionState(freshnessSegment);
        boolean liveFeedExpected = sessionState.isLiveFeedAllowed();

        boolean anyUnhealthy = false;
        boolean anyUnverified = false;
        Map<String, Object> perProvider = new LinkedHashMap<>();

        for (LiveMarketDataProvider provider : providerRegistry.all()) {
            Map<String, Object> detail = new LinkedHashMap<>();
            detail.put("enabled", provider.isEnabled());
            if (!provider.isEnabled()) {
                detail.put("state", "DISABLED");
                perProvider.put(provider.providerId(), detail);
                continue;
            }

            boolean connected = provider.isConnected();
            boolean authenticated = provider.isAuthenticated();
            long silenceMs = provider.millisSinceLastFrame();
            detail.put("connected", connected);
            detail.put("authenticated", authenticated);
            detail.put("millisSinceLastFrame", silenceMs);
            detail.put("marketSessionState", sessionState.name());

            if (sessionState == MarketSessionState.UNVERIFIED) {
                // Neither connectivity nor silence establishes a market closure.
                anyUnverified = true;
                detail.put("state", "CALENDAR_UNVERIFIED");
                perProvider.put(provider.providerId(), detail);
                continue;
            }

            if (!liveFeedExpected) {
                // No ticks are expected outside the trading session: never fail on
                // staleness/connectivity alone here, only report observed state.
                detail.put("state", connected ? "CONNECTED_OUTSIDE_SESSION" : "DISCONNECTED_OUTSIDE_SESSION");
                perProvider.put(provider.providerId(), detail);
                continue;
            }

            if (!connected) {
                detail.put("state", "DISCONNECTED");
                anyUnhealthy = true;
            } else if (!authenticated) {
                detail.put("state", "NOT_AUTHENTICATED");
                anyUnhealthy = true;
            } else if (silenceMs < 0) {
                detail.put("state", "NO_DATA_RECEIVED");
                anyUnhealthy = true;
            } else if (silenceMs > maxSilenceDuration.toMillis()) {
                detail.put("state", "FEED_STALLED");
                anyUnhealthy = true;
            } else {
                detail.put("state", "STREAMING_ACTIVE");
            }
            perProvider.put(provider.providerId(), detail);
        }

        Health.Builder builder = anyUnhealthy ? Health.down() : anyUnverified ? Health.unknown() : Health.up();
        if (sessionState != MarketSessionState.UNVERIFIED) builder.withDetail("liveFeedExpected", liveFeedExpected);
        builder.withDetail("marketSessionState", sessionState.name()).withDetail("providers", perProvider);
        return builder.build();
    }
}
