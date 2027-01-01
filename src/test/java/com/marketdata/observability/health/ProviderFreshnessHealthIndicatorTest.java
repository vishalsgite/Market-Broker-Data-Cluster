package com.marketdata.observability.health;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.connectivity.provider.LiveMarketDataProvider;
import com.marketdata.connectivity.provider.LiveProviderRegistry;
import com.marketdata.connectivity.provider.ProviderCapabilities;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ProviderFreshnessHealthIndicatorTest {

    private static final long MAX_SILENCE_SECONDS = 15;

    @Test
    void reportsUpWhenEnabledProviderIsConnectedAuthenticatedAndFreshDuringSession() {
        TradingCalendarService calendarService = mock(TradingCalendarService.class);
        when(calendarService.getCurrentSessionState(MarketSegment.NSE_EQUITY))
                .thenReturn(MarketSessionState.REGULAR_TRADING);

        LiveProviderRegistry registry = new LiveProviderRegistry(
                List.of(stubProvider("kite", true, true, true, 1_000)));
        ProviderFreshnessHealthIndicator indicator = new ProviderFreshnessHealthIndicator(
                registry, calendarService, MarketSegment.NSE_EQUITY, MAX_SILENCE_SECONDS);

        Health health = indicator.health();

        assertEquals(Status.UP, health.getStatus());
        providerDetail(health, "kite", "state", "STREAMING_ACTIVE");
    }

    @Test
    void reportsDownWhenConnectionDroppedDuringSession() {
        TradingCalendarService calendarService = mock(TradingCalendarService.class);
        when(calendarService.getCurrentSessionState(MarketSegment.NSE_EQUITY))
                .thenReturn(MarketSessionState.REGULAR_TRADING);

        LiveProviderRegistry registry = new LiveProviderRegistry(
                List.of(stubProvider("dhan", true, false, false, -1)));
        ProviderFreshnessHealthIndicator indicator = new ProviderFreshnessHealthIndicator(
                registry, calendarService, MarketSegment.NSE_EQUITY, MAX_SILENCE_SECONDS);

        Health health = indicator.health();

        assertEquals(Status.DOWN, health.getStatus());
        providerDetail(health, "dhan", "state", "DISCONNECTED");
    }

    @Test
    void reportsDownWhenFeedIsStaleBeyondThresholdDuringSession() {
        TradingCalendarService calendarService = mock(TradingCalendarService.class);
        when(calendarService.getCurrentSessionState(MarketSegment.NSE_EQUITY))
                .thenReturn(MarketSessionState.REGULAR_TRADING);

        LiveProviderRegistry registry = new LiveProviderRegistry(
                List.of(stubProvider("kite", true, true, true, 60_000)));
        ProviderFreshnessHealthIndicator indicator = new ProviderFreshnessHealthIndicator(
                registry, calendarService, MarketSegment.NSE_EQUITY, MAX_SILENCE_SECONDS);

        Health health = indicator.health();

        assertEquals(Status.DOWN, health.getStatus());
        providerDetail(health, "kite", "state", "FEED_STALLED");
    }

    @Test
    void doesNotReportDownForSilenceOutsideTradingSession() {
        TradingCalendarService calendarService = mock(TradingCalendarService.class);
        when(calendarService.getCurrentSessionState(MarketSegment.NSE_EQUITY))
                .thenReturn(MarketSessionState.CLOSED);

        LiveProviderRegistry registry = new LiveProviderRegistry(
                List.of(stubProvider("kite", true, true, true, -1)));
        ProviderFreshnessHealthIndicator indicator = new ProviderFreshnessHealthIndicator(
                registry, calendarService, MarketSegment.NSE_EQUITY, MAX_SILENCE_SECONDS);

        Health health = indicator.health();

        assertEquals(Status.UP, health.getStatus());
    }

    @Test
    void missingEvidenceIsNotAClosedOrHealthySession() {
        var calendar=mock(TradingCalendarService.class);
        when(calendar.getCurrentSessionState(MarketSegment.NSE_EQUITY)).thenReturn(MarketSessionState.UNVERIFIED);
        var registry=new LiveProviderRegistry(List.of(stubProvider("kite",true,false,false,60_000),
                stubProvider("dhan",true,true,true,0)));
        var health=new ProviderFreshnessHealthIndicator(registry,calendar,MarketSegment.NSE_EQUITY,
                MAX_SILENCE_SECONDS).health();
        assertEquals(Status.UNKNOWN,health.getStatus());
        assertEquals(false,health.getDetails().containsKey("liveFeedExpected"));
        providerDetail(health,"kite","state","CALENDAR_UNVERIFIED");
        providerDetail(health,"dhan","state","CALENDAR_UNVERIFIED");
    }

    @Test
    void disabledProviderNeverCausesUnhealthyStatus() {
        TradingCalendarService calendarService = mock(TradingCalendarService.class);
        when(calendarService.getCurrentSessionState(MarketSegment.NSE_EQUITY))
                .thenReturn(MarketSessionState.REGULAR_TRADING);

        LiveProviderRegistry registry = new LiveProviderRegistry(
                List.of(stubProvider("angel_one", false, false, false, -1)));
        ProviderFreshnessHealthIndicator indicator = new ProviderFreshnessHealthIndicator(
                registry, calendarService, MarketSegment.NSE_EQUITY, MAX_SILENCE_SECONDS);

        Health health = indicator.health();

        assertEquals(Status.UP, health.getStatus());
        providerDetail(health, "angel_one", "state", "DISABLED");
    }

    @SuppressWarnings("unchecked")
    private static void providerDetail(Health health, String providerId, String key, Object expected) {
        Map<String, Object> providers = (Map<String, Object>) health.getDetails().get("providers");
        Map<String, Object> detail = (Map<String, Object>) providers.get(providerId);
        assertEquals(expected, detail.get(key));
    }

    private static LiveMarketDataProvider stubProvider(
            String id, boolean enabled, boolean connected, boolean authenticated, long millisSinceLastFrame) {
        return new LiveMarketDataProvider() {
            @Override
            public String providerId() {
                return id;
            }

            @Override
            public boolean isEnabled() {
                return enabled;
            }

            @Override
            public ProviderCapabilities capabilities() {
                return new ProviderCapabilities(id, true, false, false, Set.of(), 0, 0, 0, "stub");
            }

            @Override
            public boolean isConnected() {
                return connected;
            }

            @Override
            public boolean isAuthenticated() {
                return authenticated;
            }

            @Override
            public long millisSinceLastFrame() {
                return millisSinceLastFrame;
            }

            @Override
            public int maxRequestsPerSecond() {
                return 1;
            }

            @Override
            public int maxSubscribedInstrumentsPerConnection() {
                return 1;
            }

            @Override
            public int maxConcurrentConnections() {
                return 1;
            }
        };
    }
}
