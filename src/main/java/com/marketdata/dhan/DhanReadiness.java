package com.marketdata.dhan;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/** Configuration inspection only. Does not contact the broker, verify token expiry or grant eligibility. */
@Component
public record DhanReadiness(ApplicationProperties properties, DhanSettings settings,
                            DhanAuthService auth, LiveMarketDataProvider selector,
                            @org.springframework.beans.factory.annotation.Value("${marketdata.hybrid.enabled:false}") boolean hybrid) implements HealthIndicator {
    @Override public Health health() {
        var dhan = properties.provider().dhan();
        boolean enabled = (selector.current()==ProviderName.DHAN || hybrid) && dhan.liveFeedEnabled();
        boolean valid = true;
        try { settings.validate(dhan.maxWebsocketConnections()); }
        catch (IllegalArgumentException invalid) { valid = false; }
        boolean session = auth.hasUsableCredentials();
        boolean denied = auth.dataDenied();
        boolean supported = "wss://api-feed.dhan.co".equals(dhan.websocketUrl());
        String status = !enabled ? "DISABLED" : !supported ? "CONTRACT_UNSUPPORTED"
                : denied ? "ENTITLEMENT_DENIED" : !valid ? "MISSING_CONFIGURATION" : !session ? "MISSING_SESSION" : "READY_FOR_CONTROLLED_TEST";
        return (enabled && (denied || !valid || !session || !supported) ? Health.down() : Health.up())
                .withDetail("activation",status)
                .withDetail("roster",valid ? "CONFIGURED" : "MISSING_CONFIGURATION")
                .withDetail("contract",supported ? "V2" : "CONTRACT_UNSUPPORTED")
                .withDetail("session",dhan.managed() ? auth.state() : session ? "CONFIGURED" : "MISSING_SESSION")
                .withDetail("entitlement",denied ? "DENIED" : "UNVERIFIED")
                .withDetail("products",settings.products()).build();
    }
}
