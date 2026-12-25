package com.marketdata.historical.dhan;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.config.application.ApplicationProperties;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("dhanHistoricalProvider")
public class DhanHistoricalProviderHealthIndicator implements HealthIndicator {
    private final ApplicationProperties properties;
    private final DhanAuthService auth;

    public DhanHistoricalProviderHealthIndicator(ApplicationProperties properties) {
        this(properties,null);
    }

    @org.springframework.beans.factory.annotation.Autowired
    public DhanHistoricalProviderHealthIndicator(ApplicationProperties properties,
                                                DhanAuthService auth) {
        this.properties = properties;
        this.auth = auth;
    }

    @Override
    public Health health() {
        boolean selected = "dhan".equalsIgnoreCase(properties.provider().historicalSelection());
        var config = properties.provider().dhan();
        if (!selected || !config.enabled()) {
            return Health.up().withDetail("state", "disabled").withDetail("externalCheck", false).build();
        }
        boolean configured = properties.isDhanHistoricalConfigurationValid();
        if (!configured) {
            return Health.outOfService().withDetail("state", "misconfigured")
                    .withDetail("externalCheck", false).build();
        }
        if (auth != null && auth.dataDenied()) {
            return Health.outOfService().withDetail("state","entitlement-denied")
                    .withDetail("externalCheck",false).build();
        }
        if (config.managed() && (auth == null || !auth.hasUsableCredentials())) {
            return Health.outOfService().withDetail("state","missing-session")
                    .withDetail("externalCheck",false).build();
        }
        return Health.up().withDetail("state", "configured")
                .withDetail("externalCheck", false).build();
    }
}
