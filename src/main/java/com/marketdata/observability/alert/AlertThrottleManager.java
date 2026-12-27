package com.marketdata.observability.alert;

import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class AlertThrottleManager {

    private final Clock clock;
    private final Duration alertWindow;
    private final ConcurrentHashMap<String, Instant> alertTimestampCache = new ConcurrentHashMap<>();

    public AlertThrottleManager(Clock clock) {
        this.clock = clock;
        this.alertWindow = Duration.ofSeconds(60); // 60 seconds debounce window per alertCode
    }

    public synchronized boolean shouldDispatch(String alertCode) {
        Instant now = clock.instant();
        Instant lastSent = alertTimestampCache.get(alertCode);

        if (lastSent == null || Duration.between(lastSent, now).compareTo(alertWindow) > 0) {
            alertTimestampCache.put(alertCode, now);
            return true;
        }

        return false;
    }
}