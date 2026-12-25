package com.marketdata.config.application;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.Valid;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties(prefix = "marketdata")
public record ApplicationProperties(
        @Valid @NotNull Provider provider,
        @NotNull Ingestion ingestion,
        @NotNull Buffer buffer,
        @NotNull Health health,
        @NotNull Historical historical
) {
    @AssertTrue(message = "Dhan historical provider selection requires an enabled, fully configured Dhan adapter")
    public boolean isDhanHistoricalConfigurationValid() {
        boolean selected = provider != null && "dhan".equalsIgnoreCase(provider.historicalSelection());
        Dhan dhan = provider == null ? null : provider.dhan();
        if (!selected && (dhan == null || !dhan.enabled())) {
            return true;
        }
        if (!selected || dhan == null || !dhan.enabled()
                || !dhan.configured()
                || dhan.timestampUnit() == null || dhan.timestampUnit().isBlank()
                || dhan.timestampEpoch() == null || dhan.timestampEpoch().isBlank()
                || dhan.intradayEndBoundary() == null || dhan.intradayEndBoundary().isBlank()
                || dhan.requestTimezone() == null || dhan.requestTimezone().isBlank()
                || dhan.maxRequestsPerSecond() < 1 || dhan.maxRequestsPerSecond() > 5) {
            return false;
        }
        try {
            TimestampUnit.valueOf(dhan.timestampUnit().trim().toUpperCase(java.util.Locale.ROOT));
            TimestampEpoch.valueOf(dhan.timestampEpoch().trim().toUpperCase(java.util.Locale.ROOT));
            IntradayEndBoundary.valueOf(dhan.intradayEndBoundary().trim().toUpperCase(java.util.Locale.ROOT));
            java.time.ZoneId.of(dhan.requestTimezone());
            return true;
        } catch (RuntimeException invalidSetting) {
            return false;
        }
    }

    @AssertTrue(message = "Dhan live feed requires credentials, client-id, websocket-url, 1-5 connections, "
            + "1-5000 tokens per connection and a TICKER/QUOTE/FULL subscription-mode")
    public boolean isDhanLiveFeedConfigurationValid() {
        Dhan dhan = provider == null ? null : provider.dhan();
        if (dhan == null || !dhan.liveFeedEnabled()) {
            return true;
        }
        if (!dhan.configured()
                || dhan.clientId() == null || dhan.clientId().isBlank()
                || dhan.clientId().chars().anyMatch(Character::isWhitespace)
                || dhan.websocketUrl() == null || dhan.websocketUrl().isBlank()
                || dhan.maxWebsocketConnections() < 1 || dhan.maxWebsocketConnections() > 5
                || dhan.maxTokensPerConnection() < 1 || dhan.maxTokensPerConnection() > 5000
                || dhan.subscriptionMode() == null || dhan.subscriptionMode().isBlank()) {
            return false;
        }
        try {
            DhanSubscriptionMode.parse(dhan.subscriptionMode());
            java.net.URI.create(dhan.websocketUrl().trim());
            return true;
        } catch (RuntimeException invalidSetting) {
            return false;
        }
    }

    @AssertTrue(message = "Angel One live feed requires api-key, client-code, pin, a base32 totp-secret, "
            + "api-base-url, websocket-url, 1-3 connections, 1-1000 tokens per connection and an "
            + "LTP/QUOTE/SNAP_QUOTE subscription-mode")
    public boolean isAngelOneLiveFeedConfigurationValid() {
        AngelOne angelOne = provider == null ? null : provider.angelOne();
        if (angelOne == null || !angelOne.liveFeedEnabled()) {
            return true;
        }
        if (isBlankOrHasWhitespace(angelOne.apiKey())
                || isBlankOrHasWhitespace(angelOne.clientCode())
                || isBlankOrHasWhitespace(angelOne.pin())
                || angelOne.totpSecret() == null || angelOne.totpSecret().isBlank()
                || angelOne.apiBaseUrl() == null || angelOne.apiBaseUrl().isBlank()
                || angelOne.websocketUrl() == null || angelOne.websocketUrl().isBlank()
                || angelOne.maxWebsocketConnections() < 1 || angelOne.maxWebsocketConnections() > 3
                || angelOne.maxTokensPerConnection() < 1 || angelOne.maxTokensPerConnection() > 1000
                || angelOne.subscriptionMode() == null || angelOne.subscriptionMode().isBlank()) {
            return false;
        }
        try {
            AngelOneSubscriptionMode.parse(angelOne.subscriptionMode());
            java.net.URI.create(angelOne.websocketUrl().trim());
            java.net.URI.create(angelOne.apiBaseUrl().trim());
            return angelOne.totpSecret().replaceAll("[\\s=-]", "")
                    .matches("(?i)^[A-Z2-7]+$");
        } catch (RuntimeException invalidSetting) {
            return false;
        }
    }

    private static boolean isBlankOrHasWhitespace(String value) {
        return value == null || value.isBlank() || value.chars().anyMatch(Character::isWhitespace);
    }

    public record Provider(
            @NotBlank @Pattern(regexp = "^(?i:kite|dhan)$") String historicalSelection,
            @Valid @NotNull Kite kite,
            @Valid @NotNull Dhan dhan,
            @Valid AngelOne angelOne,
            @org.springframework.boot.context.properties.bind.DefaultValue("KITE")
            @Pattern(regexp = "^(?i:kite|dhan)$") String liveSelection
    ) {
        /** An absent {@code angel-one} section binds as a disabled Angel One provider. */
        @org.springframework.boot.context.properties.bind.ConstructorBinding
        public Provider {
            if (angelOne == null) {
                angelOne = AngelOne.disabled();
            }
        }

        public Provider(String historicalSelection, Kite kite, Dhan dhan, AngelOne angelOne) {
            this(historicalSelection,kite,dhan,angelOne,"KITE");
        }

        @AssertTrue(message = "Kite selection requires a configured api-key")
        public boolean isKiteIdentityConfigured() {
            return "DHAN".equalsIgnoreCase(liveSelection) && dhan != null && dhan.liveFeedEnabled()
                    || kite != null && kite.apiKey() != null && !kite.apiKey().isBlank();
        }

        /** Convenience for callers that predate the Angel One integration: Angel One disabled. */
        public Provider(String historicalSelection, Kite kite, Dhan dhan) {
            this(historicalSelection, kite, dhan, AngelOne.disabled());
        }
    }

    /**
     * Angel One SmartAPI live feed (WebSocket Streaming 2.0). The session JWT and feed
     * token are NOT configured: they are obtained at runtime from the documented
     * loginByPassword API (client code + PIN + TOTP) and expire at midnight IST.
     */
    public record AngelOne(
            boolean liveFeedEnabled,
            String apiKey,
            String clientCode,
            String pin,
            /** Base32 TOTP secret shown when enabling Angel One's external-authenticator TOTP. */
            String totpSecret,
            String apiBaseUrl,
            String websocketUrl,
            // Official docs: up to 3 concurrent WebSocket connections per client code and a
            // 1000 token-subscription quota per WebSocket session.
            @Min(0) @Max(3) int maxWebsocketConnections,
            @Min(0) @Max(1000) int maxTokensPerConnection,
            String subscriptionMode,
            String instrumentsUrl,
            String clientLocalIp,
            String clientPublicIp,
            String macAddress
    ) {
        public static AngelOne disabled() {
            return new AngelOne(false, "", "", "", "", "", "", 0, 0, "", "", "", "", "");
        }
    }

    /** Angel One WebSocket Streaming 2.0 documented subscription modes (DEPTH, mode 4, is SDK-only and unsupported). */
    public enum AngelOneSubscriptionMode {
        LTP(1), QUOTE(2), SNAP_QUOTE(3);

        private final int code;

        AngelOneSubscriptionMode(int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }

        public static AngelOneSubscriptionMode parse(String value) {
            return valueOf(value.trim().toUpperCase(java.util.Locale.ROOT));
        }
    }

    public enum TimestampUnit { SECOND, MILLISECOND }
    public enum TimestampEpoch { UNIX_1970, EPOCH_1980 }
    public enum IntradayEndBoundary { INCLUSIVE, EXCLUSIVE }

    public record Dhan(
            boolean enabled,
            String accessToken,
            String timestampUnit,
            String timestampEpoch,
            String intradayEndBoundary,
            String requestTimezone,
            @Min(0) @Max(5) int maxRequestsPerSecond,
            // Live Market Feed (https://dhanhq.co/docs/v2/live-market-feed/). Independent of
            // `enabled`, which gates the historical adapter and its provider selection.
            boolean liveFeedEnabled,
            String clientId,
            String websocketUrl,
            @Min(0) @Max(5) int maxWebsocketConnections,
            @Min(0) @Max(5000) int maxTokensPerConnection,
            String subscriptionMode,
            String instrumentsUrl,
            // mandate section 10: Dhan's rolling-option historical endpoint (ATM-relative
            // strike series, not an exact-contract). Independent off-by-default flag since this
            // integration cannot be credential-verified against live Dhan docs in this
            // environment; see DhanRollingOptionClient's class javadoc.
            boolean rollingOptionEnabled,
            @org.springframework.boot.context.properties.bind.DefaultValue("STATIC") DhanSessionMode sessionMode,
            String expectedAppId, com.marketdata.connectivity.session.BrokerSessionProperties brokerSession
    ) {
        @org.springframework.boot.context.properties.bind.ConstructorBinding
        public Dhan {
            if (sessionMode == null) sessionMode = DhanSessionMode.STATIC;
            if (sessionMode == DhanSessionMode.BSS) {
                if (accessToken != null && !accessToken.isBlank() || brokerSession == null || brokerSession.baseUrl()==null
                        || !brokerSession.account().equals(clientId) || !clientId.matches("[0-9]{1,32}")
                        || expectedAppId == null || !expectedAppId.matches("[A-Za-z0-9_-]{1,100}")
                        || !java.util.Set.of("mbdc","mbdc-history").contains(brokerSession.consumer())
                        || liveFeedEnabled && (!"mbdc".equals(brokerSession.consumer())
                            || !"wss://api-feed.dhan.co".equals(websocketUrl)))
                    throw new IllegalArgumentException("Dhan managed binding missing, conflicting or unauthorized");
            } else if (brokerSession != null && (brokerSession.baseUrl()!=null
                    || brokerSession.bearerToken()!=null && !brokerSession.bearerToken().isBlank())) {
                throw new IllegalArgumentException("Dhan BSS settings require managed mode");
            }
        }

        public Dhan(boolean enabled, String accessToken, String timestampUnit, String timestampEpoch,
                    String intradayEndBoundary, String requestTimezone, int maxRequestsPerSecond,
                    boolean liveFeedEnabled, String clientId, String websocketUrl, int maxWebsocketConnections,
                    int maxTokensPerConnection, String subscriptionMode, String instrumentsUrl, boolean rollingOptionEnabled) {
            this(enabled, accessToken, timestampUnit, timestampEpoch, intradayEndBoundary, requestTimezone,
                    maxRequestsPerSecond, liveFeedEnabled, clientId, websocketUrl, maxWebsocketConnections,
                    maxTokensPerConnection, subscriptionMode, instrumentsUrl, rollingOptionEnabled,
                    DhanSessionMode.STATIC, null, null);
        }

        public boolean managed() { return sessionMode == DhanSessionMode.BSS; }
        boolean configured() { return managed() || !isBlankOrHasWhitespace(accessToken); }
        @Override public String toString() { return "Dhan[sessionMode=" + sessionMode + "]"; }
    }

    public enum DhanSessionMode { STATIC, BSS }

    /** Dhan live-feed subscription modes and their subscribe/unsubscribe request codes (annexure). */
    public enum DhanSubscriptionMode {
        TICKER(15, 16), QUOTE(17, 18), FULL(21, 22);

        private final int subscribeRequestCode;
        private final int unsubscribeRequestCode;

        DhanSubscriptionMode(int subscribeRequestCode, int unsubscribeRequestCode) {
            this.subscribeRequestCode = subscribeRequestCode;
            this.unsubscribeRequestCode = unsubscribeRequestCode;
        }

        public int subscribeRequestCode() {
            return subscribeRequestCode;
        }

        public int unsubscribeRequestCode() {
            return unsubscribeRequestCode;
        }

        public static DhanSubscriptionMode parse(String value) {
            return valueOf(value.trim().toUpperCase(java.util.Locale.ROOT));
        }
    }

    public record Kite(
            @Pattern(regexp = "^[^\\s'\"]*$", message = "must not contain whitespace or quote characters")
            String apiKey,
            @Min(1) @Max(3) int maxWebsocketConnections,
            @Min(100) @Max(3000) int maxTokensPerConnection,
            boolean historicalApiEnabled,
            @Min(1) @Max(10) int historicalMaxRequestsPerSecond
    ) {}

    public record Ingestion(
            @Min(1) int workerThreads,
            @Min(1024) int ringBufferSize,
            @NotNull Duration idleTimeout,
            @NotNull Duration heartbeatInterval,
            @Min(16) int laneQueueCapacity,
            Duration laneSubmitTimeout
    ) {
        public Ingestion {
            if (laneQueueCapacity <= 0) {
                laneQueueCapacity = 4096;
            }
            if (laneSubmitTimeout == null) {
                laneSubmitTimeout = Duration.ofMillis(50);
            }
        }
    }

    public record Buffer(
            @Min(500) int batchFlushSize,
            @NotNull Duration flushInterval
    ) {}

    public record Health(
            @NotNull Duration staleTickThreshold,
            @NotNull Duration reconnectBackoffMin,
            @NotNull Duration reconnectBackoffMax,
            // 0 (or absent/unset) means unlimited consecutive reconnect attempts, preserving the
            // pre-Phase-1 behaviour exactly unless an operator explicitly opts into a cap.
            int reconnectMaxAttempts
    ) {}

    public record Historical(
            boolean enabled,
            @NotBlank String defaultInterval,
            @NotNull Underlying underlying,
            @NotNull Options options,
            @NotNull Futures futures,
            @NotNull Backfill backfill
    ) {}

    public record Underlying(boolean enabled) {}

    public record Options(
            boolean enabled,
            @NotNull java.util.List<String> underlyings
    ) {}

    public record Futures(boolean enabled) {}

    public record Backfill(
            @Min(1) @Max(100) int batchSize,
            @Min(1) @Max(10) int maxConcurrentRequests,
            @Min(0) @Max(10) int retryAttempts,
            @Min(1) @Max(100) int maxChunkDays
    ) {}
}
