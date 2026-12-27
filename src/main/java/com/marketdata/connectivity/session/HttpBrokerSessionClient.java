package com.marketdata.connectivity.session;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.beans.factory.annotation.Autowired;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public final class HttpBrokerSessionClient implements BrokerSessionClient {
    private static final Logger log = LoggerFactory.getLogger(HttpBrokerSessionClient.class);
    private final String provider;
    private final String path;
    private final int ceiling;

    /** Returns a separate consumer with its own revisions, rejections and process claim. */
    public static HttpBrokerSessionClient dhan(ApplicationProperties.Dhan config, ObjectMapper json, Clock clock) {
        if (!config.managed()) throw new IllegalArgumentException("Dhan managed mode required");
        var settings=config.brokerSession();
        return new HttpBrokerSessionClient(settings, config.expectedAppId(), json, clock, HttpClient.newBuilder()
                .connectTimeout(settings.requestTimeout()).followRedirects(HttpClient.Redirect.NEVER).build(), "DHAN");
    }

    private final BrokerSessionProperties settings;
    private final String expectedApiKey;
    private final ObjectMapper json;
    private boolean kiteHistory;
    private final Clock clock;
    private final HttpClient http;
    private final UUID instanceId = UUID.randomUUID();
    private final AtomicReference<Rejection> rejection = new AtomicReference<>();
    private final AtomicReference<Long> pendingRecheck = new AtomicReference<>();
    private volatile Cache cache = new Cache(null, null, Instant.EPOCH, null);
    private Instant nextClaim = Instant.EPOCH;
    private int claimedSlots;

    record Scope(String owner, String provider, String account, String application) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Version(Scope scope, long revision, long generation, UUID sessionId, String state, Instant expiresAt,
                   Instant validatedAt, Instant usableUntil, boolean usable) {}

    record ConsumerView(Version session, String consumerId, int socketSlots) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Received(ConsumerView status, String apiKey, String accessToken) {
        @Override
        public String toString() {
            return "Received[redacted]";
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record SlotGrant(String consumerId, int slots, UUID instanceId) {}

    record SocketCommand(UUID instanceId) {}
    record Hint(long generation) {}
    private record Cache(ConsumerView view, Credentials credentials, Instant contactedAt, String problem) {}
    private record Rejection(long generation, Instant at) {}

    @Autowired
    HttpBrokerSessionClient(BrokerSessionProperties settings, ApplicationProperties app, ObjectMapper json, Clock clock) {
        this(settings, app.provider().kite().apiKey(), json, clock, HttpClient.newBuilder()
                .connectTimeout(settings.requestTimeout()).followRedirects(HttpClient.Redirect.NEVER).build());
        // A separately authorized REST worker has no live socket allocation.
        kiteHistory = "mbdc-history".equals(settings.consumer()) && app.historical().enabled()
                && "kite".equalsIgnoreCase(app.provider().historicalSelection())
                && app.provider().kite().historicalApiEnabled()
                && expectedApiKey != null && !expectedApiKey.isBlank();
    }

    HttpBrokerSessionClient(BrokerSessionProperties settings, String expectedApiKey, ObjectMapper json, Clock clock,
                            HttpClient http) {
        this(settings, expectedApiKey, json, clock, http, "KITE");
    }

    private HttpBrokerSessionClient(BrokerSessionProperties settings, String expectedApiKey, ObjectMapper json,
                                    Clock clock, HttpClient http, String provider) {
        this.provider = provider;
        this.path = "/internal/v1/" + provider.toLowerCase(java.util.Locale.ROOT);
        this.ceiling = provider.equals("KITE") ? 3 : 5;
        this.settings = settings;
        this.expectedApiKey = expectedApiKey;
        this.json = json;
        this.clock = clock;
        this.http = http;
    }

    @org.springframework.beans.factory.annotation.Value("${marketdata.provider.live-selection:KITE}")
    private String liveSelection = "KITE";

    @Scheduled(fixedDelayString = "${marketdata.broker-session.poll-interval:PT2S}")
    public void poll() {
        if (provider.equals("KITE") && liveSelection.equalsIgnoreCase("DHAN") && !kiteHistory) return;
        if (settings.baseUrl() == null) {
            return;
        }
        try {
            var status = get("/status", ConsumerView.class);
            if (!reconcile(status)) {
                return;
            }
            var version = status.session();
            var hint = pendingRecheck.getAndSet(null);
            if (hint != null && hint == version.generation()) {
                try {
                    send("POST", "/recheck", new Hint(hint));
                } catch (Unavailable unavailable) {
                    if (unavailable.status >= 500 || unavailable.status == 0) {
                        pendingRecheck.compareAndSet(null, hint);
                    }
                }
            }
            if (cache.credentials() == null && eligible(cache, clock.instant())) {
                var response = get("/credentials?generation=" + version.generation(), Received.class);
                if (!expectedApiKey.equals(response.apiKey()) || response.accessToken() == null
                        || !response.accessToken().matches("DHAN".equals(provider)
                            ? "[\\x21-\\x7e]{8,8192}" : "[\\x21-\\x7e]{1,2048}") || !valid(response.status())) {
                    discard("BINDING_MISMATCH");
                    return;
                }
                var returned = response.status().session();
                if (returned.generation() != version.generation() || !version.sessionId().equals(returned.sessionId())) {
                    discard("SESSION_CHANGED");
                    return;
                }
                if (reconcile(response.status()) && eligible(cache, clock.instant())) {
                    cache = new Cache(cache.view(), new Credentials(response.apiKey(), response.accessToken(),
                            returned.generation(), returned.sessionId()), cache.contactedAt(), null);
                }
            }
        } catch (Unavailable failure) {
            if (failure.status == 401 || failure.status == 403) {
                discard("BSS_ACCESS_DENIED");
            } else if (failure.status == 409) {
                discard("SESSION_CHANGED");
            } else {
                var previous = cache;
                cache = new Cache(previous.view(), previous.credentials(), previous.contactedAt(), "BSS_UNAVAILABLE");
            }
        }
    }

    private boolean reconcile(ConsumerView view) {
        if (!valid(view)) {
            discard("BINDING_MISMATCH");
            return false;
        }
        var next = view.session();
        var previous = cache;
        var old = previous.view() == null ? null : previous.view().session();
        if (old != null && (next.revision() < old.revision() || next.generation() < old.generation()
                || next.generation() == old.generation() && !java.util.Objects.equals(next.sessionId(), old.sessionId()))) {
            return false;
        }
        var observed = new Cache(view, previous.credentials(), clock.instant(), null);
        if (previous.credentials() == null || previous.credentials().generation() != next.generation()
                || !eligible(observed, clock.instant())) {
            observed = new Cache(view, null, observed.contactedAt(), null);
        }
        cache = observed;
        return true;
    }

    private boolean valid(ConsumerView view) {
        if (view == null || !settings.consumer().equals(view.consumerId()) || view.socketSlots() < 0 || view.socketSlots() > ceiling
                || "mbdc-history".equals(view.consumerId()) && view.socketSlots()!=0
                || view.session() == null || view.session().generation() < 0 || view.session().revision() < 0
                || view.session().state() == null) {
            return false;
        }
        return new Scope(settings.owner(), provider, settings.account(), settings.application()).equals(view.session().scope());
    }

    private void discard(String reason) {
        cache = new Cache(cache.view(), null, cache.contactedAt(), reason);
    }

    private boolean eligible(Cache observed, Instant now) {
        if (observed.view() == null) {
            return false;
        }
        var version = observed.view().session();
        if (!version.usable() || version.generation() < 1 || version.sessionId() == null || version.validatedAt() == null
                || version.usableUntil() == null || version.expiresAt() == null
                || !("ACTIVE".equals(version.state()) || "DEGRADED".equals(version.state()))) {
            return false;
        }
        var rejected = rejection.get();
        return (rejected == null || version.generation() > rejected.generation()
                    || version.generation() == rejected.generation() && version.validatedAt().isAfter(rejected.at()))
                && now.isBefore(version.usableUntil())
                && now.isBefore(version.expiresAt().minus(settings.expiryMargin()))
                && now.isBefore(version.validatedAt().plus(settings.maxValidationAge()))
                && now.isBefore(observed.contactedAt().plus(settings.maxOutage()));
    }

    @Override
    public Optional<Credentials> current() {
        var observed = cache;
        return eligible(observed, clock.instant()) ? Optional.ofNullable(observed.credentials()) : Optional.empty();
    }

    @Override
    public boolean isUsable(long generation) {
        var observed = cache;
        return observed.credentials() != null && observed.credentials().generation() == generation
                && eligible(observed, clock.instant());
    }

    @Override
    public void reportTokenRejection(long generation) {
        var observed = cache;
        if (observed.view() != null && generation == observed.view().session().generation()) {
            var report = new Rejection(generation, clock.instant());
            rejection.accumulateAndGet(report, (old, next) -> old != null && old.generation() > next.generation() ? old : next);
            pendingRecheck.accumulateAndGet(generation, (old, next) -> old != null && old > next ? old : next);
        }
    }

    @Override
    public Status status() {
        var observed = cache;
        var version = observed.view() == null ? null : observed.view().session();
        var now = clock.instant();
        boolean usable = observed.credentials() != null && eligible(observed, now);
        String state = observed.problem();
        if (state != null && usable) {
            state = "BSS_UNAVAILABLE_CACHED";
        } else if (state == null) {
            if (version == null) {
                state = settings.baseUrl() == null ? "BSS_NOT_CONFIGURED" : "WAITING_FOR_DISCOVERY";
            } else if (version.expiresAt() != null && !now.isBefore(version.expiresAt())) {
                state = "EXPIRED";
            } else {
                state = usable || !version.usable() ? version.state() : "WAITING_FOR_USABLE_CREDENTIALS";
            }
        }
        return new Status(state, version == null ? 0 : version.generation(), version == null ? null : version.expiresAt(), usable);
    }

    @Override
    public synchronized boolean claimSockets(int requested) {
        if (claimedSlots > 0) {
            return requested >= 1 && requested <= claimedSlots && current().isPresent()
                    && cache.view().socketSlots() == claimedSlots;
        }
        if (settings.baseUrl() == null || requested < 1 || current().isEmpty()
                || requested > cache.view().socketSlots() || clock.instant().isBefore(nextClaim)) {
            return false;
        }
        nextClaim = clock.instant().plus(settings.pollInterval());
        try {
            var grant = read(send("POST", "/socket-owner", new SocketCommand(instanceId)), SlotGrant.class);
            if (settings.consumer().equals(grant.consumerId()) && instanceId.equals(grant.instanceId())
                    && grant.slots() >= requested && grant.slots() == cache.view().socketSlots() && grant.slots() <= ceiling) {
                claimedSlots = grant.slots();
            }
        } catch (Unavailable failure) {
            return false;
        }
        return claimedSlots >= requested;
    }

    @Override
    public synchronized void releaseSockets() {
        if (claimedSlots > 0) {
            try {
                send("POST", "/socket-owner/release", new SocketCommand(instanceId));
                claimedSlots = 0;
            } catch (Unavailable unavailable) {
                // Durable ownership remains held. Operations can compare and release it after fencing this process.
                log.warn("BSS socket allocation release not confirmed for instance {} (HTTP status {})",
                        instanceId, unavailable.status);
            }
        }
    }

    private <T> T get(String path, Class<T> type) {
        return read(send("GET", path, null), type);
    }

    private <T> T read(byte[] body, Class<T> type) {
        try {
            T value = json.readerFor(type)
                    .with(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readValue(body);
            if (value != null) {
                return value;
            }
        } catch (IOException ignored) {
            // Never include response text or its parser error in logs.
        }
        throw new Unavailable(0);
    }

    private byte[] send(String method, String resource, Object body) {
        try {
            var request = HttpRequest.newBuilder(settings.baseUrl().resolve(path + resource))
                    .timeout(settings.requestTimeout()).header("Authorization", "Bearer " + settings.bearerToken())
                    .header("Accept", "application/json");
            if (body == null) {
                request.GET();
            } else {
                request.header("Content-Type", "application/json")
                        .method(method, HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(body)));
            }
            var response = http.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() >= 200 && response.statusCode() < 300) {
                return response.body();
            }
            throw new Unavailable(response.statusCode());
        } catch (IOException ignored) {
            throw new Unavailable(0);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new Unavailable(0);
        }
    }

    private static final class Unavailable extends RuntimeException {
        private final int status;

        private Unavailable(int status) {
            this.status = status;
        }
    }
}
