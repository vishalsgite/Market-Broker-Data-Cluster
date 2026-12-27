package com.marketdata.subscription.selection;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.connectivity.manager.WebSocketConnectionManagerImpl;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import com.marketdata.instrument.kite.KiteMappingAuthority;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.repository.SubscriptionRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Operator readback only. A REST snapshot cannot restore missing ticks or feed the candle stream. */
@RestController
@ConditionalOnProperty(name="marketdata.provider.kite.quote-snapshots-enabled", havingValue="true")
public class KiteQuoteSnapshotController {
    private static final ObjectMapper JSON = new ObjectMapper().enable(
            DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY,
            DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS,
            DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final LiveGatewayOwnership gateway;
    private final BrokerSessionClient sessions;
    private final SubscriptionRepository subscriptions;
    private final WebSocketConnectionManagerImpl sockets;
    private final RestrictedLiveUniverse universe;
    private final KiteMappingAuthority authority;
    private final URI endpoint;
    private final HttpClient http;
    private final Duration timeout;
    private Long lastRequest;

    public KiteQuoteSnapshotController(LiveGatewayOwnership gateway, BrokerSessionClient sessions,
            SubscriptionRepository subscriptions, WebSocketConnectionManagerImpl sockets,
            RestrictedLiveUniverse universe, KiteMappingAuthority authority, BrokerSessionProperties settings,
            @Value("${marketdata.provider.kite.quote-base-url:https://api.kite.trade}") String baseUrl) {
        this.gateway = gateway;
        this.sessions = sessions;
        this.subscriptions = subscriptions;
        this.sockets = sockets;
        this.universe = universe;
        this.authority = authority;
        endpoint = settings.kiteEndpoint(baseUrl, false);
        timeout = settings.requestTimeout();
        http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).connectTimeout(timeout).build();
    }

    public record Item(long token, KiteMappingAuthority.Binding mapping, String status, JsonNode quote) {}
    public record Snapshot(String provider, String product, long generation, Instant receivedAt,
                           boolean analyticsEligible, Map<String, Item> requested) {}
    private record Expected(long token, KiteMappingAuthority.Binding mapping,
                            WebSocketConnectionManagerImpl.LiveSocket socket) {}

    @PostMapping("/api/v1/subscriptions/kite-snapshot")
    public ResponseEntity<Snapshot> snapshot(@RequestBody List<Long> tokens) {
        if (tokens == null || tokens.isEmpty() || tokens.size() > 500
                || tokens.stream().anyMatch(token -> token == null || token <= 0)
                || tokens.stream().distinct().count() != tokens.size()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        var credentials = sessions.current().orElseThrow(KiteQuoteSnapshotController::withheld);
        var expected = approved(tokens, credentials.generation());
        var query = expected.keySet().stream().map(key -> "i=" + URLEncoder.encode(key, StandardCharsets.UTF_8))
                .collect(Collectors.joining("&"));
        var request = HttpRequest.newBuilder(endpoint.resolve("/quote?" + query)).GET().timeout(timeout)
                .header("X-Kite-Version", "3")
                .header("Authorization", "token " + credentials.apiKey() + ":" + credentials.accessToken()).build();
        reserve();
        try {
            var response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
            var received = Instant.now();
            if (!expected.equals(approved(tokens, credentials.generation()))
                    || sessions.current().filter(credentials::equals).isEmpty()) throw withheld();
            if (response.statusCode() == 429) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
            var root = JSON.readTree(response.body());
            if (response.statusCode() == 403 && "TokenException".equals(root.path("error_type").asText())) {
                sessions.reportTokenRejection(credentials.generation());
                throw withheld();
            }
            var data = root.path("data");
            if (response.statusCode() != 200 || !"success".equals(root.path("status").asText()) || !data.isObject()) {
                throw invalidResponse();
            }
            for (var names = data.fieldNames(); names.hasNext();) {
                if (!expected.containsKey(names.next())) throw invalidResponse();
            }
            var items = new LinkedHashMap<String,Item>();
            expected.forEach((key, binding) -> {
                var quote = data.get(key);
                if (quote != null && (!quote.path("instrument_token").isIntegralNumber()
                        || !quote.path("instrument_token").canConvertToLong()
                        || quote.path("instrument_token").longValue() != binding.token()
                        || !quote.path("last_price").isNumber())) throw invalidResponse();
                items.put(key, new Item(binding.token(), binding.mapping(),
                        quote == null ? "MISSING" : "PRESENT", quote));
            });
            return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                    .body(new Snapshot("KITE","REST_QUOTE",credentials.generation(), received, false, items));
        } catch (IOException exception) {
            throw invalidResponse();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw withheld();
        }
    }

    private Map<String,Expected> approved(List<Long> tokens, long generation) {
        if (!gateway.acceptsLiveWork()) throw withheld();
        var result = new LinkedHashMap<String,Expected>();
        for (long token : tokens) {
            var subscription = subscriptions.findByToken(token).orElseThrow(KiteQuoteSnapshotController::withheld);
            var socket = sockets.subscriptionSocket(subscription.allocatedConnectionId());
            var mapping = authority.live(token, false).orElseThrow(KiteQuoteSnapshotController::withheld);
            if ((subscription.status() != SubscriptionStatus.ACTIVE && subscription.status() != SubscriptionStatus.DISPATCHED)
                    || subscription.subscribedAt() == null || socket == null || socket.generation() != generation
                    || !mapping.master().equals(subscription.instrumentMasterVersion())
                    || !mapping.venue().equals(subscription.exchange())
                    || !mapping.segment().equals(subscription.segment()) || subscription.currentMode() == null) throw withheld();
            var target = new SubscriptionTarget(token, subscription.tradingSymbol(), subscription.exchange(),
                    subscription.currentMode(), subscription.priority(), subscription.sourceTag(),
                    subscription.contractIdentity(), subscription.instrumentMasterVersion(), subscription.underlying(),
                    subscription.expiry(), subscription.strike(), subscription.instrumentType(), subscription.segment(),
                    subscription.lotSize(), subscription.tickSize(), subscription.tier());
            if (universe.authorized(List.of(target), Instant.now()).isEmpty()) throw withheld();
            String key = target.exchange() + ":" + target.tradingSymbol();
            if (result.putIfAbsent(key, new Expected(token, mapping, socket)) != null) throw withheld();
        }
        return result;
    }

    // Kite documents one quote request per second. Only the live owner is allowed to send.
    private synchronized void reserve() {
        long now = System.nanoTime();
        if (lastRequest != null && now - lastRequest < Duration.ofSeconds(1).toNanos()) {
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
        }
        lastRequest = now;
    }

    private static ResponseStatusException withheld() {
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kite live subscription unavailable");
    }

    private static ResponseStatusException invalidResponse() {
        return new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Kite snapshot unavailable");
    }
}
