package com.marketdata.persistence.writer;

import com.marketdata.observability.metrics.PathTiming;
import static com.marketdata.observability.metrics.PathTiming.Step.*;
import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Phase 4: latest-quote-per-instrument cache (L1 in-memory + L2 Redis), keyed by canonical
 * instrument id when the Phase 1 mapping is resolvable, falling back to the raw provider
 * token otherwise (same best-effort-with-fallback discipline as the Phase 3 Kafka
 * partitioning decision -- a mapping-cache miss must never block or drop a quote update).
 *
 * <p><b>Out-of-order protection:</b> an incoming update is rejected (never overwrites either
 * cache tier) when its {@link QuoteSnapshot#lastUpdated()} is not strictly after the
 * currently cached value's timestamp. The L1 check is a lock-free {@code ConcurrentHashMap}
 * compare-and-swap; the L2 Redis check is a single atomic Lua script (GET-compare-SET) so the
 * read-compare-write is never split across two round trips / racy under concurrent writers.
 *
 * <p><b>Reliability:</b> Redis is updated asynchronously off the tick hot path. A Redis
 * outage degrades to "L1-only, stale L2" rather than blocking ingestion or losing the
 * in-memory latest-quote state; failures are metered (not silently swallowed) and Lettuce's
 * own auto-reconnect handles connection recovery transparently.
 */
@Component
public class RedisQuoteCacheWriter {

    private static final Logger log = LoggerFactory.getLogger(RedisQuoteCacheWriter.class);
    private static final String REDIS_KEY_PREFIX = "mds:quote:";
    private static final String REDIS_TOKEN_NAMESPACE = "token:";
    private static final String TS_SUFFIX = ":ts";
    private static final Duration QUOTE_TTL = Duration.ofHours(18);
    private static final long FAILURE_LOG_THROTTLE_MILLIS = 30_000L;

    // Atomic GET-compare-SET: rejects the write (returns 0) when a strictly newer timestamp is
    // already stored, otherwise durably stores both the epoch-millis marker and the JSON quote
    // payload with a shared TTL in a single round trip.
    private static final byte[] CAS_SCRIPT = ("""
            local tsKey = KEYS[1]
            local dataKey = KEYS[2]
            -- Keep integer milliseconds compatible with old markers. Compare sub-ms
            -- digits separately because Lua doubles cannot represent epoch nanos.
            local function parts(ts)
                local stamp, scope, pos, event = string.match(ts, '^([^|]+)|([^|]+)|(%d+)|(%d*)$')
                local ms, ns = string.match(stamp or ts, '^(-?%d+)%.?(%d*)$')
                return tonumber(ms), tonumber(ns) or 0, scope, pos, event
            end
            local newTs, newNs, scope, pos, event = parts(ARGV[1])
            local ttlSeconds = ARGV[3]
            for i = 1, #KEYS, 2 do
            local existingTsRaw = redis.call('GET', KEYS[i])
            if existingTsRaw then
                local oldTs, oldNs, oldScope, oldPos, oldEvent = parts(existingTsRaw)
                if not oldTs or oldTs > newTs or (oldTs == newTs and oldNs > newNs) then return 0 end
                if oldScope then
                    if not scope or oldPos >= pos then return 0 end
                    if oldScope ~= scope then
                        local base = string.match(scope, '^(.+:)[%x%-]+$')
                        if not base or oldScope ~= base .. 'null' then return 0 end
                    end
                    if oldEvent ~= '' and oldEvent > event then return 0 end
                elseif oldTs == newTs and oldNs == newNs then
                    return 0
                end
            end
            end
            for i = 1, #KEYS, 2 do
                redis.call('SET', KEYS[i], ARGV[1], 'EX', ttlSeconds)
                redis.call('SET', KEYS[i+1], ARGV[2], 'EX', ttlSeconds)
            end
            return 1
            """).getBytes(StandardCharsets.UTF_8);

    // Required in the Spring application. Standalone repository fixtures have no live context.
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.connectivity.ownership.LiveGatewayOwnership gateway;

    private final RedisTemplate<String, Object> redisTemplate;
    private final Executor virtualThreadExecutor;
    private final MarketDataMetricsFacade metricsFacade;
    private final StringRedisSerializer stringSerializer = new StringRedisSerializer();
    private final AtomicLong lastFailureLogMillis = new AtomicLong(0);

    // Ultra-fast L1 In-Memory Quote Cache (keyed by raw provider token: always present,
    // regardless of canonical-mapping resolution state).
    private final Map<Long, QuoteSnapshot> l1QuoteCache = new ConcurrentHashMap<>(4096);

    public RedisQuoteCacheWriter(
            RedisTemplate<String, Object> redisTemplate,
            @Qualifier("virtualThreadExecutor") Executor virtualThreadExecutor,
            MarketDataMetricsFacade metricsFacade
    ) {
        this.redisTemplate = redisTemplate;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.metricsFacade = metricsFacade;
    }

    public void updateQuoteCache(QuoteSnapshot snapshot) {
        if (gateway != null && !gateway.acceptsLiveWork()) return;
        long token = snapshot.instrumentToken();
        if (snapshot.evidence() != null && snapshot.evidence().delivery() != null) {
            if (snapshot.evidence().exchangeFloor() != null
                    && snapshot.evidence().exchangeFloor().isAfter(snapshot.lastUpdated())) return;
            if (snapshot.canonicalInstrumentId() != null && (snapshot.evidence().masterVersion() == null
                    || !validMapping(snapshot.canonicalInstrumentId()))) return;
            if (!l1QuoteCache.containsKey(token) && !loadCold(token, true)) return;
        }

        // 1. L1 In-Memory atomic compare-and-swap: never let an older/equal-timestamped
        // update replace a newer one (lock-free merge(), no explicit locking).
        AtomicBoolean accepted = new AtomicBoolean(true);
        QuoteSnapshot selected = l1QuoteCache.merge(token, snapshot, (existing, incoming) -> {
            if (!isStrictlyNewer(incoming, existing)) {
                accepted.set(false);
                return existing;
            }
            return incoming.advance(existing);
        });

        if (!accepted.get()) {
            metricsFacade.incrementRedisQuoteStaleRejected();
            log.debug("Rejected stale/out-of-order quote update for token {} (incoming={}, L1 unchanged)",
                    token, snapshot.lastUpdated());
            return;
        }

        // 2. Asynchronous L2 Redis update on a virtual thread; the tick hot path never
        // blocks on Redis availability or latency.
        virtualThreadExecutor.execute(() -> writeThroughToRedis(selected));
    }

    /** Batch variant: dispatches each snapshot through the same CAS path. No single-caller
     * use case currently produces true multi-key batches on the ingestion hot path (ticks
     * arrive one at a time from PersistenceEventListener); this is provided so a future
     * batch producer (e.g. snapshot replay/backfill) does not need to reimplement the CAS
     * semantics. Each key is still independently atomic; this is NOT a single pipelined
     * Redis round trip. */
    public void updateQuoteCacheBatch(List<QuoteSnapshot> snapshots) {
        if (snapshots == null || snapshots.isEmpty()) {
            return;
        }
        for (QuoteSnapshot snapshot : snapshots) {
            updateQuoteCache(snapshot);
        }
    }

    private boolean isStrictlyNewer(QuoteSnapshot incoming, QuoteSnapshot existing) {
        Instant incomingTs = incoming.lastUpdated();
        Instant existingTs = existing.lastUpdated();
        if (incomingTs == null) {
            return false;
        }
        if (existingTs == null) {
            return true;
        }
        if (incomingTs.isBefore(existingTs)) return false;
        var old = existing.evidence();
        var next = incoming.evidence();
        if (old == null || old.delivery() == null) return incomingTs.isAfter(existingTs);
        if (next == null || next.delivery() == null || !old.delivery().provider().equals(next.delivery().provider())
                || !old.delivery().generation().equals(next.delivery().generation())
                || !java.util.Objects.equals(old.masterVersion(), next.masterVersion())) return false;
        return next.delivery().comparePosition(old.delivery()) > 0
                && (event(old).isEmpty() || event(next).isEmpty() || event(old).compareTo(event(next)) <= 0);
    }

    private static boolean validMapping(String id) {
        try {
            return java.util.UUID.fromString(id).toString().equalsIgnoreCase(id);
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static String scope(QuoteSnapshot value) {
        var e = value.evidence();
        var d = e.delivery();
        return d.provider() + ":" + d.generation() + ":" + e.masterVersion() + ":" + value.instrumentToken()
                + ":" + value.canonicalInstrumentId();
    }

    private static String event(QuoteSnapshot.Evidence e) {
        if (e.exchangeFloor() == null) return "";
        return String.format(java.util.Locale.ROOT, "%019d%09d", e.exchangeFloor().getEpochSecond(), e.exchangeFloor().getNano());
    }

    private static String suffix(QuoteSnapshot snapshot) {
        if (snapshot.evidence() == null || snapshot.evidence().delivery() == null) return "";
        var d = snapshot.evidence().delivery();
        return "|" + scope(snapshot) + "|" + String.format(java.util.Locale.ROOT, "%019d%010d%010d",
                d.frame(), d.packet(), d.component()) + "|" + event(snapshot.evidence());
    }

    private void writeThroughToRedis(QuoteSnapshot snapshot) {
        try {
            String baseKey = redisKeyFor(snapshot);
            byte[] dataKeyBytes = stringSerializer.serialize(baseKey);
            byte[] tsKeyBytes = stringSerializer.serialize(baseKey + TS_SUFFIX);
            @SuppressWarnings("unchecked")
            byte[] dataBytes = ((RedisSerializer<Object>) redisTemplate.getValueSerializer()).serialize(snapshot);
            byte[] tsArgBytes = stringSerializer.serialize(snapshot.lastUpdated().toEpochMilli() + "."
                    + String.format(java.util.Locale.ROOT, "%06d", snapshot.lastUpdated().getNano() % 1_000_000) + suffix(snapshot));
            byte[] ttlArgBytes = stringSerializer.serialize(String.valueOf(QUOTE_TTL.toSeconds()));

            String alias = REDIS_KEY_PREFIX + REDIS_TOKEN_NAMESPACE + snapshot.instrumentToken();
            boolean dual = snapshot.canonicalInstrumentId() != null && snapshot.evidence() != null
                    && snapshot.evidence().delivery() != null;
            byte[][] args = dual
                    ? new byte[][]{tsKeyBytes, dataKeyBytes, stringSerializer.serialize(alias + TS_SUFFIX),
                            stringSerializer.serialize(alias), tsArgBytes, dataBytes, ttlArgBytes}
                    : new byte[][]{tsKeyBytes, dataKeyBytes, tsArgBytes, dataBytes, ttlArgBytes};
            if (gateway != null) {
                try (var interval = PathTiming.start(CACHE_CHECK)) {
                    gateway.checkBatch();
                }
            }
            Long result;
            try (var interval = PathTiming.start(CACHE_COMMAND)) {
                result = redisTemplate.execute((RedisCallback<Long>) connection ->
                        connection.scriptingCommands().eval(CAS_SCRIPT, ReturnType.INTEGER, dual ? 4 : 2, args));
            }

            if (result != null && result == 1L) {
                metricsFacade.incrementRedisQuoteWrites();
            } else {
                // Lost the race to a newer concurrent writer, or the key already held a newer
                // timestamp -- expected under concurrent updates, not a failure.
                if (snapshot.evidence() != null && snapshot.evidence().delivery() != null)
                    l1QuoteCache.remove(snapshot.instrumentToken(), snapshot);
                metricsFacade.incrementRedisQuoteStaleRejected();
            }
        } catch (Exception e) {
            metricsFacade.incrementRedisQuoteWriteFailures();
            long now = System.currentTimeMillis();
            long last = lastFailureLogMillis.get();
            if (now - last > FAILURE_LOG_THROTTLE_MILLIS && lastFailureLogMillis.compareAndSet(last, now)) {
                log.warn("Redis quote cache L2 write failing for token {}: {} (further failures in the next {}s are suppressed; "
                                + "L1 in-memory state remains correct and this does not block ingestion)",
                        snapshot.instrumentToken(), e.getMessage(), FAILURE_LOG_THROTTLE_MILLIS / 1000);
            }
        }
    }

    private String redisKeyFor(QuoteSnapshot snapshot) {
        if (snapshot.canonicalInstrumentId() != null) {
            return REDIS_KEY_PREFIX + snapshot.canonicalInstrumentId();
        }
        return REDIS_KEY_PREFIX + REDIS_TOKEN_NAMESPACE + snapshot.instrumentToken();
    }

    /** Require verified routing context for authority. The legacy token lookup is last-known evidence. */
    public Optional<QuoteSnapshot> getBoundQuote(com.marketdata.observation.MarketObservation.Scope scope) {
        if (scope.role() != com.marketdata.observation.MarketObservation.Role.LIVE) return Optional.empty();
        return getLatestQuote(scope.securityId()).filter(q -> {
            var e = q.evidence();
            return q.instrumentToken() == scope.securityId() && q.lastUpdated() != null
                    && e != null && e.delivery() != null && scope.provider().equals(e.delivery().provider())
                    && scope.generation().equals(e.delivery().generation()) && scope.master().equals(e.masterVersion())
                    && scope.venue().equals(e.venue()) && scope.segment().equals(e.segment())
                    && scope.canonical().toString().equals(q.canonicalInstrumentId())
                    && scope.session().equals(q.lastUpdated().atZone(
                            com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID).toLocalDate());
        });
    }

    public Optional<QuoteSnapshot> getLatestQuote(long instrumentToken) {
        if (!l1QuoteCache.containsKey(instrumentToken)) loadCold(instrumentToken, false);
        return Optional.ofNullable(l1QuoteCache.get(instrumentToken)).filter(QuoteSnapshot::available);
    }

    // Only a confirmed miss permits a fresh binding. An outage can hide a newer
    // durable winner or an exchange floor preserved across clockless updates.
    private boolean loadCold(long token, boolean admitting) {
        try {
            String key = REDIS_KEY_PREFIX + REDIS_TOKEN_NAMESPACE + token;
            Object cached = redisTemplate.opsForValue().get(key);
            if (cached == null) return !admitting || Boolean.FALSE.equals(redisTemplate.hasKey(key + TS_SUFFIX));
            if (cached instanceof Map<?, ?> fields)
                cached = QuoteReader.JSON.convertValue(fields, QuoteSnapshot.class);
            if (!(cached instanceof QuoteSnapshot qs) || qs.instrumentToken() != token)
                throw new IllegalStateException("Invalid cached token binding");
            l1QuoteCache.putIfAbsent(token, qs);
            return true;
        } catch (Exception e) {
            metricsFacade.incrementRedisQuoteWriteFailures();
            log.warn("Quote history unavailable for token {} ({})", token, e.getClass().getSimpleName());
            return false;
        }
    }

    private static final class QuoteReader {
        static final com.fasterxml.jackson.databind.ObjectMapper JSON =
                new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules()
                        .disable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    public Map<Long, QuoteSnapshot> getAllL1Quotes() {
        return l1QuoteCache.entrySet().stream().filter(e -> e.getValue().available())
                .collect(java.util.stream.Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
    }
}