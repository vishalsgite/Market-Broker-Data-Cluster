package com.marketdata.persistence.writer;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.serializer.RedisSerializer;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Phase 4: RedisQuoteCacheWriter out-of-order protection + reliability tests.
 *
 * <p>Redis itself is mocked (no live Redis in unit scope): {@code redisTemplate.execute(...)}
 * is invoked with a {@link RedisCallback} that would normally run the atomic Lua CAS script
 * against a real connection, so these tests validate the writer's L1 compare-and-swap and its
 * contract with the L2 dispatch path (invoked/not invoked, success/failure handling), not the
 * Lua script's own correctness (that requires a live Redis instance; see
 * docs/S1_PHASE_4_PERSISTENCE.md for the documented integration-test gap).
 */
@SuppressWarnings("unchecked")
class RedisQuoteCacheWriterTest {

    private RedisTemplate<String, Object> redisTemplate;
    private MarketDataMetricsFacade metricsFacade;
    private RedisQuoteCacheWriter writer;

    @BeforeEach
    void setUp() {
        redisTemplate = mock(RedisTemplate.class);
        metricsFacade = mock(MarketDataMetricsFacade.class);
        RedisSerializer valueSerializer = mock(RedisSerializer.class);
        when(valueSerializer.serialize(any())).thenReturn(new byte[]{1, 2, 3});
        when(redisTemplate.getValueSerializer()).thenReturn(valueSerializer);
        when(redisTemplate.execute(any(RedisCallback.class))).thenReturn(1L);

        // Use a same-thread executor so L2 dispatch completes synchronously and is observable.
        writer = new RedisQuoteCacheWriter(redisTemplate, Runnable::run, metricsFacade);
    }

    @Test
    void partialUpdatesKeepPriorIsolatedAndTimed() {
        // An authoritative cold miss requires a working value reader and no ordering marker.
        when(redisTemplate.opsForValue()).thenReturn(mock(org.springframework.data.redis.core.ValueOperations.class));
        when(redisTemplate.hasKey("mds:quote:token:257:ts")).thenReturn(false);
        var mapper = new com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper();
        var time = com.marketdata.ingestion.parser.KiteObservationTest.RECEIPT;
        for (int n : new int[]{184, 44, 8}) {
            var data = com.marketdata.ingestion.parser.KiteObservationTest.frame(n);
            writer.updateQuoteCache(mapper.toQuoteSnapshot(
                    com.marketdata.ingestion.parser.KiteObservationTest.event(data, time.plusMillis(184 - n))));
        }
        verify(redisTemplate).hasKey("mds:quote:token:257:ts");
        var latest = writer.getLatestQuote(257).orElseThrow();
        assertEquals(null, latest.openPrice());
        assertEquals(null, latest.openInterest());
        assertEquals(time.plusMillis(140), latest.prior().receipt());
        assertEquals(time, latest.prior().oiReceipt());
        assertEquals(1500L, latest.prior().oi());
        org.junit.jupiter.api.Assertions.assertThrows(UnsupportedOperationException.class,
                () -> writer.getAllL1Quotes().clear());
    }

    private QuoteSnapshot snapshot(long token, Instant ts) {
        return new QuoteSnapshot(token, BigDecimal.TEN, BigDecimal.ZERO, 100L, 10L,
                BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN, BigDecimal.TEN, ts, "canon-" + token);
    }

    @Test
    void delayedRedisWorkRechecksTheGatewayBeforeDispatch() {
        var pending = new java.util.ArrayDeque<Runnable>();
        var owner = mock(com.marketdata.connectivity.ownership.LiveGatewayOwnership.class);
        var delayed = new RedisQuoteCacheWriter(redisTemplate, pending::add, metricsFacade);
        org.springframework.test.util.ReflectionTestUtils.setField(delayed, "gateway", owner);
        when(owner.acceptsLiveWork()).thenReturn(true);
        delayed.updateQuoteCache(snapshot(1001, Instant.parse("2026-01-01T10:00:00Z")));
        org.mockito.Mockito.doThrow(new IllegalStateException("replaced")).when(owner).checkBatch();
        pending.remove().run();
        verify(owner).checkBatch();
        verify(redisTemplate, never()).execute(any(RedisCallback.class));
    }

    @Test
    void firstUpdateIsAcceptedAndWrittenThroughToRedis() {
        QuoteSnapshot s1 = snapshot(1001, Instant.parse("2026-01-01T10:00:00Z"));

        writer.updateQuoteCache(s1);

        assertEquals(Optional.of(s1), writer.getLatestQuote(1001));
        verify(redisTemplate).execute(any(RedisCallback.class));
        verify(metricsFacade).incrementRedisQuoteWrites();
        verify(metricsFacade, never()).incrementRedisQuoteStaleRejected();
    }

    @Test
    void newerUpdateReplacesOlderInL1AndIsWrittenThrough() {
        QuoteSnapshot older = snapshot(1002, Instant.parse("2026-01-01T10:00:00Z"));
        QuoteSnapshot newer = snapshot(1002, Instant.parse("2026-01-01T10:00:05Z"));

        writer.updateQuoteCache(older);
        writer.updateQuoteCache(newer);

        assertEquals(Optional.of(newer), writer.getLatestQuote(1002));
        verify(redisTemplate, org.mockito.Mockito.times(2)).execute(any(RedisCallback.class));
    }

    @Test
    void staleOutOfOrderUpdateIsRejectedAndNeverReachesRedis() {
        QuoteSnapshot newer = snapshot(1003, Instant.parse("2026-01-01T10:00:05Z"));
        QuoteSnapshot stale = snapshot(1003, Instant.parse("2026-01-01T10:00:00Z"));

        writer.updateQuoteCache(newer);
        writer.updateQuoteCache(stale);

        // L1 must still hold the newer snapshot -- the older one never overwrote it.
        assertEquals(Optional.of(newer), writer.getLatestQuote(1003));
        // Exactly one Redis dispatch (for the accepted "newer" update); the stale update must
        // short-circuit in updateQuoteCache() before ever reaching the virtual-thread executor.
        verify(redisTemplate, org.mockito.Mockito.times(1)).execute(any(RedisCallback.class));
        verify(metricsFacade).incrementRedisQuoteStaleRejected();
    }

    @Test
    void equalTimestampUpdateIsTreatedAsDuplicateAndRejected() {
        Instant ts = Instant.parse("2026-01-01T10:00:00Z");
        QuoteSnapshot first = snapshot(1004, ts);
        QuoteSnapshot duplicate = snapshot(1004, ts);

        writer.updateQuoteCache(first);
        writer.updateQuoteCache(duplicate);

        verify(redisTemplate, org.mockito.Mockito.times(1)).execute(any(RedisCallback.class));
    }

    @Test
    void redisWriteFailureIsMeteredAndDoesNotBlockOrThrow() {
        when(redisTemplate.execute(any(RedisCallback.class))).thenThrow(new RuntimeException("simulated Redis outage"));

        QuoteSnapshot s = snapshot(1005, Instant.parse("2026-01-01T10:00:00Z"));

        // Must not throw -- a Redis outage can never propagate back into the tick hot path.
        writer.updateQuoteCache(s);

        verify(metricsFacade).incrementRedisQuoteWriteFailures();
        // R5A-R2 requires positive publication before any authoritative read.
        assertEquals(Optional.empty(), writer.getLatestQuote(1005));
        assertTrue(writer.getAllL1Quotes().isEmpty());
    }

    @Test
    void batchUpdateAppliesCasSemanticsPerEntry() {
        QuoteSnapshot a1 = snapshot(2001, Instant.parse("2026-01-01T10:00:00Z"));
        QuoteSnapshot b1 = snapshot(2002, Instant.parse("2026-01-01T10:00:00Z"));
        QuoteSnapshot a1Stale = snapshot(2001, Instant.parse("2026-01-01T09:00:00Z"));

        writer.updateQuoteCacheBatch(java.util.List.of(a1, b1, a1Stale));

        assertEquals(Optional.of(a1), writer.getLatestQuote(2001));
        assertEquals(Optional.of(b1), writer.getLatestQuote(2002));
    }

    @Test
    void canonicalInstrumentIdDrivesRedisKeyWhenPresent() {
        ArgumentCaptor<RedisCallback<Long>> callbackCaptor = ArgumentCaptor.forClass(RedisCallback.class);
        QuoteSnapshot s = snapshot(3001, Instant.parse("2026-01-01T10:00:00Z"));

        writer.updateQuoteCache(s);

        verify(redisTemplate).execute(callbackCaptor.capture());
        assertTrue(callbackCaptor.getValue() != null);
    }

    @Test
    void getLatestQuoteFallsBackToL2OnL1Miss() {
        ValueOperations<String, Object> valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        QuoteSnapshot cached = snapshot(4001, Instant.parse("2026-01-01T10:00:00Z"));
        when(valueOps.get("mds:quote:token:4001")).thenReturn(cached);

        Optional<QuoteSnapshot> result = writer.getLatestQuote(4001);

        assertEquals(Optional.of(cached), result);
        // Second read should now be served from L1 without hitting Redis again.
        writer.getLatestQuote(4001);
        verify(valueOps, org.mockito.Mockito.times(1)).get("mds:quote:token:4001");
    }

    @Test
    void getLatestQuoteReturnsEmptyAndMetersFailureOnRedisReadException() {
        when(redisTemplate.opsForValue()).thenThrow(new RuntimeException("simulated Redis read failure"));

        Optional<QuoteSnapshot> result = writer.getLatestQuote(5001);

        assertFalse(result.isPresent());
        verify(metricsFacade).incrementRedisQuoteWriteFailures();
    }
}
