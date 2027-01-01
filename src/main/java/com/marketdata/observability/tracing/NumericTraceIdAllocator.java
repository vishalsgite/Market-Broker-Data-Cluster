package com.marketdata.observability.tracing;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TimeUnit;

/** Only Redis-reserved numbers are valid. One bounded look-ahead range
 * keeps the ingestion lanes independent of short coordination outages. */
@Component
public class NumericTraceIdAllocator {
    public static final String COUNTER_KEY = "market-platform:trace-id-counter:v1";
    private static final long MAX_ID = 9_999_999_999L;

    private final StringRedisTemplate redis;
    private final int rangeSize;
    private final long backoffNanos;
    private final int refillTimeoutMillis;
    private long next = 1, end;
    private CompletableFuture<Long> refill;
    private Long failedAt;

    public NumericTraceIdAllocator(StringRedisTemplate redis) {
        this(redis, 16384, 1000, 2000);
    }

    @Autowired
    public NumericTraceIdAllocator(StringRedisTemplate redis,
            @Value("${marketdata.ingestion.trace-range-size:16384}") int rangeSize,
            @Value("${marketdata.ingestion.trace-retry-ms:1000}") int retryMillis,
            @Value("${marketdata.ingestion.trace-wait-ms:2000}") int refillTimeoutMillis) {
        if (refillTimeoutMillis < 1 || refillTimeoutMillis > 60_000)
            throw new IllegalArgumentException("Invalid trace reservation deadline");
        this.refillTimeoutMillis = refillTimeoutMillis;
        if (rangeSize < 2 || rangeSize > 1_048_576 || retryMillis < 1 || retryMillis > 60_000)
            throw new IllegalArgumentException("Invalid trace reservation budget");
        this.redis = redis;
        this.rangeSize = rangeSize;
        this.backoffNanos = TimeUnit.MILLISECONDS.toNanos(retryMillis);
    }

    public synchronized String nextId() {
        if (next > MAX_ID) throw new IllegalStateException("The 10-digit trace ID namespace is exhausted");
        if (refill != null && refill.isCompletedExceptionally()) {
            failedAt = System.nanoTime();
            refill = null;
        }
        if (refill == null && end < MAX_ID && end - next + 1 <= rangeSize / 2
                && (failedAt == null || System.nanoTime() - failedAt >= backoffNanos)) {
            refill = CompletableFuture.supplyAsync(() -> {
                Long value = redis.opsForValue().increment(COUNTER_KEY, rangeSize);
                if (value == null) throw new IllegalStateException("Trace range not reserved");
                return value;
            }, Thread.ofVirtual().name("trace-reservation")::start);
        }
        if (next > end) {
            if (refill == null) throw new IllegalStateException("Trace range unavailable");
            try {
                long reservedEnd = refill.get(refillTimeoutMillis,TimeUnit.MILLISECONDS);
                long first = Math.subtractExact(reservedEnd, rangeSize - 1L);
                if (first <= end || first > MAX_ID) throw new IllegalStateException("Invalid trace high-water mark");
                end = Math.min(reservedEnd, MAX_ID);
                next = first;
                failedAt = null;
                refill = null;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Trace reservation interrupted",interrupted);
            } catch (TimeoutException timeout) {
                // Keep a single in-flight reservation until Redis completes it.
                throw new IllegalStateException("Trace reservation still outstanding",timeout);
            } catch (ExecutionException | ArithmeticException | IllegalStateException failure) {
                failedAt = System.nanoTime();
                refill = null;
                throw new IllegalStateException("Trace range unavailable",failure);
            }
        }
        return String.format(Locale.ROOT, "%010d", next++);
    }

    public static boolean isValid(String value) {
        return value != null && value.matches("[0-9]{10}");
    }
}
