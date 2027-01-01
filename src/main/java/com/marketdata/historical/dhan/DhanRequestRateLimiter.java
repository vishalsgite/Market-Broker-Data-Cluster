package com.marketdata.historical.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.rateLimit.RateLimitExhaustedException;
import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.Refill;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Shared Dhan request-rate budget (Batch 4 / Task 2.5).
 *
 * <p>Previously, {@link DhanHistoricalClient} and {@link DhanRollingOptionClient} each
 * constructed their own private {@code DhanRequestRateLimiter} instance -- two independent
 * token buckets and concurrency semaphores both sized off the same
 * {@code marketdata.provider.dhan.max-requests-per-second} budget. If both clients happened to
 * be active and issuing requests concurrently (e.g. a live rolling-options ingestion job
 * running alongside exact-contract historical backfill), the *aggregate* request rate against
 * Dhan's actual account-level limit could be up to double the configured budget, since neither
 * limiter had any visibility into the other's consumption.
 *
 * <p>This class is now a single Spring-managed bean, constructed once and injected into both
 * clients, so all Dhan historical-API request types share one real token bucket and one real
 * concurrency semaphore. It still fails fast with {@link IllegalStateException} if
 * {@code maxRequestsPerSecond < 1} (division-by-zero guard), so it is only ever instantiated
 * when at least one Dhan historical capability is actually enabled.
 */
@Component
@ConditionalOnExpression(
        "'${marketdata.provider.historical-selection:}'=='dhan'"
                + " or ${marketdata.provider.dhan.enabled:false}"
                + " or ${marketdata.provider.dhan.rolling-option-enabled:false}")
class DhanRequestRateLimiter {
    private final Bucket bucket;
    private final Semaphore concurrency;
    private long deferredAt, delayNanos;

    DhanRequestRateLimiter(ApplicationProperties properties) {
        int requestsPerSecond = properties.provider().dhan().maxRequestsPerSecond();
        // R4 fix: `maxRequestsPerSecond` defaults to 0 (a deliberate operator-policy gate --
        // see ApplicationProperties.Dhan javadoc) and ApplicationProperties already rejects
        // 0 via @AssertTrue isDhanHistoricalConfigurationValid() whenever historical-selection
        // is "dhan" through normal Spring Boot config-property binding. That check is not a
        // structural guarantee against this constructor itself being invoked directly with an
        // invalid value (e.g. from a test, or a future call site that builds ApplicationProperties
        // programmatically rather than via Spring binding) -- previously, requestsPerSecond <= 0
        // fell straight through to the division below and crashed with an opaque
        // ArithmeticException ("/ by zero") instead of a clear, actionable error. Guard here too,
        // defense-in-depth, so the failure mode is always an explicit IllegalStateException.
        if (requestsPerSecond < 1) {
            throw new IllegalStateException(
                    "Dhan historical rate limiter requires maxRequestsPerSecond >= 1 (was "
                            + requestsPerSecond + "); refusing to start rather than divide by zero. "
                            + "Set marketdata.provider.dhan.max-requests-per-second to a value between 1 and 5.");
        }
        long minimumSpacingNanos = (1_000_000_000L + requestsPerSecond - 1) / requestsPerSecond;
        bucket = Bucket.builder().addLimit(Bandwidth.classic(1,
                Refill.greedy(1, Duration.ofNanos(minimumSpacingNanos)))).build();
        concurrency = new Semaphore(properties.historical().backfill().maxConcurrentRequests());
    }

    /** All history products share the same delay. An already admitted
     * request cannot be recalled. New admissions recheck after waiting for
     * a bucket token so they cannot bypass a concurrent 429. */
    synchronized void defer(Duration delay) {
        if (delay.isNegative() || delay.isZero()) return;
        long now = System.nanoTime();
        long nanos = TimeUnit.NANOSECONDS.convert(delay);
        if (remaining(now) < nanos) {
            deferredAt = now;
            delayNanos = nanos;
        }
    }

    private synchronized long remaining(long now) {
        return delayNanos == 0 ? 0 : Math.max(0, delayNanos - Math.max(0, now - deferredAt));
    }

    private boolean permitWithinBudget() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        for (;;) {
            long hold = remaining(System.nanoTime());
            long left = deadline - System.nanoTime();
            if (left <= 0 || hold > left) return false;
            if (hold > 0) {
                TimeUnit.NANOSECONDS.sleep(hold);
                continue;
            }
            if (!bucket.asBlocking().tryConsume(1,left)) return false;
            if (remaining(System.nanoTime()) == 0) return true;
        }
    }

    void acquire() {
        boolean acquired = false;
        try {
            if (!concurrency.tryAcquire(10, TimeUnit.SECONDS)) {
                throw new RateLimitExhaustedException("Dhan historical concurrency limit timed out");
            }
            acquired = true;
            if (!permitWithinBudget()) {
                concurrency.release();
                acquired = false;
                throw new RateLimitExhaustedException("Dhan historical rate limit timed out");
            }
        } catch (InterruptedException interrupted) {
            if (acquired) concurrency.release();
            Thread.currentThread().interrupt();
            throw new RateLimitExhaustedException("Interrupted while awaiting Dhan historical request capacity");
        }
    }

    void release() {
        concurrency.release();
    }
}
