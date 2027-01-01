package com.marketdata.historical.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * R4 regression coverage: {@code maxRequestsPerSecond <= 0} must fail fast with a clear,
 * actionable exception instead of an opaque divide-by-zero {@link ArithmeticException}.
 */
class DhanRequestRateLimiterTest {

    @Test
    void rejectsZeroRequestsPerSecondWithClearError() {
        ApplicationProperties properties = withRate(0);

        assertThatThrownBy(() -> new DhanRequestRateLimiter(properties))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("maxRequestsPerSecond >= 1")
                .hasMessageContaining("was 0");
    }

    @Test
    void rejectsNegativeRequestsPerSecondWithClearError() {
        ApplicationProperties properties = withRate(-1);

        assertThatThrownBy(() -> new DhanRequestRateLimiter(properties))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was -1");
    }

    @Test
    void acceptsValidRequestsPerSecond() {
        ApplicationProperties properties = withRate(3);

        DhanRequestRateLimiter limiter = new DhanRequestRateLimiter(properties);

        assertThat(limiter).isNotNull();
    }

    @Test
    void longSharedEmbargoRefusesWithinBudgetAndSmallerHintCannotShortenIt() {
        var limiter = new DhanRequestRateLimiter(withRate(5));
        limiter.defer(new DhanHttpException(429,true,null,"3600").retryAfter());
        limiter.defer(new DhanHttpException(429,true,null,"1").retryAfter());
        assertThatThrownBy(limiter::acquire)
                .isInstanceOf(com.marketdata.historical.rateLimit.RateLimitExhaustedException.class);
        assertThat(new DhanHttpException(429,true,null,"Sun, 06 Nov 1994 08:49:37 GMT").retryAfter()).isZero();
        assertThat(new DhanHttpException(429,true,null,"bad").retryAfter()).isZero();
        assertThat(new DhanHttpException(403,false,null,"3600").retryAfter()).isZero();
        String next=java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC).plusHours(1)
                .format(java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME);
        assertThat(new DhanHttpException(429,true,null,next).retryAfter()).isPositive();
    }

    private static ApplicationProperties withRate(int rate) {
        ApplicationProperties base = HistoricalTestProperties.create();
        ApplicationProperties.Dhan baseDhan = base.provider().dhan();
        ApplicationProperties.Dhan dhan = new ApplicationProperties.Dhan(
                true, "token", baseDhan.timestampUnit(), baseDhan.timestampEpoch(),
                baseDhan.intradayEndBoundary(), baseDhan.requestTimezone(), rate,
                false, "", "", 0, 0, "", "", false);
        return new ApplicationProperties(
                new ApplicationProperties.Provider("dhan", base.provider().kite(), dhan),
                base.ingestion(), base.buffer(), base.health(), base.historical());
    }
}
