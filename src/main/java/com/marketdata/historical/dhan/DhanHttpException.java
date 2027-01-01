package com.marketdata.historical.dhan;

import com.marketdata.auth.service.DhanAuthService;
import java.time.*;
import java.time.format.DateTimeFormatter;

public class DhanHttpException extends RuntimeException {
    private final int statusCode;
    private final boolean retryable;
    private final int rejection;
    private final boolean denied;
    private final Duration retryAfter;

    public DhanHttpException(int statusCode, boolean retryable) {
        this(statusCode, retryable, null);
    }

    DhanHttpException(int statusCode, boolean retryable, byte[] body) {
        this(statusCode, retryable, body, null);
    }

    DhanHttpException(int statusCode, boolean retryable, byte[] body, String header) {
        super("Dhan historical request failed with HTTP status " + statusCode);
        this.statusCode = statusCode;
        this.retryAfter = statusCode == 429 ? parseDelay(header) : Duration.ZERO;
        int reason = DhanAuthService.dataApiError(statusCode,body);
        this.denied = reason==902;
        this.rejection = denied ? 0 : reason;
        this.retryable = retryable;
    }

    public DhanHttpException(boolean retryable) {
        super("Dhan historical request failed due to a network error");
        this.statusCode = 0;
        this.retryAfter = Duration.ZERO;
        this.rejection = 0;
        this.denied = false;
        this.retryable = retryable;
    }

    private static Duration parseDelay(String header) {
        if (header==null) return Duration.ZERO;
        String text=header.trim();
        if (text.matches("[0-9]+")) {
            try { return Duration.ofSeconds(Long.parseLong(text)); }
            catch (NumberFormatException outsideRange) { return Duration.ofSeconds(Long.MAX_VALUE); }
        }
        try {
            var until=ZonedDateTime.parse(text, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            var delay=Duration.between(Instant.now(),until);
            return delay.isNegative() ? Duration.ZERO : delay;
        } catch (DateTimeException invalid) {
            return Duration.ZERO; // Use the existing bounded retry policy.
        }
    }

    Duration retryAfter() { return retryAfter; }
    boolean dataDenied() { return denied; }
    int rejection() { return rejection; }
    public int statusCode() { return statusCode; }
    public boolean retryable() { return retryable; }
}
