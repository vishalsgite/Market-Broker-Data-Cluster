package com.marketdata.historical.dhan;

import com.marketdata.auth.service.DhanAuthService;

public class DhanHttpException extends RuntimeException {
    private final int statusCode;
    private final boolean retryable;
    private final int rejection;
    private final boolean denied;

    public DhanHttpException(int statusCode, boolean retryable) {
        this(statusCode, retryable, null);
    }

    DhanHttpException(int statusCode, boolean retryable, byte[] body) {
        super("Dhan historical request failed with HTTP status " + statusCode);
        this.statusCode = statusCode;
        int reason = DhanAuthService.dataApiError(statusCode,body);
        this.denied = reason==902;
        this.rejection = denied ? 0 : reason;
        this.retryable = retryable;
    }

    public DhanHttpException(boolean retryable) {
        super("Dhan historical request failed due to a network error");
        this.statusCode = 0;
        this.rejection = 0;
        this.denied = false;
        this.retryable = retryable;
    }

    boolean dataDenied() { return denied; }
    int rejection() { return rejection; }
    public int statusCode() { return statusCode; }
    public boolean retryable() { return retryable; }
}
