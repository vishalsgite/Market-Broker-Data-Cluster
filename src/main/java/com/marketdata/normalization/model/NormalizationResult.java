package com.marketdata.normalization.model;

import com.marketdata.publishing.service.TickCustody.Outcome;

public record NormalizationResult(
        boolean isSuccess,
        EnrichedNormalizedEvent event,
        String failureReason,
        long processingDurationNanos,
        java.util.concurrent.CompletionStage<Outcome> custody
) {
    public NormalizationResult(boolean success, EnrichedNormalizedEvent event, String reason, long nanos) {
        this(success, event, reason, nanos, java.util.concurrent.CompletableFuture.completedStage(success ? Outcome.UNTRACKED : Outcome.NOT_ADMITTED));
    }

    public static NormalizationResult success(EnrichedNormalizedEvent event, long durationNanos) {
        return new NormalizationResult(true, event, null, durationNanos);
    }

    public static NormalizationResult failure(String reason, long durationNanos) {
        return new NormalizationResult(false, null, reason, durationNanos);
    }
}