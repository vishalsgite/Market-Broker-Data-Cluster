package com.marketdata.publishing.service;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.publishing.model.PublishReceipt;

import java.util.concurrent.CompletableFuture;

public interface MarketDataPublishingService {
    default java.util.Optional<TickCustody.Ticket> reserveIdentified(NormalizedTick tick, String traceId) {
        return java.util.Optional.empty();
    }

    CompletableFuture<PublishReceipt> publishNormalizedTick(NormalizedTick tick, String traceId);
    CompletableFuture<PublishReceipt> publishReplayedTick(NormalizedTick tick, String traceId);
    CompletableFuture<PublishReceipt> publishFinalizedCandle(CandleBar candle, String traceId);
    void publishSystemEvent(String eventName, Object payload);

    default CompletableFuture<PublishReceipt> publishPinnedCandle(CandleBar bar, String traceId, String canonical) {
        throw new UnsupportedOperationException("Pinned candle replay unavailable");
    }

    default CompletableFuture<PublishReceipt> publishPinnedTick(NormalizedTick tick, String traceId, String canonical) {
        throw new UnsupportedOperationException("Pinned tick replay unavailable");
    }
}
