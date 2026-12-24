package com.marketdata.ingestion.service;

import java.time.Instant;

/** Queued Java fallback may already have a receipt clock from the forwarding boundary. */
public interface ReceivedFrameSink extends MarketDataIngestionService {
    default void deliveryInterrupted() {}
    void handleCapturedFrame(byte[] payload, String connectionId, long ingressNanos, Instant receivedAt,
                             com.marketdata.observation.Delivery.Capture capture);
    void handleReceivedFrame(byte[] payload, String connectionId, long ingressNanos, Instant receivedAt);
}
