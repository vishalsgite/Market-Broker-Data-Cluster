package com.marketdata.ingestion.service;

import java.time.Instant;

/** Queued Java fallback may already have a receipt clock from the forwarding boundary. */
public interface ReceivedFrameSink extends MarketDataIngestionService {
    void handleReceivedFrame(byte[] payload, String connectionId, long ingressNanos, Instant receivedAt);
}
