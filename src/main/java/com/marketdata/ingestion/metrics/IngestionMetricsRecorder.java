package com.marketdata.ingestion.metrics;

import com.marketdata.ingestion.model.RawTickType;

public interface IngestionMetricsRecorder {
    void recordFrameReceived(int byteLength);
    default void recordUnownedGatewayFrameRejected() {}
    void recordPacketIngested(RawTickType type);
    void recordPacketCorrupt(String reason);
    default void recordUnsupportedPacket() {}
    void recordPipelineLatency(long latencyMicros);

    /**
     * A raw frame was rejected because the bounded ingestion queue was full. This is
     * distinct from a corrupt/malformed packet: the frame itself may have been
     * perfectly valid, but there was no room to admit it. Tracked separately so
     * operators can distinguish "we are falling behind the feed" from "the provider
     * sent us garbage".
     */
    void recordQueueOverflowRejection();

    /**
     * One envelope within a drained batch failed to decode or route; the envelope is
     * skipped but the remaining envelopes in the same batch are still processed (see
     * {@code IngestionWorker}). Tracked separately from queue-full rejection and from
     * decoder-reported corrupt packets, since this covers any unexpected exception
     * (not just a structurally invalid packet).
     */
    void recordEnvelopeProcessingFailure(String reason);

    /**
     * A decoded packet could not be delivered to its deterministic per-instrument
     * lane within the configured submit timeout (lane saturated). This is an
     * explicit, observable overload signal - never a silent drop - and callers must
     * decide on a recovery/quarantine policy for the affected instrument token.
     */
    void recordLaneSaturationRejection(long instrumentToken);
}