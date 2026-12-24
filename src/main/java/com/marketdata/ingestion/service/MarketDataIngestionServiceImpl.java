package com.marketdata.ingestion.service;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.candle.reconstruction.CandleCoverageLedger.Reason;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.IngestionStats;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class MarketDataIngestionServiceImpl implements ReceivedFrameSink {

    private static final Logger log = LoggerFactory.getLogger(MarketDataIngestionServiceImpl.class);

    private final IngestionRingBuffer ringBuffer;
    private final IngestionMetricsRecorder metrics;
    private final LiveGatewayOwnership ownership;

    public MarketDataIngestionServiceImpl(
            IngestionRingBuffer ringBuffer,
            IngestionMetricsRecorder metrics,
            LiveGatewayOwnership ownership
    ) {
        this.ringBuffer = ringBuffer;
        this.metrics = metrics;
        this.ownership = ownership;
    }

    @Override
    public void handleIncomingBinaryFrame(byte[] payload, String connectionId) {
        handleIncomingBinarySlice(payload, 0, payload == null ? 0 : payload.length, connectionId);
    }

    @Override
    public void handleIncomingBinarySlice(byte[] payload, int offset, int length, String connectionId) {
        accept(payload, offset, length, connectionId, System.nanoTime(), java.time.Instant.now());
    }

    @Override
    public void handleReceivedFrame(byte[] payload, String connectionId, long ingressNanos, java.time.Instant receivedAt) {
        accept(payload, 0, payload == null ? 0 : payload.length, connectionId, ingressNanos, receivedAt);
    }

    private void accept(byte[] payload, int offset, int length, String connectionId,
                        long ingressNanos, java.time.Instant receivedAt) {
        accept(payload, offset, length, connectionId, ingressNanos, receivedAt, com.marketdata.observation.Delivery.accept());
    }

    @Override public void deliveryInterrupted() { ownership.coverageLost(Reason.TRANSPORT_INTERRUPTED); }

    @Override
    public void handleCapturedFrame(byte[] payload, String connectionId, long ingressNanos, java.time.Instant receivedAt,
                                    com.marketdata.observation.Delivery.Capture capture) {
        accept(payload, 0, payload.length, connectionId, ingressNanos, receivedAt, capture);
    }

    private void accept(byte[] payload, int offset, int length, String connectionId, long ingressNanos,
                        java.time.Instant receivedAt, com.marketdata.observation.Delivery.Capture capture) {
        if (!ownership.acceptsLiveWork()) {
            metrics.recordUnownedGatewayFrameRejected();
            return;
        }
        if (payload == null || offset < 0 || length <= 0 || offset > payload.length - length) {
            ownership.coverageLost(Reason.QUARANTINED);
            metrics.recordPacketCorrupt("INVALID_SLICE");
            return;
        }
        metrics.recordFrameReceived(length);

        RawPacketEnvelope envelope = new RawPacketEnvelope(
                java.util.Arrays.copyOfRange(payload, offset, offset + length),
                0,
                length,
                ingressNanos,
                java.util.Objects.requireNonNull(receivedAt),
                connectionId, capture
        );

        // Enqueue into lock-free ring buffer
        boolean queued = ringBuffer.offer(envelope);
        if (!queued) {
            // The buffer reports an overflow. This is an uninspected frame,
            // not evidence of malformed provider data.
            ownership.coverageLost(Reason.ADMISSION_REFUSED);
        }
    }

    @Override
    public IngestionStats getLiveIngestionStats() {
        return new IngestionStats(
                ringBuffer.size(),
                ringBuffer.capacity(),
                ringBuffer.droppedCount(),
                ((double) ringBuffer.size() / ringBuffer.capacity()) * 100.0
        );
    }
}