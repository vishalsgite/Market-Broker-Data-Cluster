package com.marketdata.ingestion.metrics;

import com.marketdata.ingestion.model.RawTickType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class MicrometerIngestionMetrics implements IngestionMetricsRecorder {

    private final MeterRegistry registry;
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.connectivity.ownership.LiveGatewayOwnership owner;
    private final Counter totalBytesReceived;
    private final Counter totalPacketsIngested;
    private final Counter unownedGatewayRejections;
    private final Counter unsupportedPackets;
    private final Counter corruptPackets;
    private final Counter queueOverflowRejections;
    private final Counter envelopeProcessingFailures;
    private final Counter laneSaturationRejections;
    private final Timer pipelineLatencyTimer;

    public MicrometerIngestionMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.unsupportedPackets = registry.counter("marketdata.ingestion.packets.unsupported");
        this.totalBytesReceived = Counter.builder("marketdata.ingestion.bytes.total")
                .description("Total binary bytes received from Kite WebSocket")
                .register(registry);

        this.totalPacketsIngested = Counter.builder("marketdata.ingestion.packets.total")
                .description("Total individual quote packets decoded successfully")
                .register(registry);

        this.unownedGatewayRejections = Counter.builder("marketdata.ingestion.gateway.unowned")
                .description("Raw frames rejected by the live gateway ownership boundary")
                .register(registry);

        this.corruptPackets = Counter.builder("marketdata.ingestion.packets.corrupt")
                .description("Total corrupted or malformed packets quarantined")
                .register(registry);

        this.queueOverflowRejections = Counter.builder("marketdata.ingestion.queue.overflow")
                .description("Raw frames rejected because the bounded ingestion queue was full (not a corrupt packet)")
                .register(registry);

        this.envelopeProcessingFailures = Counter.builder("marketdata.ingestion.envelope.processing_failures")
                .description("Envelopes that threw while decoding/routing within a drained batch; remaining batch members still processed")
                .register(registry);

        this.laneSaturationRejections = Counter.builder("marketdata.ingestion.lane.saturation")
                .description("Decoded packets that could not be submitted to their per-instrument ordering lane within the submit timeout")
                .register(registry);

        this.pipelineLatencyTimer = Timer.builder("marketdata.ingestion.latency")
                .description("End-to-end ingestion pipeline latency from socket to normalization")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }

    @Override
    public void recordFrameReceived(int byteLength) {
        totalBytesReceived.increment(byteLength);
    }

    @Override
    public void recordUnownedGatewayFrameRejected() {
        unownedGatewayRejections.increment();
    }

    @Override
    public void recordPacketIngested(RawTickType type) {
        totalPacketsIngested.increment();
        registry.counter("marketdata.ingestion.ticks.by_type", "type", type.name()).increment();
    }

    @Override
    public void recordUnsupportedPacket() {
        unsupportedPackets.increment();
    }

    @Override
    public void recordPacketCorrupt(String reason) {
        corruptPackets.increment();
        registry.counter("marketdata.ingestion.packets.corrupt.reasons", "reason", reason).increment();
    }

    @Override
    public void recordPipelineLatency(long latencyMicros) {
        pipelineLatencyTimer.record(latencyMicros, TimeUnit.MICROSECONDS);
    }

    @Override
    public void recordQueueOverflowRejection() {
        queueOverflowRejections.increment();
    }

    @Override
    public void recordEnvelopeProcessingFailure(String reason) {
        if (owner != null) owner.coverageLost();
        envelopeProcessingFailures.increment();
        registry.counter("marketdata.ingestion.envelope.processing_failures.reasons", "reason", reason).increment();
    }

    @Override
    public void recordLaneSaturationRejection(long instrumentToken) {
        if (owner != null) owner.coverageLost(
                com.marketdata.candle.reconstruction.CandleCoverageLedger.Reason.ADMISSION_REFUSED);
        laneSaturationRejections.increment();
    }
}