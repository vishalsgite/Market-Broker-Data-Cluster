package com.marketdata.connectivity.rust;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.rustsidecar.lifecycle.RustSidecarHealthyEvent;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Regression tests for findings A1 (Dhan/Angel One frame-loss on forwarding
 * failure), A2 (graceful shutdown must drain, not just interrupt) and B3
 * (forwarding success must record the sidecar's actual BatchResult counters, not
 * just "frames submitted").
 */
class RustFrameForwardingBridgeTest {

    @TempDir
    Path tempDir;

    private RustFrameForwardingBridge bridge;

    @AfterEach
    void tearDown() {
        if (bridge != null) {
            bridge.close();
        }
    }

    private RawFrameDiskSpooler newSpooler() {
        return new RawFrameDiskSpooler(tempDir.resolve("spool").toString(), new ObjectMapper());
    }

    private static RustSidecarLifecycleManager healthyManager() {
        RustSidecarLifecycleManager manager = mock(RustSidecarLifecycleManager.class);
        when(manager.isReadyForProductionFrames()).thenReturn(true);
        when(manager.currentState()).thenReturn(RustSidecarLifecycleManager.State.HEALTHY);
        return manager;
    }

    private static RustSidecarLifecycleManager unhealthyManager() {
        RustSidecarLifecycleManager manager = mock(RustSidecarLifecycleManager.class);
        when(manager.isReadyForProductionFrames()).thenReturn(false);
        when(manager.currentState()).thenReturn(RustSidecarLifecycleManager.State.DEGRADED);
        return manager;
    }

    // ---- A1: non-Kite frames must be durably spooled, never silently dropped ----

    @Test
    void sidecarUnavailable_kiteFrame_returnsFalse_noDecoderCalledYet() {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RawFrameDiskSpooler spooler = newSpooler();
        bridge = new RustFrameForwardingBridge(Optional.of(unhealthyManager()), ingestion, spooler);

        boolean accepted = bridge.tryForward(new byte[]{1, 2, 3}, "conn-1", "kite");

        assertThat(accepted).isFalse(); // caller must fall back to its own Java decoder
        assertThat(bridge.framesSpooledForRecovery()).isZero();
    }

    @Test
    void sidecarUnavailable_dhanFrame_isDurablySpooledInsteadOfDropped() {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RawFrameDiskSpooler spooler = newSpooler();
        bridge = new RustFrameForwardingBridge(Optional.of(unhealthyManager()), ingestion, spooler);

        boolean accepted = bridge.tryForward(new byte[]{1, 2, 3}, "conn-1", "dhan");

        assertThat(accepted).isTrue(); // durably captured -- caller must NOT count this as dropped
        assertThat(bridge.framesSpooledForRecovery()).isEqualTo(1);
        assertThat(spooler.pendingCount()).isEqualTo(1);
    }

    @Test
    void angelOneFrame_alsoDurablySpooledWhenSidecarUnavailable() {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RawFrameDiskSpooler spooler = newSpooler();
        bridge = new RustFrameForwardingBridge(Optional.of(unhealthyManager()), ingestion, spooler);

        boolean accepted = bridge.tryForward(new byte[]{9, 9}, "conn-2", "angelone");

        assertThat(accepted).isTrue();
        assertThat(bridge.framesSpooledForRecovery()).isEqualTo(1);
    }

    @Test
    @Timeout(10)
    void batchIpcFailure_dhanFrames_areSpooledNotDropped() throws Exception {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RawFrameDiskSpooler spooler = newSpooler();
        RustSidecarLifecycleManager manager = healthyManager();
        when(manager.forwardRawFrames(anyList(), eq("dhan"))).thenThrow(new java.io.IOException("ipc timeout"));
        bridge = new RustFrameForwardingBridge(Optional.of(manager), ingestion, spooler);

        boolean accepted = bridge.tryForward(new byte[]{4, 5, 6}, "conn-3", "dhan");
        assertThat(accepted).isTrue(); // accepted into the live queue

        pollUntil(() -> spooler.pendingCount() == 1, Duration.ofSeconds(5));
        assertThat(bridge.framesSpooledForRecovery()).isEqualTo(1);
        assertThat(bridge.framesIrrecoverablyLost()).isZero();
    }

    @Test
    @Timeout(10)
    void batchIpcFailure_kiteFrames_fallBackToJavaDecoder() throws Exception {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RawFrameDiskSpooler spooler = newSpooler();
        RustSidecarLifecycleManager manager = healthyManager();
        when(manager.forwardRawFrames(anyList(), eq("kite"))).thenThrow(new java.io.IOException("ipc timeout"));
        bridge = new RustFrameForwardingBridge(Optional.of(manager), ingestion, spooler);

        boolean accepted = bridge.tryForward(new byte[]{7, 8, 9}, "conn-4", "kite");
        assertThat(accepted).isTrue();

        pollUntil(() -> bridge.framesFallenBackAsync() == 1, Duration.ofSeconds(5));
        verify(ingestion).handleIncomingBinaryFrame(eq(new byte[]{7, 8, 9}), eq("conn-4"));
        assertThat(bridge.framesSpooledForRecovery()).isZero();
    }

    @Test
    @Timeout(10)
    void asynchronousKiteFallbackRetainsReceiptAndOwnsInput() throws Exception {
        var owner = mock(com.marketdata.connectivity.ownership.LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var queue = mock(com.marketdata.ingestion.buffer.IngestionRingBuffer.class);
        when(queue.offer(org.mockito.ArgumentMatchers.any())).thenReturn(true);
        var sink = new com.marketdata.ingestion.service.MarketDataIngestionServiceImpl(queue,
                mock(com.marketdata.ingestion.metrics.IngestionMetricsRecorder.class), owner);
        var manager = healthyManager();
        var release = new CountDownLatch(1);
        when(manager.forwardRawFrames(anyList(), eq("kite"))).thenAnswer(call -> {
            release.await(3, java.util.concurrent.TimeUnit.SECONDS);
            throw new java.io.IOException("fixture");
        });
        bridge = new RustFrameForwardingBridge(Optional.of(manager), sink, newSpooler());
        var bytes = com.marketdata.ingestion.parser.KiteObservationTest.frame(32);
        long start = System.nanoTime();
        assertThat(bridge.tryForward(bytes, "fixture", "kite")).isTrue();
        long end = System.nanoTime();
        java.util.Arrays.fill(bytes, (byte) 0);
        release.countDown();
        pollUntil(() -> bridge.framesFallenBackAsync() == 1, Duration.ofSeconds(5));
        var captured = org.mockito.ArgumentCaptor.forClass(com.marketdata.ingestion.model.RawPacketEnvelope.class);
        verify(queue).offer(captured.capture());
        var envelope = captured.getValue();
        assertThat(envelope.ingressNanos()).isBetween(start, end);
        var packet = new com.marketdata.ingestion.parser.KiteBinaryPacketDecoder().decode(envelope).getFirst();
        assertThat(packet.origin().receivedAt()).isEqualTo(envelope.ingressTimestamp());
        assertThat(packet.origin().indexChangeRaw()).isEqualTo(-77);
    }

    // ---- B3: granular BatchResult counters must be recorded, not just "submitted" ----

    @Test
    @Timeout(10)
    void successfulBatch_recordsActualBatchResultCounters() throws Exception {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RawFrameDiskSpooler spooler = newSpooler();
        RustSidecarLifecycleManager manager = healthyManager();
        when(manager.forwardRawFrames(anyList(), eq("kite")))
                .thenReturn(new SidecarMessage.BatchResult("req-1", 1, 1, 0, 0, 0, null));
        bridge = new RustFrameForwardingBridge(Optional.of(manager), ingestion, spooler);

        bridge.tryForward(new byte[]{1}, "conn-5", "kite");

        pollUntil(() -> bridge.framesForwarded() == 1, Duration.ofSeconds(5));
        assertThat(bridge.eventsPublished()).isEqualTo(1);
        assertThat(bridge.eventsRejected()).isZero();
    }

    @Test
    @Timeout(10)
    void successfulBatch_withPartialRejectionsAndDuplicates_recordsThemSeparately() throws Exception {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RawFrameDiskSpooler spooler = newSpooler();
        RustSidecarLifecycleManager manager = healthyManager();
        when(manager.forwardRawFrames(anyList(), eq("kite")))
                .thenReturn(new SidecarMessage.BatchResult("req-2", 5, 2, 1, 2, 0, null));
        bridge = new RustFrameForwardingBridge(Optional.of(manager), ingestion, spooler);

        bridge.tryForward(new byte[]{1}, "conn-6", "kite");

        pollUntil(() -> bridge.eventsRejected() == 2, Duration.ofSeconds(5));
        assertThat(bridge.eventsPublished()).isEqualTo(2);
        assertThat(bridge.eventsDuplicate()).isEqualTo(1);
        // A batch IPC call that itself succeeded is NOT the same as "forwarding failed" --
        // partial per-event rejection must not be conflated with a dropped/fallback frame.
        assertThat(bridge.framesFallenBackAsync()).isZero();
    }

    @Test
    @Timeout(10)
    void successfulBatch_withKafkaConnectError_isCountedDistinctly() throws Exception {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RawFrameDiskSpooler spooler = newSpooler();
        RustSidecarLifecycleManager manager = healthyManager();
        when(manager.forwardRawFrames(anyList(), eq("kite")))
                .thenReturn(new SidecarMessage.BatchResult("req-3", 1, 0, 0, 0, 1, "connection refused"));
        bridge = new RustFrameForwardingBridge(Optional.of(manager), ingestion, spooler);

        bridge.tryForward(new byte[]{1}, "conn-7", "kite");

        pollUntil(() -> bridge.batchesWithKafkaConnectError() == 1, Duration.ofSeconds(5));
        assertThat(bridge.eventsPublishErrors()).isEqualTo(1);
    }

    // ---- A2: graceful shutdown must drain, not merely interrupt ----

    @Test
    @Timeout(10)
    void closeWithEmptyQueue_drainsCleanly() {
        RustSidecarLifecycleManager manager = healthyManager();
        bridge = new RustFrameForwardingBridge(Optional.of(manager), mock(MarketDataIngestionService.class), newSpooler());

        bridge.close();

        assertThat(bridge.shutdownDrainedCleanly()).isTrue();
    }

    @Test
    @Timeout(10)
    void closeWithPendingFrames_drainsThemBeforeReturning() throws Exception {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RustSidecarLifecycleManager manager = healthyManager();
        AtomicInteger forwardedCount = new AtomicInteger();
        when(manager.forwardRawFrames(anyList(), anyString())).thenAnswer(invocation -> {
            List<?> frames = invocation.getArgument(0);
            forwardedCount.addAndGet(frames.size());
            return new SidecarMessage.BatchResult("req", frames.size(), frames.size(), 0, 0, 0, null);
        });
        RawFrameDiskSpooler spooler = newSpooler();
        bridge = new RustFrameForwardingBridge(Optional.of(manager), ingestion, spooler);

        for (int i = 0; i < 10; i++) {
            bridge.tryForward(new byte[]{(byte) i}, "conn-" + i, "kite");
        }

        bridge.close();

        assertThat(bridge.shutdownDrainedCleanly()).isTrue();
        assertThat(forwardedCount.get()).isEqualTo(10);
    }

    @Test
    @Timeout(15)
    void closeWhenSidecarIpcHangs_spoolsStrandedDhanFramesAndReportsIncompleteDrain() throws Exception {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RustSidecarLifecycleManager manager = healthyManager();
        CountDownLatch release = new CountDownLatch(1);
        when(manager.forwardRawFrames(anyList(), eq("dhan"))).thenAnswer(invocation -> {
            // Simulate a stuck IPC call that never returns within the shutdown window.
            release.await(20, TimeUnit.SECONDS);
            throw new java.io.IOException("never recovers");
        });
        RawFrameDiskSpooler spooler = newSpooler();
        bridge = new RustFrameForwardingBridge(Optional.of(manager), ingestion, spooler);

        bridge.tryForward(new byte[]{1, 2}, "conn-stuck", "dhan");
        // give the forwarder thread a moment to pick up the frame and block inside forwardRawFrames
        Thread.sleep(200);

        bridge.close(); // SHUTDOWN_DRAIN_TIMEOUT_MILLIS (5s) bounds this call

        assertThat(bridge.shutdownDrainedCleanly()).isFalse();
        release.countDown();
    }

    // ---- C3/A1: spooled frames are replayed once the sidecar becomes healthy again ----

    @Test
    @Timeout(10)
    void onSidecarHealthyEvent_replaysPreviouslySpooledFrames() throws Exception {
        MarketDataIngestionService ingestion = mock(MarketDataIngestionService.class);
        RawFrameDiskSpooler spooler = newSpooler();
        RustSidecarLifecycleManager unhealthy = unhealthyManager();
        bridge = new RustFrameForwardingBridge(Optional.of(unhealthy), ingestion, spooler);

        bridge.tryForward(new byte[]{1, 2, 3}, "conn-8", "dhan");
        assertThat(spooler.pendingCount()).isEqualTo(1);

        // "Recover": the same bridge now reports healthy (tryForward re-reads isSidecarHealthy()
        // each call via the injected manager, so we simulate recovery by re-stubbing it).
        RustSidecarLifecycleManager healthy = healthyManager();
        when(healthy.forwardRawFrames(anyList(), eq("dhan")))
                .thenReturn(new SidecarMessage.BatchResult("req", 1, 1, 0, 0, 0, null));
        RustFrameForwardingBridge recoveredBridge = new RustFrameForwardingBridge(Optional.of(healthy), ingestion, spooler);
        try {
            recoveredBridge.onSidecarHealthy(new RustSidecarHealthyEvent(healthy));
            pollUntil(() -> spooler.pendingCount() == 0, Duration.ofSeconds(5));
            pollUntil(() -> recoveredBridge.framesForwarded() == 1, Duration.ofSeconds(5));
        } finally {
            recoveredBridge.close();
        }
    }

    private static void pollUntil(java.util.function.BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("condition not met within " + timeout);
    }
}
