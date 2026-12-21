package com.marketdata.ingestion.pipeline;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.service.MarketDataIngestionServiceImpl;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.ingestion.parser.PacketDecoder;
import com.marketdata.ingestion.routing.InstrumentPartitionRouter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.connectivity.websocket.WebSocketFrameListener;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;

import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * Verifies the mandate Section 3.3 batch exception isolation fix: a failure in any
 * single envelope within a drained batch must not cause the loss of any other
 * envelope in that batch, regardless of the failing envelope's position.
 */
class IngestionWorkerBatchIsolationTest {

    private static final int LANE_COUNT = 4;
    private static final long LANE_SUBMIT_TIMEOUT_MILLIS = 500;

    private ExecutorService dispatcherExecutor;
    private IngestionWorker dispatcher;
    private InstrumentPartitionRouter router;

    @AfterEach
    void tearDown() {
        if (dispatcher != null) {
            dispatcher.stop();
        }
        if (dispatcherExecutor != null) {
            dispatcherExecutor.shutdownNow();
        }
        if (router != null) {
            router.stop(2000);
        }
    }

    @Test
    void firstEnvelopeFailsRemainingBatchStillProcessed() {
        runScenario(5, Set.of(0));
    }

    @Test
    void middleEnvelopeFailsRemainingBatchStillProcessed() {
        runScenario(5, Set.of(2));
    }

    @Test
    void lastEnvelopeFailsRemainingBatchStillProcessed() {
        runScenario(5, Set.of(4));
    }

    @Test
    void multipleEnvelopesFailRemainingBatchStillProcessed() {
        runScenario(8, Set.of(0, 3, 6, 7));
    }

    @Test
    void decodeFailureAnalogousToSerializationFailureIsIsolated() {
        // A decoder exception (malformed/undecodable bytes) must be treated the same
        // as any other per-envelope failure: isolated, counted, remaining envelopes
        // unaffected.
        runScenario(6, Set.of(1, 4));
    }

    @Test
    void routeFailureAnalogousToDownstreamSendFailureIsIsolated() {
        // Simulates a downstream send failure (e.g. Kafka) surfacing as an exception
        // from the adapter during routing, rather than from the decoder.
        int envelopeCount = 5;
        Set<Integer> failingAdapterIndices = Set.of(2);

        TestRingBuffer ringBuffer = new TestRingBuffer();
        CountDownLatch accountedLatch = new CountDownLatch(envelopeCount);
        RecordingMetrics metrics = new RecordingMetrics(accountedLatch);
        CopyOnWriteArrayList<Long> delivered = new CopyOnWriteArrayList<>();

        FailingOnRouteAdapter adapter = new FailingOnRouteAdapter(failingAdapterIndices, delivered, accountedLatch);
        router = new InstrumentPartitionRouter(LANE_COUNT, 256, LANE_SUBMIT_TIMEOUT_MILLIS, adapter, metrics);
        router.start();

        PacketDecoder decoder = envelope -> List.of(singlePacketFor(envelopeIndexOf(envelope)));

        for (int i = 0; i < envelopeCount; i++) {
            ringBuffer.offer(envelopeFor(i));
        }

        startDispatcher(ringBuffer, decoder, metrics);

        awaitLatch(accountedLatch);

        assertEquals(envelopeCount - failingAdapterIndices.size(), delivered.size(),
                "every envelope not targeted for adapter failure must still be delivered");
        assertEquals(failingAdapterIndices.size(), metrics.lanRouteFailures.get(),
                "adapter failures must be recorded, not silently swallowed");
    }

    @Test
    void shutdownDuringProcessingDoesNotLoseInFlightEnvelopes() throws InterruptedException {
        int envelopeCount = 20;
        TestRingBuffer ringBuffer = new TestRingBuffer();
        CountDownLatch accountedLatch = new CountDownLatch(envelopeCount);
        RecordingMetrics metrics = new RecordingMetrics(accountedLatch);
        CopyOnWriteArrayList<Long> delivered = new CopyOnWriteArrayList<>();

        RecordingAdapter adapter = new RecordingAdapter(delivered, accountedLatch);
        router = new InstrumentPartitionRouter(LANE_COUNT, 256, LANE_SUBMIT_TIMEOUT_MILLIS, adapter, metrics);
        router.start();

        PacketDecoder decoder = envelope -> List.of(singlePacketFor(envelopeIndexOf(envelope)));

        for (int i = 0; i < envelopeCount; i++) {
            ringBuffer.offer(envelopeFor(i));
        }

        startDispatcher(ringBuffer, decoder, metrics);

        // Request graceful shutdown almost immediately; the dispatcher/lanes must
        // still drain everything already queued rather than discarding it.
        dispatcher.stop();

        awaitLatch(accountedLatch);
        assertEquals(envelopeCount, delivered.size(), "graceful shutdown must drain all queued envelopes, not lose them");
    }

    private void runScenario(int envelopeCount, Set<Integer> failingIndices) {
        TestRingBuffer ringBuffer = new TestRingBuffer();
        // Sized to every envelope's terminal outcome (success delivery OR recorded
        // failure), not just successes - both paths are asynchronous (decode failure
        // happens on the dispatcher thread, successful delivery happens on an
        // independent lane thread) and the test must not assert before every
        // envelope has reached SOME terminal, observable state.
        CountDownLatch accountedLatch = new CountDownLatch(envelopeCount);
        RecordingMetrics metrics = new RecordingMetrics(accountedLatch);
        CopyOnWriteArrayList<Long> delivered = new CopyOnWriteArrayList<>();
        RecordingAdapter adapter = new RecordingAdapter(delivered, accountedLatch);

        router = new InstrumentPartitionRouter(LANE_COUNT, 256, LANE_SUBMIT_TIMEOUT_MILLIS, adapter, metrics);
        router.start();

        PacketDecoder decoder = envelope -> {
            int index = envelopeIndexOf(envelope);
            if (failingIndices.contains(index)) {
                throw new RuntimeException("Simulated decode failure for envelope " + index);
            }
            return List.of(singlePacketFor(index));
        };

        for (int i = 0; i < envelopeCount; i++) {
            ringBuffer.offer(envelopeFor(i));
        }

        startDispatcher(ringBuffer, decoder, metrics);

        awaitLatch(accountedLatch);

        assertEquals(envelopeCount - failingIndices.size(), delivered.size(),
                "every non-failing envelope in the batch must still be delivered, regardless of failure position");
        assertEquals(failingIndices.size(), metrics.envelopeFailures.get(),
                "each failing envelope must be recorded as an isolated processing failure");

        List<Long> expectedTokens = new java.util.ArrayList<>();
        for (int i = 0; i < envelopeCount; i++) {
            if (!failingIndices.contains(i)) {
                expectedTokens.add((long) i);
            }
        }
        assertTrue(delivered.containsAll(expectedTokens),
                "the exact set of non-failing envelope packets must have been delivered");
    }

    @Test
    void corruptKiteFrameCannotDispatchItsValidPrefix() {
        var metrics = new RecordingMetrics(new CountDownLatch(0));
        var queue = new TestRingBuffer();
        var delivered = new CopyOnWriteArrayList<Long>();
        router = new InstrumentPartitionRouter(1, 256, LANE_SUBMIT_TIMEOUT_MILLIS,
                new RecordingAdapter(delivered, new CountDownLatch(0)), metrics);
        router.start();
        var ownership = org.mockito.Mockito.mock(LiveGatewayOwnership.class);
        org.mockito.Mockito.when(ownership.acceptsLiveWork()).thenReturn(true);
        var service = new MarketDataIngestionServiceImpl(queue, metrics, ownership);
        var hex = java.util.HexFormat.of();
        var control = hex.parseHex("000100080000000100000064");
        service.handleIncomingBinarySlice(control, Integer.MAX_VALUE, 2, "test");
        service.handleIncomingBinaryFrame(hex.parseHex("000200080000000100000064"), "test");
        service.handleIncomingBinaryFrame(hex.parseHex("000200080000000100000064000800"), "test");
        service.handleIncomingBinaryFrame(hex.parseHex("000100080000000100000064ff"), "test");
        service.handleIncomingBinaryFrame(control, "test");
        dispatcher = new IngestionWorker(queue, new KiteBinaryPacketDecoder(metrics), router, metrics);
        dispatcher.stop();
        dispatcher.run(); // deterministically drain all envelopes before closing the lane
        router.stop(2000);
        router = null;
        assertEquals(List.of(1L), delivered);
        assertEquals(List.of("INVALID_SLICE", "MISSING_PACKET_LENGTH", "TRUNCATED_PACKET", "TRAILING_BYTES"),
                metrics.corrupt);
        assertEquals(0, metrics.envelopeFailures.get());
    }

    @Test
    void twoLtpThenFullRejectsAll207PrefixesAtDecodeAndBothIngressGates() {
        // Build independently of the decoder test helpers. Two LTPs precede one FULL.
        ByteBuffer wire = ByteBuffer.allocate(208).order(ByteOrder.BIG_ENDIAN);
        wire.putShort((short) 3);
        wire.putShort((short) 8).putInt(101).putInt(10001);
        wire.putShort((short) 8).putInt(102).putInt(10002);
        wire.putShort((short) 184).putInt(103).putInt(10003);
        for (int field : new int[]{4, 10000, 17, 5, 6, 9900, 10100, 9800, 9850,
                1766999900, 90, 100, 80, 1767000000}) {
            wire.putInt(field);
        }
        for (int rank = 0; rank < 10; rank++) {
            wire.putInt(10 + rank).putInt(rank < 5 ? 10002 - rank : 9999 + rank)
                    .putShort((short) 1).putShort((short) 0);
        }
        assertEquals(208, wire.position());
        byte[] frame = wire.array();
        var expected = List.of(101L, 102L, 103L);
        var decoder = new KiteBinaryPacketDecoder();
        var queue = new TestRingBuffer();
        var metrics = new RecordingMetrics(new CountDownLatch(0));
        var delivered = new CopyOnWriteArrayList<Long>();
        router = new InstrumentPartitionRouter(1, 256, LANE_SUBMIT_TIMEOUT_MILLIS,
                new RecordingAdapter(delivered, new CountDownLatch(0)), metrics);
        router.start();
        var ownership = mock(LiveGatewayOwnership.class);
        when(ownership.acceptsLiveWork()).thenReturn(true);
        var service = new MarketDataIngestionServiceImpl(queue, metrics, ownership);
        var socket = mock(WebSocket.class);
        var connection = new WebSocketConnection(ConnectionIdentifier.primary());
        connection.setSocket(socket);
        var bridge = mock(RustFrameForwardingBridge.class);
        when(bridge.tryForward(any(), any(), any())).thenReturn(true);
        var listener = new WebSocketFrameListener(connection, service, mock(HeartbeatMonitor.class),
                mock(WebSocketLivenessHealthIndicator.class), () -> {}, bridge);

        for (int length = 1; length < frame.length; length++) {
            var slice = new RawPacketEnvelope(frame, 0, length, 17, Instant.EPOCH, "test");
            assertTrue(decoder.decode(slice).isEmpty(), "prefix length " + length);
            assertEquals(expected, decoder.decode(RawPacketEnvelope.wrap(frame, "test"))
                    .stream().map(RawQuotePacket::instrumentToken).toList(), "recovery after " + length);
            service.handleIncomingBinarySlice(frame, 0, length, "test");
            listener.onBinary(socket, ByteBuffer.wrap(frame, 0, length), true);
        }
        listener.onBinary(socket, ByteBuffer.wrap(frame), true);
        verify(bridge).tryForward(eq(new byte[]{0}), any(), eq("kite"));
        verify(bridge).tryForward(eq(frame), any(), eq("kite"));
        verifyNoMoreInteractions(bridge);

        service.handleIncomingBinaryFrame(frame, "test");
        dispatcher = new IngestionWorker(queue, new KiteBinaryPacketDecoder(metrics), router, metrics);
        dispatcher.stop();
        dispatcher.run();
        router.stop(2000);
        router = null;
        assertEquals(2 * 206, metrics.corrupt.size()); // one byte is a heartbeat on both paths
        assertEquals(0, metrics.envelopeFailures.get());
        assertEquals(expected, delivered);
    }

    private void startDispatcher(TestRingBuffer ringBuffer, PacketDecoder decoder, RecordingMetrics metrics) {
        dispatcher = new IngestionWorker(ringBuffer, decoder, router, metrics);
        dispatcherExecutor = Executors.newSingleThreadExecutor();
        dispatcherExecutor.submit(dispatcher);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS), "expected envelopes were not fully processed within timeout");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    /** Encodes the envelope's logical index into its connectionId for test traceability. */
    private static RawPacketEnvelope envelopeFor(int index) {
        byte[] payload = new byte[]{(byte) index};
        return new RawPacketEnvelope(payload, 0, 1, System.nanoTime(), Instant.now(), "idx-" + index);
    }

    private static int envelopeIndexOf(RawPacketEnvelope envelope) {
        return Integer.parseInt(envelope.connectionId().substring("idx-".length()));
    }

    private static RawQuotePacket singlePacketFor(int index) {
        // Distinct instrument token per envelope index keeps lane assignment
        // irrelevant to this test's assertions (each envelope's packet is
        // independent).
        return new RawQuotePacket(
                index, RawTickType.LTP, 10000, 1, 10000, 500,
                0, 0, 9900, 10100, 9800, 9950, 0, 0, 0,
                Instant.now(), null, null, System.nanoTime()
        );
    }

    private static class TestRingBuffer implements IngestionRingBuffer {
        private final LinkedBlockingDeque<RawPacketEnvelope> queue = new LinkedBlockingDeque<>();

        @Override
        public boolean offer(RawPacketEnvelope envelope) {
            return queue.offer(envelope);
        }

        @Override
        public int drainTo(List<RawPacketEnvelope> targetBatch, int maxElements) {
            return queue.drainTo(targetBatch, maxElements);
        }

        @Override
        public int size() {
            return queue.size();
        }

        @Override
        public int capacity() {
            return Integer.MAX_VALUE;
        }

        @Override
        public long droppedCount() {
            return 0;
        }
    }

    private static class RecordingMetrics implements IngestionMetricsRecorder {
        final AtomicInteger envelopeFailures = new AtomicInteger();
        final AtomicInteger lanRouteFailures = new AtomicInteger();
        private final CountDownLatch accountedLatch;

        RecordingMetrics(CountDownLatch accountedLatch) {
            this.accountedLatch = accountedLatch;
        }

        @Override
        public void recordFrameReceived(int byteLength) {}

        @Override
        public void recordPacketIngested(RawTickType type) {}

        @Override
        public void recordPacketCorrupt(String reason) { corrupt.add(reason); }

        final List<String> corrupt = new CopyOnWriteArrayList<>();

        @Override
        public void recordPipelineLatency(long latencyMicros) {}

        @Override
        public void recordQueueOverflowRejection() {}

        @Override
        public void recordEnvelopeProcessingFailure(String reason) {
            if ("lane_route_failure".equals(reason)) {
                lanRouteFailures.incrementAndGet();
            } else {
                envelopeFailures.incrementAndGet();
            }
            accountedLatch.countDown();
        }

        @Override
        public void recordLaneSaturationRejection(long instrumentToken) {}
    }

    private static class RecordingAdapter implements com.marketdata.ingestion.adapter.MarketDataAdapter {
        private final CopyOnWriteArrayList<Long> delivered;
        private final CountDownLatch latch;

        RecordingAdapter(CopyOnWriteArrayList<Long> delivered, CountDownLatch latch) {
            this.delivered = delivered;
            this.latch = latch;
        }

        @Override
        public void routeRawPacket(RawQuotePacket rawPacket) {
            delivered.add(rawPacket.instrumentToken());
            latch.countDown();
        }
    }

    private static class FailingOnRouteAdapter implements com.marketdata.ingestion.adapter.MarketDataAdapter {
        private final Set<Integer> failingIndices;
        private final CopyOnWriteArrayList<Long> delivered;
        private final CountDownLatch latch;

        FailingOnRouteAdapter(Set<Integer> failingIndices, CopyOnWriteArrayList<Long> delivered, CountDownLatch latch) {
            this.failingIndices = failingIndices;
            this.delivered = delivered;
            this.latch = latch;
        }

        @Override
        public void routeRawPacket(RawQuotePacket rawPacket) {
            int index = (int) rawPacket.instrumentToken();
            if (failingIndices.contains(index)) {
                throw new RuntimeException("Simulated downstream send failure for packet " + index);
            }
            delivered.add(rawPacket.instrumentToken());
            latch.countDown();
        }
    }
}
