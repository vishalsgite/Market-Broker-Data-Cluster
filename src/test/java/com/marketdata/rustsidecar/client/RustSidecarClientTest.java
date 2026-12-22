package com.marketdata.rustsidecar.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit-level tests for {@link RustSidecarClient}'s correlation-id dispatcher against
 * a lightweight fake in-process TCP server (no real Rust binary / Kafka required).
 *
 * <p>These tests directly prove the Phase 2 mandate's core defect fix: an ambient
 * (non-reply) {@code Heartbeat} racing with a concurrently outstanding correlated
 * request must never be consumed in place of that request's real response, and the
 * pending-request table must reject new requests once it is at capacity rather than
 * growing unbounded or silently dropping work.</p>
 */
class RustSidecarClientTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private FakeSidecarServer server;
    private RustSidecarClient client;

    @AfterEach
    void tearDown() {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @Test
    void chunkedRepliesKeepSuffixAndRejectUnterminatedOrExcessInput() throws Exception {
        var lines=new RustSidecarClient.Lines();
        var text="x".repeat(16383);
        try(var reader=new java.io.BufferedReader(new java.io.StringReader(text+"\n\n{}\npartial"))){
            org.junit.jupiter.api.Assertions.assertEquals(text,lines.next(reader));
            org.junit.jupiter.api.Assertions.assertEquals("",lines.next(reader));
            org.junit.jupiter.api.Assertions.assertEquals("{}",lines.next(reader));
            org.junit.jupiter.api.Assertions.assertNull(lines.next(reader));
        }
        try(var reader=new java.io.BufferedReader(new java.io.StringReader("x".repeat(16*1024*1024+1)+"\n"))){
            org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class,
                    ()->new RustSidecarClient.Lines().next(reader));
        }
    }

    @Test
    @Timeout(10)
    void ambientHeartbeatDoesNotConsumeAConcurrentlyOutstandingRequestsResponse() throws Exception {
        server = FakeSidecarServer.start();
        List<SidecarMessage.Heartbeat> ambientHeartbeats = new ArrayList<>();
        client = RustSidecarClient.connect("127.0.0.1", server.port(), Duration.ofSeconds(5), mapper,
                msg -> { }, ambientHeartbeats::add);

        server.awaitConnection(Duration.ofSeconds(5));

        String requestId = RustSidecarClient.newRequestId();
        ControlMessage.GenerateSyntheticLoad request =
                new ControlMessage.GenerateSyntheticLoad(requestId, 5, "localhost:9092", "test-topic");

        // Fire a burst of ambient heartbeats (null correlation id) from the fake
        // server's write side WHILE the real request is in flight, then the real
        // response, racing the two in exactly the scenario the old shared-inbox
        // implementation mishandled.
        server.onLineReceived(line -> {
            for (int i = 0; i < 20; i++) {
                server.sendLine(ambientHeartbeatJson());
            }
            server.sendLine(batchResultJson(requestId, 5));
        });

        SidecarMessage response = client.sendAndAwait(requestId, request, Duration.ofSeconds(5));

        assertTrue(response instanceof SidecarMessage.BatchResult, "expected the real BatchResult, got: " + response);
        SidecarMessage.BatchResult batchResult = (SidecarMessage.BatchResult) response;
        assertEquals(requestId, batchResult.requestId());
        assertEquals(5, batchResult.requested());

        // Give the reader thread a moment to finish delivering the ambient heartbeats
        // queued ahead of the real response.
        Thread.sleep(200);
        assertTrue(ambientHeartbeats.size() >= 20,
                "all ambient heartbeats must still reach the dedicated callback, got only " + ambientHeartbeats.size());
        assertEquals(0, client.pendingRequestCount(), "the completed request must be removed from the pending table");
    }

    @Test
    @Timeout(10)
    void concurrentRequestsEachResolveToTheirOwnResponseEvenWhenInterleavedOnTheWire() throws Exception {
        server = FakeSidecarServer.start();
        client = RustSidecarClient.connect("127.0.0.1", server.port(), Duration.ofSeconds(5), mapper, msg -> { });
        server.awaitConnection(Duration.ofSeconds(5));

        String requestA = RustSidecarClient.newRequestId();
        String requestB = RustSidecarClient.newRequestId();

        // Reply to both requests out of order, interleaved with an ambient heartbeat,
        // only once both lines have actually been received.
        server.onLineReceived(line -> {
            synchronized (server) {
                server.receivedLines.add(line);
                if (server.receivedLines.size() == 2) {
                    server.sendLine(ambientHeartbeatJson());
                    server.sendLine(batchResultJson(requestB, 2));
                    server.sendLine(ambientHeartbeatJson());
                    server.sendLine(batchResultJson(requestA, 1));
                }
            }
        });

        AtomicReference<SidecarMessage> resultA = new AtomicReference<>();
        AtomicReference<SidecarMessage> resultB = new AtomicReference<>();
        Thread tA = new Thread(() -> {
            try {
                resultA.set(client.sendAndAwait(requestA,
                        new ControlMessage.GenerateSyntheticLoad(requestA, 1, "localhost:9092", "t"), Duration.ofSeconds(5)));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        Thread tB = new Thread(() -> {
            try {
                resultB.set(client.sendAndAwait(requestB,
                        new ControlMessage.GenerateSyntheticLoad(requestB, 2, "localhost:9092", "t"), Duration.ofSeconds(5)));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        tA.start();
        tB.start();
        tA.join(5000);
        tB.join(5000);

        assertNotNull(resultA.get());
        assertNotNull(resultB.get());
        assertEquals(1, ((SidecarMessage.BatchResult) resultA.get()).requested());
        assertEquals(requestA, ((SidecarMessage.BatchResult) resultA.get()).requestId());
        assertEquals(2, ((SidecarMessage.BatchResult) resultB.get()).requested());
        assertEquals(requestB, ((SidecarMessage.BatchResult) resultB.get()).requestId());
    }

    @Test
    @Timeout(10)
    void sendAndAwaitRejectsExplicitlyWhenPendingTableIsFull() throws Exception {
        server = FakeSidecarServer.start();
        // Never reply to anything; every request stays outstanding until the table fills.
        client = RustSidecarClient.connect("127.0.0.1", server.port(), Duration.ofSeconds(5), mapper, msg -> { });
        server.awaitConnection(Duration.ofSeconds(5));

        CountDownLatch blockersStarted = new CountDownLatch(RustSidecarClient.MAX_PENDING_REQUESTS);
        List<Thread> blockers = new ArrayList<>();
        for (int i = 0; i < RustSidecarClient.MAX_PENDING_REQUESTS; i++) {
            String id = RustSidecarClient.newRequestId();
            Thread t = new Thread(() -> {
                blockersStarted.countDown();
                try {
                    client.sendAndAwait(id, new ControlMessage.GenerateSyntheticLoad(id, 1, "b", "t"), Duration.ofSeconds(3));
                } catch (Exception ignored) {
                    // expected: these all time out since the fake server never replies
                }
            });
            t.setDaemon(true);
            blockers.add(t);
            t.start();
        }
        blockersStarted.await(5, TimeUnit.SECONDS);
        // Wait for the pending table to actually fill (sendAndAwait registers before blocking).
        long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        while (client.pendingRequestCount() < RustSidecarClient.MAX_PENDING_REQUESTS && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(RustSidecarClient.MAX_PENDING_REQUESTS, client.pendingRequestCount());

        String overflowId = RustSidecarClient.newRequestId();
        IOException thrown = assertThrows(IOException.class, () ->
                client.sendAndAwait(overflowId, new ControlMessage.GenerateSyntheticLoad(overflowId, 1, "b", "t"), Duration.ofSeconds(1)));
        assertTrue(thrown.getMessage().contains("pending-request table is full"), thrown.getMessage());

        for (Thread t : blockers) {
            t.join(4000);
        }
    }

    @Test
    @Timeout(10)
    void sendAndAwaitTimesOutExplicitlyWhenNoResponseArrivesWithinTheDeadline() throws Exception {
        server = FakeSidecarServer.start();
        // Deliberately never reply - the server accepts the connection and the
        // request line, but sends nothing back, simulating a hung/wedged sidecar.
        client = RustSidecarClient.connect("127.0.0.1", server.port(), Duration.ofSeconds(5), mapper, msg -> { });
        server.awaitConnection(Duration.ofSeconds(5));

        String requestId = RustSidecarClient.newRequestId();
        long start = System.nanoTime();
        IOException thrown = assertThrows(IOException.class, () -> client.sendAndAwait(requestId,
                new ControlMessage.GenerateSyntheticLoad(requestId, 1, "localhost:9092", "test-topic"),
                Duration.ofMillis(500)));
        long elapsedMillis = (System.nanoTime() - start) / 1_000_000;

        assertTrue(thrown.getMessage().contains("timed out"), thrown.getMessage());
        assertTrue(thrown.getMessage().contains(requestId) || thrown.getMessage().contains("GenerateSyntheticLoad"),
                "timeout message should identify what timed out: " + thrown.getMessage());
        assertTrue(elapsedMillis >= 450, "should have actually waited close to the requested timeout, took " + elapsedMillis + "ms");
        assertEquals(0, client.pendingRequestCount(), "a timed-out request must be removed from the pending table, not leaked");
    }

    private static String ambientHeartbeatJson() {
        return "{\"type\":\"Heartbeat\",\"in_reply_to_request_id\":null,\"uptime_ms\":1,\"packets_decoded\":0,"
                + "\"events_normalized\":0,\"rejected_unmapped\":0,\"rejected_invalid\":0,\"duplicate\":0,"
                + "\"published\":0,\"publish_errors\":0}";
    }

    private static String batchResultJson(String requestId, int requested) {
        return "{\"type\":\"BatchResult\",\"request_id\":\"" + requestId + "\",\"requested\":" + requested
                + ",\"published\":" + requested + ",\"duplicates\":0,\"rejected\":0,\"publish_errors\":0,"
                + "\"kafka_connect_error\":null}";
    }

    /** Minimal fake sidecar: accepts one connection, lets the test script replies per received line. */
    private static final class FakeSidecarServer implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final CountDownLatch connected = new CountDownLatch(1);
        private volatile Socket accepted;
        private volatile OutputStream out;
        private volatile java.util.function.Consumer<String> lineHandler = l -> { };
        private final ConcurrentLinkedQueue<String> receivedLines = new ConcurrentLinkedQueue<>();

        private FakeSidecarServer(ServerSocket serverSocket) {
            this.serverSocket = serverSocket;
        }

        static FakeSidecarServer start() throws IOException {
            ServerSocket ss = new ServerSocket(0);
            FakeSidecarServer server = new FakeSidecarServer(ss);
            Thread acceptThread = new Thread(server::acceptLoop, "fake-sidecar-accept");
            acceptThread.setDaemon(true);
            acceptThread.start();
            return server;
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        void onLineReceived(java.util.function.Consumer<String> handler) {
            this.lineHandler = handler;
        }

        void awaitConnection(Duration timeout) throws InterruptedException {
            assertTrue(connected.await(timeout.toMillis(), TimeUnit.MILLISECONDS), "fake server never got a connection");
        }

        synchronized void sendLine(String json) {
            try {
                out.write((json + "\n").getBytes(StandardCharsets.UTF_8));
                out.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }

        private void acceptLoop() {
            try {
                accepted = serverSocket.accept();
                out = accepted.getOutputStream();
                connected.countDown();
                BufferedReader reader = new BufferedReader(new InputStreamReader(accepted.getInputStream(), StandardCharsets.UTF_8));
                String line;
                while ((line = reader.readLine()) != null) {
                    lineHandler.accept(line);
                }
            } catch (IOException ignored) {
                // connection closed by test teardown
            }
        }

        @Override
        public void close() {
            try {
                if (accepted != null) {
                    accepted.close();
                }
                serverSocket.close();
            } catch (IOException ignored) {
                // best-effort
            }
        }
    }
}
