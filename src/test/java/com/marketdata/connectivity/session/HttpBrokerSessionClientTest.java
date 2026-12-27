package com.marketdata.connectivity.session;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HttpBrokerSessionClientTest {
    private final MutableClock clock = new MutableClock();
    private final AtomicInteger credentialReads = new AtomicInteger();
    private HttpServer server;
    private HttpBrokerSessionClient client;
    private volatile boolean trailingView;
    private volatile String mismatchedBinding;
    private volatile String additionalScope = "";
    private volatile boolean historical;
    private volatile boolean rotateOnRead;
    private volatile Instant usableUntil;
    private final java.util.List<String> generations = new java.util.concurrent.CopyOnWriteArrayList<>();
    private volatile int statusCode = 200;
    private final java.util.concurrent.CountDownLatch waiting=new java.util.concurrent.CountDownLatch(1);
    private final java.util.concurrent.CountDownLatch release=new java.util.concurrent.CountDownLatch(1);
    private volatile String account = "FIX123";
    private volatile String apiKey = "fixture-app-key";
    private volatile String state = "ACTIVE";
    private volatile long revision = 2;
    private volatile long generation = 1;
    private volatile Instant validation = clock.instant();
    private volatile Instant expiry = clock.instant().plusSeconds(50);

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/v1/kite", exchange -> {
            try (exchange) {
                byte[] body = new byte[0];
                int code = statusCode;
                if (code == -1) {
                    waiting.countDown();
                    try { release.await(15,java.util.concurrent.TimeUnit.SECONDS); }
                    catch (InterruptedException stop) { Thread.currentThread().interrupt(); }
                    return;
                }
                var uri = exchange.getRequestURI();
                if (uri.getPath().endsWith("/recheck")) {
                    code = 204;
                } else if (code == 200) {
                    String status = version();
                    if (mismatchedBinding != null) {
                        status = status.replace("\"" + mismatchedBinding + "\"", "\"other\"");
                    }
                    if (uri.getPath().endsWith("/credentials")) {
                        credentialReads.incrementAndGet();
                        generations.add(uri.getQuery());
                        if (rotateOnRead) {
                            rotateOnRead = false;
                            generation++;
                            revision++;
                            exchange.sendResponseHeaders(409, -1);
                            return;
                        }
                        status = "{\"status\":" + status + ",\"apiKey\":\"" + apiKey + "\",\"accessToken\":\"fixture-token\"}";
                    }
                    if (historical) status = status.replace("\"mbdc\"", "\"mbdc-history\"")
                            .replace("\"socketSlots\":1", "\"socketSlots\":0");
                    if (trailingView) status += "{}";
                    body = status.getBytes(StandardCharsets.UTF_8);
                }
                exchange.sendResponseHeaders(code, body.length == 0 ? -1 : body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        var settings = new BrokerSessionProperties(URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                "mbdc", "fixture_mbdc_token_000000000000000", "fixture", "FIX123", "fixture-app", true,
                Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofSeconds(10), Duration.ofSeconds(6),
                Duration.ZERO, Duration.ofSeconds(1));
        client = new HttpBrokerSessionClient(settings, "fixture-app-key", JsonMapper.builder().findAndAddModules().build(),
                clock, HttpClient.newHttpClient());
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void startupUsesLatestGenerationAndReconcilesAfterMissingAndStaleResponses() {
        assertTrue(client.current().isEmpty());
        client.poll();
        assertEquals(1, client.current().orElseThrow().generation());
        assertEquals(expiry, client.status().expiresAt());

        generation = 3;
        revision = 8;
        client.poll();
        assertEquals(3, client.current().orElseThrow().generation());

        generation = 2;
        revision = 7;
        client.poll();
        client.reportTokenRejection(2);
        assertEquals(3, client.current().orElseThrow().generation());
        assertEquals(2, credentialReads.get());
    }

    @Test
    void outageIsBoundedByContactAgeValidationAgeAndHardExpiry() {
        client.poll();
        statusCode = 503;
        client.poll();
        assertEquals("BSS_UNAVAILABLE_CACHED", client.status().state());
        clock.advance(6);
        assertTrue(client.current().isEmpty());

        statusCode = 200;
        revision++;
        validation = clock.instant();
        expiry = clock.instant().plusSeconds(2);
        client.poll();
        assertTrue(client.current().isPresent());
        clock.advance(2);
        assertTrue(client.current().isEmpty());
        assertEquals("EXPIRED", client.status().state());

        expiry = clock.instant().plusSeconds(50);
        revision++;
        clock.advance(8);
        client.poll();
        assertTrue(client.current().isEmpty());
    }

    @Test
    void knownInvalidationAndUnauthorizedResponsesWithdrawTheCache() {
        client.poll();
        state = "INVALID";
        revision++;
        client.poll();
        assertTrue(client.current().isEmpty());
        statusCode = 503;
        client.poll();
        assertTrue(client.current().isEmpty());

        state = "ACTIVE";
        revision++;
        statusCode = 200;
        client.poll();
        assertTrue(client.current().isPresent());
        statusCode = 403;
        client.poll();
        assertTrue(client.current().isEmpty());
        assertEquals("BSS_ACCESS_DENIED", client.status().state());
    }

    @Test
    void mismatchedAccountAndApiApplicationKeyNeverLoadUsableCredentials() {
        account = "OTHER123";
        client.poll();
        assertEquals(0, credentialReads.get());
        assertEquals("BINDING_MISMATCH", client.status().state());
        account = "FIX123";
        apiKey = "different-api-key";
        client.poll();
        assertEquals(1, credentialReads.get());
        assertTrue(client.current().isEmpty());
        assertEquals("BINDING_MISMATCH", client.status().state());
    }

    @Test
    void ambiguousAccountInSuccessfulResponseCannotQualify() {
        additionalScope = "\"account\":\"unrelated\",";
        client.poll();
        assertTrue(client.current().isEmpty());
        assertEquals(0, credentialReads.get());
    }

    @Test
    void secondDocumentCannotBeIgnored() {
        trailingView = true;
        client.poll();
        assertTrue(client.current().isEmpty());
        assertEquals(0, credentialReads.get());
    }

    @Test
    void startupTimeoutDoesNotInventAuthorityAndNextPollCanRecover() throws Exception {
        statusCode=-1;
        try {
            var poll=java.util.concurrent.CompletableFuture.runAsync(client::poll);
            assertTrue(waiting.await(5,java.util.concurrent.TimeUnit.SECONDS));
            poll.get(8,java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(client.current().isEmpty());
            assertEquals(0,credentialReads.get());
        } finally { release.countDown(); }
        statusCode=200;
        client.poll();
        assertTrue(client.isUsable(1));
    }

    @Test
    void repeatedMetadataAndInitialOutage() {
        statusCode = 503;
        client.poll();
        assertTrue(client.current().isEmpty());
        statusCode = 200;
        for (int i=0;i<10;i++) {
            client.poll();
            assertTrue(client.isUsable(1));
        }
        assertEquals(1, credentialReads.get());
    }

    @Test
    void explicitKiteHistoryRemainsIndependentOfDhanLiveSelection() {
        historical = true;
        var settings = new BrokerSessionProperties(URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                "mbdc-history", "fixture_history_" + "v".repeat(32), "fixture", "FIX123", "fixture-app", true,
                Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofSeconds(10), Duration.ofSeconds(6),
                Duration.ZERO, Duration.ofSeconds(1));
        var app = org.mockito.Mockito.mock(com.marketdata.config.application.ApplicationProperties.class,
                org.mockito.Mockito.RETURNS_DEEP_STUBS);
        org.mockito.Mockito.when(app.provider().kite().apiKey()).thenReturn("fixture-app-key");
        org.mockito.Mockito.when(app.provider().historicalSelection()).thenReturn("kite");
        org.mockito.Mockito.when(app.historical().enabled()).thenReturn(true);
        org.mockito.Mockito.when(app.provider().kite().historicalApiEnabled()).thenReturn(true);
        var history = new HttpBrokerSessionClient(settings, app, JsonMapper.builder().findAndAddModules().build(), clock);
        for (var c : java.util.List.of(history,client)) {
            org.springframework.test.util.ReflectionTestUtils.setField(c, "liveSelection", "DHAN");
            c.poll();
            assertFalse(c.claimSockets(1));
        }
        assertTrue(history.current().isPresent());
        assertTrue(client.current().isEmpty());
        assertEquals(1, credentialReads.get());
    }

    @Test
    void replacementBetweenMetadataAndCredentialReadRequiresFreshStatus() {
        rotateOnRead = true;
        client.poll();
        assertEquals("SESSION_CHANGED", client.status().state());
        assertTrue(client.current().isEmpty());
        assertFalse(client.isUsable(1));
        assertFalse(client.isUsable(2));
        assertEquals(java.util.List.of("generation=1"), generations);
        client.poll();
        assertEquals(java.util.List.of("generation=1", "generation=2"), generations);
        assertEquals(new UUID(0, 2), client.current().orElseThrow().sessionId());
        assertTrue(client.isUsable(2));
        assertFalse(client.isUsable(1));
    }

    @Test
    void outageCannotExceedAnyIndependentDeadline() {
        // Last successful contact +6, validation +10, explicit usableUntil and hard expiry.
        for (String first : java.util.List.of("contact", "validation", "server", "hard")) {
            statusCode = 200;
            generation++;
            revision++;
            validation = clock.instant().minusSeconds(first.equals("validation") ? 7 : 0);
            usableUntil = clock.instant().plusSeconds(first.equals("server") ? 3 : 50);
            expiry = clock.instant().plusSeconds(first.equals("hard") ? 3 : 50);
            client.poll();
            statusCode = 503;
            client.poll();
            clock.advance(first.equals("contact") ? 5 : 2);
            assertTrue(client.isUsable(generation), first);
            clock.advance(1);
            assertFalse(client.isUsable(generation), first);
            assertTrue(client.current().isEmpty(), first);
        }
    }

    @Test
    void mismatchedScopeCannotKeepAPreviouslyUsableGrant() {
        for (String binding : java.util.List.of("fixture", "KITE", "FIX123", "fixture-app")) {
            mismatchedBinding = null;
            client.poll();
            assertTrue(client.isUsable(generation));
            int reads = credentialReads.get();
            mismatchedBinding = binding;
            client.poll();
            assertTrue(client.current().isEmpty(), binding);
            assertEquals("BINDING_MISMATCH", client.status().state(), binding);
            assertEquals(reads, credentialReads.get(), binding);
        }
    }

    @Test
    void olderRevisionCannotExtendTheAuthorizedGeneration() {
        generation = 2;
        revision = 8;
        usableUntil = clock.instant().plusSeconds(3);
        client.poll();
        assertTrue(client.isUsable(2));
        revision = 7;
        usableUntil = expiry;
        clock.advance(1);
        client.poll();
        assertEquals(new UUID(0, 2), client.current().orElseThrow().sessionId());
        generation = 1;
        revision = 6;
        clock.advance(1);
        client.poll();
        assertTrue(client.isUsable(2));
        assertFalse(client.isUsable(1));
        clock.advance(1);
        assertTrue(client.current().isEmpty());
        assertEquals(java.util.List.of("generation=2"), generations);
    }

    private String version() {
        return """
                {"consumerId":"mbdc","socketSlots":1,"session":{
                  "scope":{"owner":"fixture","provider":"KITE","account":"%s","application":"fixture-app"},
                  "revision":%d,"generation":%d,"sessionId":"%s","state":"%s",
                  "expiresAt":"%s","validatedAt":"%s","usableUntil":"%s","usable":%b}}
                """.formatted(account, revision, generation, new UUID(0, generation), state, expiry, validation,
                usableUntil == null ? expiry : usableUntil,
                "ACTIVE".equals(state)).replace("\"scope\":{", "\"scope\":{" + additionalScope);
    }

    private static final class MutableClock extends Clock {
        private Instant now = Instant.parse("2026-12-18T03:45:00Z");
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }
        @Override public Instant instant() { return now; }
        void advance(int seconds) { now = now.plusSeconds(seconds); }
    }
}
