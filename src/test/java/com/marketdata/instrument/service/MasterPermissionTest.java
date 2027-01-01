package com.marketdata.instrument.service;

import com.marketdata.instrument.provider.KiteInstrumentProvider;
import com.marketdata.instrument.scheduler.InstrumentMasterScheduler;
import com.marketdata.instrument.repository.InstrumentRepository;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class MasterPermissionTest {
    @Test void referenceGrantIsIndependentOfTheSocketRole() throws Exception {
        var hits = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/fixture", exchange -> {
            hits.incrementAndGet();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try (var http = HttpClient.newHttpClient()) {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/fixture";
            String until = Instant.now().plusSeconds(3600).toString();
            for (var grant : new String[]{"", "2020-01-01T00:00:00Z", until}) {
                var provider = new KiteInstrumentProvider(url, grant.equals(until) ? "DHAN" : "KITE", grant, http);
                var db = mock(InstrumentRepository.class);
                var service = new InstrumentMasterServiceImpl(provider, null, null, db, null, null);
                for (int cycle = 0; cycle < 2; cycle++) {
                    service.initializeCacheOnStartup();
                    new InstrumentMasterScheduler(service).scheduleDailyMasterDownload();
                }
                assertThrows(org.springframework.web.server.ResponseStatusException.class, service::syncMasterDaily);
                assertThrows(RuntimeException.class, provider::downloadInstrumentsStream);
                verify(db, never()).createMasterVersion(any());
            }
            assertEquals(0, hits.get());
            var approved = new KiteInstrumentProvider(url, "KITE", until, http);
            try (var input = approved.downloadInstrumentsStream()) {
                assertEquals(-1, input.read());
            }
            assertEquals(1, hits.get());
            assertThrows(java.time.format.DateTimeParseException.class,
                    () -> new KiteInstrumentProvider(url, "KITE", "invalid", http));
        } finally {
            server.stop(0);
        }
    }
}
