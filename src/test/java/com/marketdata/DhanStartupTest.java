package com.marketdata;

import com.marketdata.connectivity.dhan.DhanExchangeSegment;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.dhan.DhanGateway;
import com.marketdata.dhan.DhanReadiness;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import java.io.*;
import java.net.http.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.*;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Select the real gateway through Boot. Replace only outbound broker I/O before readiness. */
@SpringBootTest(properties = {
        "marketdata.live.role=GATEWAY", "marketdata.broker-session.base-url=",
        "marketdata.broker-session.allow-insecure-mock=true",
        "marketdata.provider.live-selection=DHAN", "marketdata.provider.kite.api-key=",
        "marketdata.provider.kite.historical-api-enabled=false",
        "marketdata.provider.kite.instruments-url=http://127.0.0.1:1",
        "marketdata.provider.kite.historical-base-url=http://127.0.0.1:1",
        "marketdata.provider.kite.websocket-url=ws://127.0.0.1:1",
        "marketdata.provider.dhan.live-feed-enabled=true",
        "marketdata.provider.dhan.enabled=false",
        "marketdata.provider.dhan.rolling-option-enabled=false",
        "marketdata.provider.dhan.instruments-url=http://127.0.0.1:1/test.csv",
        "marketdata.provider.dhan.client-id=111", "marketdata.provider.dhan.access-token=test",
        "marketdata.provider.dhan.max-websocket-connections=1",
        "marketdata.provider.dhan.pro.spot=SPOT", "marketdata.provider.dhan.pro.underlying=ROOT",
        "marketdata.provider.dhan.pro.master-cron=-", "marketdata.provider.dhan.pro.topic=fixture.dhan",
        "marketdata.provider.angel-one.live-feed-enabled=false", "marketdata.historical.enabled=false",
        "marketdata.historical.archive.remote.enabled=false", "marketdata.rust-sidecar.enabled=false"
})
@EmbeddedKafka(partitions = 1, topics = "fixture.dhan", bootstrapServersProperty = "spring.kafka.bootstrap-servers",
        brokerProperties = {"transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1"})
@DirtiesContext
@EnabledIfSystemProperty(named = "isolated.test.infrastructure", matches = "true")
class DhanStartupTest {
    @DynamicPropertySource
    static void provision(DynamicPropertyRegistry registry) throws IOException {
        var receipts=java.nio.file.Files.createTempDirectory("dhan-receipts-");
        registry.add("marketdata.provider.dhan.pro.receipt-directory",receipts::toString);
        MarketDataServiceApplicationTests.configureIsolatedDependencies(registry);
    }

    @AfterAll static void release() { MarketDataServiceApplicationTests.stopFixtures(); }

    @MockBean(name="wsHttpClient") HttpClient outbound;

    static class Feed implements SmartInitializingSingleton {
        private final HttpClient client;
        final WebSocket socket = mock(WebSocket.class);
        WebSocket.Listener listener;
        final java.util.List<WebSocket.Listener> listeners = new java.util.concurrent.CopyOnWriteArrayList<>();
        final java.util.List<WebSocket> clients = new java.util.concurrent.CopyOnWriteArrayList<>();

        private final String master;
        Feed(HttpClient client) { this(client,null); }
        Feed(HttpClient client,String master) { this.client=client; this.master=master; }

        @Override public void afterSingletonsInstantiated() {
            assertTrue(mockingDetails(client).isMock());
            try {
                String csv = master!=null ? master : """
                        SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_SMST_SECURITY_ID,SEM_INSTRUMENT_NAME,SEM_TRADING_SYMBOL,SEM_LOT_UNITS,SEM_EXPIRY_DATE,SEM_STRIKE_PRICE,SEM_OPTION_TYPE,SEM_TICK_SIZE,SEM_EXPIRY_FLAG
                        NSE,I,11,INDEX,SPOT,1,,,,5,
                        """;
                @SuppressWarnings("unchecked")
                HttpResponse<InputStream> response = mock(HttpResponse.class);
                when(response.statusCode()).thenReturn(200);
                when(response.body()).thenAnswer(call -> new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)));
                doReturn(response).when(client).send(argThat(q -> "/test.csv".equals(q.uri().getPath())),any());
                var builder = mock(WebSocket.Builder.class,RETURNS_SELF);
                when(client.newWebSocketBuilder()).thenReturn(builder);
                when(builder.buildAsync(any(),any())).thenAnswer(call -> {
                    var clientSocket = clients.isEmpty() ? socket : mock(WebSocket.class);
                    when(clientSocket.sendText(anyString(),eq(true))).thenReturn(CompletableFuture.completedFuture(clientSocket));
                    when(clientSocket.sendClose(anyInt(),anyString())).thenReturn(CompletableFuture.completedFuture(clientSocket));
                    WebSocket.Listener opened = call.getArgument(1);
                    if (clients.isEmpty()) listener = opened;
                    clients.add(clientSocket);
                    listeners.add(opened);
                    opened.onOpen(clientSocket);
                    return CompletableFuture.completedFuture(clientSocket);
                });
            } catch (Exception e) { throw new AssertionError(e); }
        }
    }
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixture {
        @Bean Feed feed(@Qualifier("wsHttpClient") HttpClient client) { return new Feed(client); }
    }

    @Test void bootSelectsDhanWithoutKiteOrBss(@Autowired Feed feed, @Autowired DhanGateway gateway,
            @Autowired DhanReadiness readiness, @Autowired LiveMarketDataProvider selector, @Autowired JdbcTemplate db,
            @Autowired com.marketdata.publishing.service.MarketDataPublishingService legacy) {
        assertEquals(ProviderName.DHAN,selector.current());
        var tick = com.marketdata.common.models.NormalizedTick.withoutDepth(11, java.time.Instant.now(),
                java.math.BigDecimal.TEN,null,null,null,null,null,null,null,
                com.marketdata.normalization.model.TimestampSource.MISSING);
        assertThrows(IllegalStateException.class, () -> legacy.publishNormalizedTick(tick,"1234567890"));
        assertEquals("UNVERIFIED",readiness.health().getDetails().get("entitlement"));
        verify(feed.socket).sendText(contains("\"RequestCode\":15"),eq(true));
        feed.listener.onBinary(feed.socket,ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN)
                .put((byte)2).putShort((short)16).put((byte)0).putInt(11).putFloat(25000.25f).putInt(0).flip(),true);
        var doc = gateway.quote(new DhanInstrumentKey(DhanExchangeSegment.IDX_I,11)).orElseThrow();
        assertEquals("DHAN",doc.path("provider").asText());
        assertEquals(25000.25,doc.at("/observations/0/fields/PRICE/number").doubleValue());
        assertEquals(1,db.queryForObject("select count(*) from dhan_acquisition where price=25000.25 and last_trade is null",Integer.class));
    }
}
