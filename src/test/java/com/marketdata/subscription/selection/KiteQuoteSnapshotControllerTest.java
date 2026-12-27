package com.marketdata.subscription.selection;

import com.marketdata.connectivity.manager.WebSocketConnectionManagerImpl;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import com.marketdata.instrument.kite.KiteMappingAuthority;
import com.marketdata.subscription.model.*;
import com.marketdata.subscription.repository.SubscriptionRepository;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.*;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class KiteQuoteSnapshotControllerTest {
    private static final String ROUTE = "/api/v1/subscriptions/kite-snapshot";
    private final HttpServer peer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    private final BrokerSessionClient sessions = mock(BrokerSessionClient.class);
    private final SubscriptionRepository subscriptions = mock(SubscriptionRepository.class);
    private final RestrictedLiveUniverse universe = mock(RestrictedLiveUniverse.class);
    private final KiteMappingAuthority authority = mock(KiteMappingAuthority.class);
    private final WebSocketConnectionManagerImpl sockets = mock(WebSocketConnectionManagerImpl.class);
    private final LiveGatewayOwnership gateway = mock(LiveGatewayOwnership.class);
    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicReference<String> query = new AtomicReference<>();
    private final UUID master = UUID.randomUUID();
    private final UUID index = UUID.randomUUID();
    private final Duration second = Duration.ofSeconds(1);
    private MockMvc api;
    private String response;
    private int code = 200;

    KiteQuoteSnapshotControllerTest() throws Exception {}

    @BeforeEach void open() {
        peer.createContext("/quote", exchange -> {
            try (exchange) {
                calls.incrementAndGet();
                query.set(URLDecoder.decode(exchange.getRequestURI().getRawQuery(), UTF_8));
                byte[] bytes = response.getBytes(UTF_8);
                var headers = exchange.getRequestHeaders();
                exchange.sendResponseHeaders("3".equals(headers.getFirst("X-Kite-Version"))
                        && "token synthetic:local-only".equals(headers.getFirst("Authorization")) ? code : 401,
                        bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        peer.start();
        var settings = new BrokerSessionProperties(null, null, null, null, null, null, true,
                Duration.ofSeconds(4), second, second, second, second, second);
        var credentials = new BrokerSessionClient.Credentials("synthetic","local-only",4,UUID.randomUUID());
        when(gateway.acceptsLiveWork()).thenReturn(true);
        when(sessions.current()).thenReturn(Optional.of(credentials));
        when(sockets.subscriptionSocket("C")).thenReturn(
                new WebSocketConnectionManagerImpl.LiveSocket("C",4,Instant.now()));
        when(universe.authorized(any(), any())).thenCallRealMethod();
        subscribe(101, "NIFTY 50", index);
        subscribe(102, "INDIA VIX", UUID.randomUUID());
        api = MockMvcBuilders.standaloneSetup(new KiteQuoteSnapshotController(gateway, sessions, subscriptions,
                sockets, universe, authority, settings, "http://127.0.0.1:"+peer.getAddress().getPort())).build();
    }

    private void subscribe(long token, String symbol, UUID canonical) {
        var target = new SubscriptionTarget(token,symbol,"NSE",SubscriptionMode.FULL,
                SubscriptionPriority.CRITICAL_SPOT,"fixture",null,master,null,null,null,"INDEX","INDICES",0,null,null);
        var record = SubscriptionRecord.createInitial(target,"C").withMode(SubscriptionMode.FULL)
                .withStatus(token == 101 ? SubscriptionStatus.DISPATCHED : SubscriptionStatus.ACTIVE, null);
        when(subscriptions.findByToken(token)).thenReturn(Optional.of(record));
        when(authority.live(token,false)).thenReturn(Optional.of(
                new KiteMappingAuthority.Binding(7,master,canonical,14,"NSE","INDICES")));
    }

    @AfterEach void close() { peer.stop(0); }

    @Test void absentRequestedKeyIsExplicitAndCannotBecomeZeroOrALiveObservation() throws Exception {
        response = """
                {"status":"success","data":{"NSE:NIFTY 50":{"instrument_token":101,"last_price":23200.55,
                "timestamp":"2026-01-01 09:24:30","last_trade_time":null,"oi":0}}}
                """;
        api.perform(post(ROUTE).contentType("application/json").content("[101,102]"))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control","no-store"))
                .andExpect(jsonPath("$.provider").value("KITE"))
                .andExpect(jsonPath("$.product").value("REST_QUOTE"))
                .andExpect(jsonPath("$.analyticsEligible").value(false))
                .andExpect(jsonPath("$.generation").value(4))
                .andExpect(jsonPath("$.receivedAt").exists())
                .andExpect(jsonPath("$.requested['NSE:NIFTY 50'].status").value("PRESENT"))
                .andExpect(jsonPath("$.requested['NSE:NIFTY 50'].quote.last_price").value(23200.55))
                .andExpect(jsonPath("$.requested['NSE:NIFTY 50'].quote.timestamp").value("2026-01-01 09:24:30"))
                .andExpect(jsonPath("$.requested['NSE:NIFTY 50'].quote.oi").value(0))
                .andExpect(jsonPath("$.requested['NSE:NIFTY 50'].mapping.canonical").value(index.toString()))
                .andExpect(jsonPath("$.requested['NSE:INDIA VIX'].token").value(102))
                .andExpect(jsonPath("$.requested['NSE:INDIA VIX'].status").value("MISSING"))
                .andExpect(jsonPath("$.requested['NSE:INDIA VIX'].quote").doesNotExist());
        assertEquals("i=NSE:NIFTY 50&i=NSE:INDIA VIX",query.get());
        assertEquals(1,calls.get());
    }

    @Test void unmappedOrUnapprovedKeysNeverReachTheProvider() throws Exception {
        api.perform(post(ROUTE).contentType("application/json").content("[101,101]"))
                .andExpect(status().isBadRequest());
        api.perform(post(ROUTE).contentType("application/json").content("[103]"))
                .andExpect(status().isServiceUnavailable());
        doReturn(Set.of()).when(universe).authorized(any(),any());
        api.perform(post(ROUTE).contentType("application/json").content("[102]"))
                .andExpect(status().isServiceUnavailable());
        assertEquals(0,calls.get());
    }

    @Test void wrongProviderTokenIsNotAMissingPrice() throws Exception {
        response = """
                {"status":"success","data":{"NSE:NIFTY 50":{"instrument_token":102,"last_price":20}}}
                """;
        api.perform(post(ROUTE).contentType("application/json").content("[101]"))
                .andExpect(status().isBadGateway());
        assertEquals(1,calls.get());
    }

    @Test void staleRejectionIsWithheldAndDoesNotRetireCurrentSession() throws Exception {
        code=403;
        response = "{\"status\":\"error\",\"error_type\":\"TokenException\"}";
        var old = sessions.current();
        when(sessions.current()).thenReturn(old).thenReturn(Optional.empty());
        api.perform(post(ROUTE).contentType("application/json").content("[101]"))
                .andExpect(status().isServiceUnavailable());
        assertEquals(1,calls.get());
        verify(sessions,never()).reportTokenRejection(anyLong());
    }
}
