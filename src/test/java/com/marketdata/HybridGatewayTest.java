package com.marketdata;

import com.marketdata.connectivity.dhan.DhanExchangeSegment;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.dhan.DhanGateway;
import com.marketdata.dhan.PackagedSessions;
import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.manager.WebSocketConnectionManagerImpl;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.websocket.KiteWebSocketClient;
import com.marketdata.dhan.HybridAuthority;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.fasterxml.jackson.core.type.TypeReference;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import java.math.BigDecimal;
import com.marketdata.instrument.kite.KiteMappingAuthority;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.subscription.model.*;
import com.marketdata.subscription.repository.SubscriptionRepository;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import java.time.*;
import java.io.*;
import static org.awaitility.Awaitility.await;
import java.net.http.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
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
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import org.springframework.test.web.servlet.MockMvc;

/** Select the real gateway through Boot. Replace only outbound broker I/O before readiness. */
@SpringBootTest(properties = {
        "marketdata.subscription.selection.universe.underlyings[0]=ROOT",
        "marketdata.subscription.selection.universe.spot-symbols.ROOT=NIFTY 50",
        "marketdata.subscription.selection.universe.benchmark-symbols[0]=NIFTY 50",
        "marketdata.subscription.selection.universe.benchmark-symbols[1]=INDIA VIX",
        "marketdata.subscription.reconciliation-interval-ms=900000",
        "marketdata.provider.dhan.subscription-mode=FULL",
        "marketdata.provider.dhan.pro.context=VIX",
        "marketdata.provider.dhan.pro.constituent-version=offline",
        "marketdata.provider.dhan.pro.constituents[0]=STOCK",
        "marketdata.provider.dhan.pro.futures=1",
        "marketdata.provider.dhan.pro.nearest-expiries=1",
        "marketdata.provider.dhan.pro.retry-initial=PT2S",
        "marketdata.candle.committed-reconstruction=true",
        "marketdata.provider.dhan.pro.wide-depth-topic=fixture.wide",
        "marketdata.hybrid.enabled=true",
        "marketdata.calendar.index-underlyings=ROOT",
        "marketdata.hybrid.version=dual-1",
        "marketdata.hybrid.approval=synthetic",
        "marketdata.hybrid.compare=true",
        "marketdata.hybrid.kite-spot=NIFTY 50",
        "marketdata.hybrid.kite-context=INDIA VIX",
        "marketdata.hybrid.rules[0].group=SPOT",
        "marketdata.hybrid.rules[0].price=KITE",
        "marketdata.hybrid.rules[0].freshness=PT2M",
        "marketdata.hybrid.rules[1].group=CONTEXT",
        "marketdata.hybrid.rules[1].price=KITE",
        "marketdata.hybrid.rules[1].freshness=PT2M",
        "marketdata.hybrid.rules[2].group=EQUITY",
        "marketdata.hybrid.rules[2].price=KITE",
        "marketdata.hybrid.rules[2].freshness=PT2M",
        "marketdata.hybrid.rules[3].group=FUTURE",
        "marketdata.hybrid.rules[3].price=KITE",
        "marketdata.hybrid.rules[3].freshness=PT2M",
        "marketdata.hybrid.rules[4].group=CALL",
        "marketdata.hybrid.rules[4].price=DHAN",
        "marketdata.hybrid.rules[4].freshness=PT2M",
        "marketdata.hybrid.rules[5].group=PUT",
        "marketdata.hybrid.rules[5].price=KITE",
        "marketdata.hybrid.rules[5].freshness=PT2M",
        "marketdata.provider.dhan.pro.depth20[0]=STOCK",
        "marketdata.provider.dhan.pro.depth200[0]=ROOT-PUT",
        "marketdata.provider.dhan.pro.side-validity=PT2M",
        "marketdata.hybrid.rules[2].depth=ASSIGNED",
        "marketdata.hybrid.rules[5].depth=ASSIGNED",
        "marketdata.hybrid.rules[3].oi=DHAN",
        "marketdata.hybrid.rules[3].volume=KITE",
        "marketdata.hybrid.rules[3].depth=DHAN5",
        "marketdata.hybrid.rules[4].depth=KITE5",
        "marketdata.hybrid.rules[3].price-fallback=true",
        "marketdata.hybrid.transition-delay=PT0.1S",
        "marketdata.live.role=GATEWAY", "marketdata.broker-session.base-url=",
        "marketdata.broker-session.allow-insecure-mock=true",
        "marketdata.provider.live-selection=KITE", "marketdata.provider.kite.api-key=OFFLINE_TEST_ONLY",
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
@EmbeddedKafka(partitions = 1, topics = {"fixture.dhan","fixture.wide","marketdata.ticks.normalized"}, bootstrapServersProperty = "spring.kafka.bootstrap-servers",
        brokerProperties = {"transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1"})
@org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
@DirtiesContext(classMode=DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
@EnabledIfSystemProperty(named = "isolated.test.infrastructure", matches = "true")
class HybridGatewayTest {
    private static final String FIXTURE=UUID.randomUUID().toString();
    private static io.zonky.test.db.postgres.embedded.EmbeddedPostgres sessionDatabase;
    static PackagedSessions sessions,kiteSessions;

    @DynamicPropertySource
    static void provision(DynamicPropertyRegistry registry) throws Exception {
        // The 30,007-row isolated master can take over ten minutes to activate under concurrent tests.
        // Keep the synthetic grant valid through setup, before exercising expiry and revocation separately.
        provisionBrokers(registry,1800);
    }

    static void provisionBrokers(DynamicPropertyRegistry registry,int validitySeconds) throws Exception {
        if (System.getProperty("phase9.bss")!=null) {
            sessionDatabase=io.zonky.test.db.postgres.embedded.EmbeddedPostgres.builder().start();
            sessions=new PackagedSessions(sessionDatabase,java.nio.file.Files.createTempDirectory("hybrid-bss-"),false);
            sessions.issue(1,validitySeconds);
            kiteSessions=PackagedSessions.kite(sessionDatabase,java.nio.file.Files.createTempDirectory("hybrid-kite-"));
            String k="marketdata.broker-session.";
            registry.add(k+"base-url",()->kiteSessions.base.toString());
            registry.add(k+"account",()->"FIX123");
            registry.add(k+"owner",()->"fixture");
            registry.add(k+"application",()->"market");
            registry.add(k+"consumer",()->"mbdc");
            registry.add(k+"bearer-token",()->PackagedSessions.KITE_LIVE);
            String d="marketdata.provider.dhan.";
            registry.add(d+"client-id",()->"123");
            registry.add(d+"access-token",()->"");
            registry.add(d+"session-mode",()->"BSS");
            registry.add(d+"expected-app-id",()->"MANUAL");
            String b=d+"broker-session.";
            registry.add(b+"account",()->"123");
            registry.add(b+"base-url",()->sessions.base.toString());
            registry.add(b+"allow-insecure-mock",()->true);
            registry.add(b+"owner",()->"fixture");
            registry.add(b+"application",()->"market");
            registry.add(b+"consumer",()->"mbdc");
            registry.add(b+"bearer-token",()->PackagedSessions.LIVE);
        }
        var receipts=java.nio.file.Files.createTempDirectory("dhan-receipts-");
        registry.add("marketdata.provider.dhan.pro.receipt-directory",receipts::toString);
        MarketDataServiceApplicationTests.configureIsolatedDependencies(registry);
        registry.add("marketdata.security.service-api-token",()->FIXTURE);
    }

    @AfterAll static void release() throws Exception {
        try {
            try {
                if (sessions!=null) sessions.close();
            } finally {
                if (kiteSessions!=null) kiteSessions.close();
            }
        } finally {
            if (sessionDatabase!=null) sessionDatabase.close();
            MarketDataServiceApplicationTests.stopFixtures();
        }
    }


    @MockBean(name="wsHttpClient") HttpClient outbound;
    @MockBean KiteWebSocketClient transport;
    @org.springframework.boot.test.mock.mockito.SpyBean
    com.marketdata.connectivity.session.HttpBrokerSessionClient bss;
    @Autowired JdbcTimescaleTickRepository ticks;
    // The packaged transport fixture runs at arbitrary wall times, including weekends.
    static void syntheticSession(JdbcTemplate db) {
        var day=LocalDate.now(ZoneId.of("Asia/Kolkata"));
        db.update("""
            INSERT INTO special_trading_sessions(session_date,trading_start,trading_end,reason,affected_segments,session_type)
            VALUES (?,time '00:00',time '23:59:59','Loopback rehearsal',ARRAY['NSE_EQUITY','NSE_FNO'],'MUHURAT')
            ON CONFLICT(session_date) DO UPDATE SET trading_start=excluded.trading_start,trading_end=excluded.trading_end,
              session_type=excluded.session_type,affected_segments=excluded.affected_segments
            """,day);
        // The fixture controls both the exception set and this special session.
        // Its authority is restricted to the isolated test schema.
        db.execute("INSERT INTO market_reviewer VALUES(session_user,'loopback','STATUS') ON CONFLICT DO NOTHING");
        assertEquals(2,db.update("""
            INSERT INTO market_calendar_attestation
              (id,calendar_year,segment,source,version,evidence,complete,expected_digest)
            SELECT gen_random_uuid(),?,s,'loopback',gen_random_uuid()::text,
                   'Synthetic session only',true,calendar_exception_digest(?,s)
              FROM (VALUES ('NSE_FNO'),('NSE_EQUITY')) AS segments(s)
            """,day.getYear(),day.getYear()));
    }

    static final LocalDate EXPIRY = LocalDate.now(ZoneId.of("Asia/Kolkata")).plusDays(6);
    static SubscriptionRecord dispatched(KiteMappingAuthority mappings, int i, String id) {
        var binding=mappings.live(TOKENS[i],false).orElseThrow();
        var t=Instant.now();
        return new SubscriptionRecord(UUID.randomUUID(),TOKENS[i],SYMBOLS[i],i<3?"NSE":"NFO",
                SubscriptionMode.FULL,SubscriptionStatus.DISPATCHED,SubscriptionPriority.MANUAL_AD_HOC,id,"fixture",
                t,t,null,null,binding.master(),null,null,null,null,binding.segment(),0,null,null,null,null,SubscriptionMode.FULL);
    }

    static final int[] TOKENS = {257,513,769,1026,1282,1538};
    static final String[] SYMBOLS = {"NIFTY 50","INDIA VIX","STOCK","R-FUT","R-CE","R-PE"};

    @TestConfiguration(proxyBeanMethods=false)
    static class Fixture {
        @Bean DhanStartupTest.Feed feed(@Qualifier("wsHttpClient") HttpClient client) {
            return new DhanStartupTest.Feed(client, dhanMaster());
        }

        static String dhanMaster() {
            return """
                    SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_SMST_SECURITY_ID,SEM_INSTRUMENT_NAME,SEM_TRADING_SYMBOL,SEM_LOT_UNITS,SEM_EXPIRY_DATE,SEM_STRIKE_PRICE,SEM_OPTION_TYPE,SEM_TICK_SIZE,SEM_EXPIRY_FLAG
                    NSE,I,11,INDEX,SPOT,1,,,,5,
                    NSE,I,12,INDEX,VIX,1,,,,5,
                    NSE,E,11,EQUITY,STOCK,1,,,,5,
                    NSE,D,21,FUTIDX,ROOT-FUT,65,%1$s,,,5,M
                    NSE,D,31,OPTIDX,ROOT-CALL,65,%1$s,25000,CE,5,M
                    NSE,D,32,OPTIDX,ROOT-PUT,65,%1$s,25000,PE,5,M
                    """.formatted(EXPIRY);
        }

        @Bean @org.springframework.context.annotation.Primary
        InstrumentProvider syntheticMaster() {
            return new InstrumentProvider() {
                public String getSourceUrl() { return "fixture://local/hybrid"; }
                public ByteArrayInputStream downloadInstrumentsStream() {
                    var csv = new StringBuilder("""
                            instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
                            257,1,NIFTY 50,NIFTY 50,0,,0,0.05,1,EQ,INDICES,NSE
                            513,2,INDIA VIX,INDIA VIX,0,,0,0.05,1,EQ,INDICES,NSE
                            769,3,STOCK,STOCK,0,,0,0.05,1,EQ,NSE,NSE
                            1026,4,R-FUT,ROOT,0,%1$s,0,0.05,65,FUT,NFO-FUT,NFO
                            1282,5,R-CE,ROOT,0,%1$s,25000.00,0.05,65,CE,NFO-OPT,NFO
                            1538,6,R-PE,ROOT,0,%1$s,25000,0.05,65,PE,NFO-OPT,NFO
                            1793,7,NIFTY BANK,NIFTY BANK,0,,0,0,0,EQ,INDICES,NSE
                            """.formatted(EXPIRY));
                    // Additional master listings only. None are subscribed.
                    for (int i=10001;i<=40000;i++) csv.append(i).append(',').append(i).append(",EQ")
                            .append(i).append(",SYN,0,,0,0.05,1,EQ,NSE,NSE\n");
                    return new ByteArrayInputStream(csv.toString().getBytes(StandardCharsets.UTF_8));
                }
            };
        }
    }

    static ByteBuffer dhan(int code, int size, int segment, int id) {
        return ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN).put((byte)code)
                .putShort((short)size).put((byte)segment).putInt(id);
    }
    static void send(DhanStartupTest.Feed feed,ByteBuffer frame) {
        feed.listener.onBinary(feed.socket,frame.flip(),true);
    }

    static ByteBuffer full(int segment, int id, int seconds, float price) {
        var b=dhan(8,162,segment,id).putFloat(price).putShort((short)5).putInt(seconds)
                .putFloat(99).putInt(1000000).putInt(23).putInt(25)
                .putInt(segment==1?0:5000000).putInt(6000000).putInt(4000000)
                .putFloat(98).putFloat(id==31 ? 97.25f : 0).putFloat(110).putFloat(90);
        for (int i=0;i<5;i++) b.putInt(id==21 && i==4?-1:11+i).putInt(18+i).putShort((short)3).putShort((short)4)
                .putFloat(99-i).putFloat(102+i);
        return b;
    }

    static byte[] kite(int seconds) {
        var b=ByteBuffer.allocate(2+6*2+2*32+4*184).putShort((short)6);
        for (int i=0;i<6;i++) {
            int p=i==0?2500000:i==1?1500:10025;
            b.putShort((short)(i<2?32:184)).putInt(TOKENS[i]).putInt(p);
            if (i<2) {
                b.putInt(p+100).putInt(p-100).putInt(p-50).putInt(p-25).putInt(-77).putInt(seconds);
            } else {
                b.putInt(5).putInt(9900).putInt(1000000).putInt(25).putInt(23)
                        .putInt(9800).putInt(11000).putInt(9000).putInt(9700)
                        .putInt(seconds).putInt(i==2?0:5000000).putInt(i==2?0:6000000).putInt(i==2?0:4000000)
                        .putInt(seconds);
                for (int rank=0;rank<10;rank++) b.putInt(50+rank).putInt(rank<5?9900-rank*5:10200+rank*5)
                        .putShort((short)2).putShort((short)0);
            }
        }
        return b.array();
    }

    @Test void simultaneousFeedsPublishSeparateReferenceEvidence(
            @Autowired MockMvc http, @Autowired com.marketdata.dhan.HybridConstituents equities,
            @Autowired DhanStartupTest.Feed feed, @Autowired DhanGateway gateway,
            @Autowired EmbeddedKafkaBroker broker,@Autowired com.fasterxml.jackson.databind.ObjectMapper json,
            @Autowired HybridAuthority authority, @Autowired KiteMappingAuthority mappings,
            @Autowired MarketDataIngestionService ingress, @Autowired JdbcTemplate db,
            @Autowired SubscriptionRepository subscriptions, @Autowired RedisQuoteCacheWriter quotes,
            @Autowired com.marketdata.connectivity.heartbeat.HeartbeatMonitor heartbeat,
            @Autowired com.marketdata.auth.service.DhanAuthService dhanAuth,
            @Autowired WebSocketConnectionManagerImpl manager) throws Exception {
        await().atMost(Duration.ofMinutes(25)).until(() -> mappings.current().orElseThrow().ready());
        await().atMost(Duration.ofSeconds(45)).untilAsserted(
                () -> assertTrue(gateway.canConnect(),gateway.health().toString()));
        var planned=equities.resolveTargets();
        assertEquals(1,planned.size());
        assertEquals(769,planned.iterator().next().instrumentToken());
        syntheticSession(db);
        // The first partial minute cannot have complete mapping authority.
        Instant start = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MINUTES).plusSeconds(60);
        await().atMost(Duration.ofSeconds(70)).pollInterval(Duration.ofMillis(200))
                .until(() -> !Instant.now().isBefore(start));
        if (kiteSessions==null) {
            doReturn(Optional.of(new BrokerSessionClient.Credentials("offline","fixture",17,UUID.randomUUID())))
                    .when(bss).current();
            doReturn(true).when(bss).isUsable(17);
            doReturn(true).when(bss).claimSockets(anyInt());
        }
        when(transport.disconnect(any(),anyInt(),anyString())).thenReturn(CompletableFuture.completedFuture(null));
        when(transport.connect(any(),any())).thenAnswer(call -> {
            WebSocketConnection c=call.getArgument(0);
            c.setSocket(mock(WebSocket.class));
            heartbeat.recordActivity(c.getConnectionId());
            c.setState(ConnectionState.CONNECTED);
            return CompletableFuture.completedFuture(null);
        });
        if (kiteSessions!=null) {
            assertTrue(bss.current().isEmpty());
            assertTrue(gateway.canConnect());
            kiteSessions.kiteLogin();
            await().atMost(Duration.ofSeconds(15)).until(() -> bss.isUsable(1));
            var grant=bss.current().orElseThrow();
            assertTrue("synthetic_market_kite".equals(grant.accessToken()));
            assertNotEquals(grant.sessionId().toString(),sessions.owner("status",null).path("sessionId").textValue());
        }
        manager.startPrimaryConnection().join();
        var id=manager.getPrimaryConnection().orElseThrow().getConnectionId().value();
        assertNotNull(manager.subscriptionSocket(id));
        for (int i=0;i<TOKENS.length;i++) {
            var t=Instant.now();
            subscriptions.upsert(i==3 || i==4 ? dispatched(mappings,i,id)
                    : new SubscriptionRecord(UUID.randomUUID(),TOKENS[i],SYMBOLS[i],i<3?"NSE":"NFO",
                    SubscriptionMode.FULL,SubscriptionStatus.ACTIVE,SubscriptionPriority.MANUAL_AD_HOC,id,"fixture",t,t,null));
        }
        int s=(int)Instant.now().getEpochSecond();
        send(feed,dhan(2,16,0,11).putFloat(25000).putInt(s));
        send(feed,dhan(2,16,0,12).putFloat(15).putInt(s));
        var stock=new DhanInstrumentKey(DhanExchangeSegment.NSE_EQ,11);
        send(feed,full(1,11,s,100.25f));
        send(feed,full(2,21,s,100.25f));
        assertTrue(gateway.quote(stock).isPresent());
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                verify(feed.socket,atLeastOnce()).sendText(contains("\"SecurityId\":\"31\""),eq(true)));
        send(feed,full(2,31,s,100.50f));
        send(feed,full(2,32,s,100.25f));
        ingress.handleIncomingBinaryFrame(kite(s),id);
        await().atMost(Duration.ofSeconds(40)).until(() -> db.queryForObject(
                "SELECT count(*) FROM market_tick_deliveries",Integer.class)==6);
        var expected=List.of("KITE","KITE","KITE","KITE","DHAN","KITE");
        for (int i=0;i<TOKENS.length;i++) {
            int token=TOKENS[i];
            var key=mappings.live(token,false).orElseThrow().canonical();
            await().atMost(Duration.ofSeconds(10)).until(() -> quotes.getLatestQuote(token).isPresent());
            JsonNode doc=authority.current(token,key);
            var choice=doc.at("/decision/selection");
            assertEquals(expected.get(i),choice.at("/selected/PRICE/source").asText(),doc::toString);
            assertEquals(2,choice.path("comparison").size(),doc::toString);
            assertEquals(i==4?"DIFFERENT_SNAPSHOTS":"EQUAL_VALUE_ONLY",choice.path("comparisonStatus").asText());
            assertEquals(List.of(25000.0,15.0,100.25,100.25,100.5,100.25).get(i),
                    choice.at("/selected/PRICE/fields/PRICE/number").asDouble());
            assertEquals(i<2?32:184,db.queryForObject("SELECT (observation_provenance#>>'{wire,fields,packetLength}')::int FROM market_tick_deliveries WHERE instrument_token=?",Integer.class,token));
            assertFalse(doc.at("/decision/analyticsEligible").asBoolean(true));
            assertFalse(doc.at("/decision/candleEligible").asBoolean(true));
            if (i==2 || i==5) {
                int index=i==2?2:1, capacity=i==2?20:200, security=i==2?11:32;
                var listener=feed.listeners.get(index);
                var socket=feed.clients.get(index);
                listener.onBinary(socket,side(capacity,41,security,capacity),true);
                var partial=authority.current(token,key).at("/decision/specialist");
                assertEquals("PARTIAL_OR_STALE",partial.path("status").asText(),partial::toString);
                listener.onBinary(socket,side(capacity,51,security,capacity),true);
                var full=authority.current(token,key);
                var view=full.at("/decision/specialist");
                assertEquals("TWO_INDEPENDENT_SIDES",view.path("status").asText(),view::toString);
                assertEquals(capacity,view.at("/ASK/actual").asInt());
                assertEquals(capacity,view.at("/BID/data/levels/"+(capacity-1)+"/quantity").asInt());
                assertEquals(full.path("decisionId"),authority.current(token,key).path("decisionId"));
                listener.onBinary(socket,side(capacity,41,security,2),true);
                var shorter=authority.current(token,key).at("/decision/specialist");
                assertEquals(2,shorter.at("/BID/data/levels").size());
                assertFalse(shorter.at("/BID/complete").asBoolean(true));
            }
            if (i==3) {
                String path="/api/v1/hybrid/current/"+token+"?canonical="+key;
                http.perform(post(path)).andExpect(status().is4xxClientError());
                http.perform(post(path).header("Authorization","Bearer "+FIXTURE)).andExpect(status().isOk())
                        .andExpect(jsonPath("$.decisionId").value(doc.path("decisionId").asInt()))
                        .andExpect(jsonPath("$.decision.selection.selected.OI.source").value("DHAN"));
                http.perform(get("/api/v1/hybrid/decisions/"+doc.path("decisionId").asLong())
                        .header("Authorization","Bearer "+FIXTURE)).andExpect(status().isOk())
                        .andExpect(jsonPath("$.currentPriceEligible").value(false));
                assertEquals(1000000,choice.at("/selected/VOLUME/fields/VOLUME/number").asLong());
                assertEquals("KITE",choice.at("/selected/VOLUME/source").asText());
                assertEquals(5000000,choice.at("/selected/OI/fields/OI/number").asLong());
                assertEquals("DHAN",choice.at("/selected/OI/source").asText());
                assertEquals(4294967295L,choice.at("/selected/BOOK/fields/BIDS/levels/4/quantity").asLong());
                send(feed,dhan(5,12,2,21).putInt(0));
                var update=authority.current(token,key).at("/decision/selection");
                assertEquals(0,update.at("/selected/OI/fields/OI/number").asLong(-1));
                assertEquals(100.25,update.at("/selected/PRICE/fields/PRICE/number").asDouble());
                assertEquals(5000000,authority.replay(doc.path("decisionId").asLong())
                        .at("/decision/selection/selected/OI/fields/OI/number").asLong());
            }
            if (i==4) assertEquals(54,choice.at("/selected/BOOK/fields/BIDS/levels/4/quantity").asInt());
        }
        assertEquals(13,db.queryForObject("SELECT count(*) FROM dhan_acquisition WHERE canonical IS NOT NULL",Integer.class));
        await().atMost(Duration.ofSeconds(30)).until(() -> db.queryForObject(
                "SELECT count(*) FROM dhan_acquisition WHERE acknowledged_at IS NOT NULL",Integer.class)==13);
        assertEquals(6,db.queryForObject("SELECT count(*) FROM market_tick_deliveries",Integer.class));
        assertThrows(org.springframework.web.server.ResponseStatusException.class,
                ()->authority.current(1026,UUID.randomUUID()));
        assertThrows(org.springframework.dao.DataAccessException.class, () ->
                db.update("UPDATE hybrid_reference_policy SET policy='{}' WHERE version='dual-1'"));
        assertThrows(org.springframework.dao.DataAccessException.class, () ->
                db.update("UPDATE hybrid_reference_decision SET transition='{}' WHERE provider_token=1026"));
        verifyCommitted(broker,json,db,mappings,6,13);

        var primary=manager.getPrimaryConnection().orElseThrow();
        var key=mappings.live(1026,false).orElseThrow().canonical();
        primary.setState(ConnectionState.SUSPENDED);
        assertFalse(authority.current(1026,key).path("currentPriceEligible").asBoolean(true));
        await().atMost(Duration.ofSeconds(5)).until(() -> Instant.now().getEpochSecond()>s);
        send(feed,full(2,21,(int)Instant.now().getEpochSecond(),101.25f));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            var ref=authority.current(1026,key).at("/decision/selection");
            assertEquals("FALLBACK",ref.path("priceStatus").asText(),ref::toString);
            assertEquals(101.25,ref.at("/selected/PRICE/fields/PRICE/number").asDouble());
            assertFalse(ref.path("selected").has("VOLUME"));
        });
        heartbeat.recordActivity(primary.getConnectionId());
        primary.setState(ConnectionState.CONNECTED);
        assertEquals("UNAVAILABLE",authority.current(1026,key).at("/decision/kiteStatus").asText());
        int last=(int)Instant.now().getEpochSecond();
        await().atMost(Duration.ofSeconds(5)).until(() -> Instant.now().getEpochSecond()>last);
        var resumed=ByteBuffer.allocate(188).putShort((short)1)
                .put(kite((int)Instant.now().getEpochSecond()),2+2*34+186,186).array();
        ingress.handleIncomingBinaryFrame(resumed,id);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            var ref=authority.current(1026,key).at("/decision/selection");
            assertEquals("RESTORE_PENDING",ref.path("priceStatus").asText(),ref::toString);
            assertEquals("NEW_BASELINE",ref.path("volumeStatus").asText());
        });
        // Equal financial values on a second independent delivery remain separately attributable.
        ingress.handleIncomingBinaryFrame(resumed,id);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var ref=authority.current(1026,key).at("/decision/selection");
            assertEquals("KITE",ref.at("/selected/PRICE/source").asText(),ref::toString);
            assertEquals("CUMULATIVE_ONLY",ref.path("volumeStatus").asText());
        });
        assertEquals(8,db.queryForObject("SELECT count(*) FROM market_tick_deliveries",Integer.class));
        assertEquals(3,db.queryForObject("SELECT count(*) FROM market_tick_observations " +
                "WHERE instrument_token=1026 AND candle_provider='KITE' AND last_price=100.25",Integer.class));
        await().atMost(Duration.ofSeconds(20)).until(() -> db.queryForObject(
                "SELECT count(*) FROM dhan_acquisition WHERE acknowledged_at IS NOT NULL",Integer.class)==14);
        verifyCommitted(broker,json,db,mappings,8,14);
        // The newest receipt has an older trade. Its changed OI and five levels remain current.
        var lagged=full(2,21,s-300,99f);
        lagged.putInt(34,5100000);
        send(feed,lagged);
        var receipt=authority.current(1026,key);
        var mixed=receipt.at("/decision/selection");
        assertEquals(5100000,mixed.at("/selected/OI/fields/OI/number").asInt(),mixed::toString);
        assertEquals("RECEIPT_ONLY",mixed.at("/selected/OI/clock").asText());
        assertEquals("RECEIPT_ONLY",mixed.at("/selected/BOOK/clock").asText());
        assertEquals(100.25,mixed.at("/selected/PRICE/fields/PRICE/number").asDouble());
        assertEquals(101.25,mixed.at("/comparison/DHAN/fields/PRICE/number").asDouble());
        assertEquals(5100000,authority.replay(receipt.path("decisionId").asLong())
                .at("/decision/selection/selected/OI/fields/OI/number").asInt());
        await().atMost(Duration.ofSeconds(20)).until(() -> db.queryForObject(
                "SELECT count(*) FROM dhan_acquisition WHERE acknowledged_at IS NOT NULL",Integer.class)==15);
        verifyCommitted(broker,json,db,mappings,8,15);
        verifyPriceWitness(feed,authority,mappings,db);
        await().atMost(Duration.ofSeconds(20)).until(() -> db.queryForObject(
                "SELECT count(*) FROM dhan_acquisition WHERE acknowledged_at IS NOT NULL",Integer.class)==19);
        verifyCommitted(broker,json,db,mappings,8,19);
        // The fixture socket has no network pump. Keep that independent transport alive
        // while waiting for the minute boundary, without injecting a single market tick.
        try (var keepalive = java.util.concurrent.Executors.newSingleThreadScheduledExecutor()) {
            var pings = keepalive.scheduleAtFixedRate(
                    () -> heartbeat.recordActivity(primary.getConnectionId()), 0, 1,
                    java.util.concurrent.TimeUnit.SECONDS);
            await().atMost(Duration.ofSeconds(80)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
                // Three distinct transport receipts at a repeated cumulative counter
                // cannot establish three trades. No opening balance was supplied.
                assertEquals(3,db.queryForObject("""
                        SELECT count(DISTINCT delivery_id) FROM market_tick_observations
                        WHERE instrument_token=1026 AND candle_provider='KITE' AND last_price=100.25
                          AND volume_traded=1000000 AND open_interest=5000000
                        """,Integer.class));
                assertEquals(4,db.queryForObject("""
                        SELECT count(DISTINCT instrument_token) FROM live_candle_rebuild
                        WHERE provider='KITE' AND instrument_token IN (769,1026,1282,1538)
                          AND last_error='UNKNOWN_COUNTER_BASELINE'
                        """,Integer.class));
                assertEquals(0,db.queryForObject("""
                        SELECT count(*) FROM market_candles_1m WHERE instrument_token IN (769,1026,1282,1538)
                        """,Integer.class));
                assertEquals(List.of(257,513),db.queryForList("""
                        SELECT instrument_token FROM historical_archive_outbox
                        WHERE provider='KITE' AND revision=0 ORDER BY instrument_token
                        """,Integer.class));
            });
            assertFalse(pings.isDone());
            pings.cancel(false);
        }
        heartbeat.recordActivity(primary.getConnectionId());
        assertEquals(0,db.queryForObject("SELECT count(*) FROM historical_archive_outbox WHERE provider='DHAN'",Integer.class));
        if (sessions!=null) {
            assertEquals(1,db.queryForObject("select count(*) from dhan_acquisition where product='ROSTER' "
                    +"and evidence#>>'{brokerSession,generation}'='1'",Integer.class));
            var credential=dhanAuth.current().orElseThrow();
            assertEquals("KITE",authority.current(1026,key).at("/decision/selection/selected/PRICE/source").asText());
            send(feed,dhan(50,10,0,0).putShort((short)806));
            assertTrue(dhanAuth.active(credential));
            assertTrue(dhanAuth.dataDenied());
            assertFalse(gateway.canConnect());
            assertEquals("KITE",authority.current(1026,key).at("/decision/selection/selected/PRICE/source").asText());
            assertFalse(authority.current(1026,key).at("/decision/selection/selected/OI").isObject());
            await().atMost(Duration.ofSeconds(20)).until(() -> db.queryForObject(
                    "SELECT count(*) FROM dhan_acquisition WHERE product='DISCONNECT' AND acknowledged_at IS NOT NULL",
                    Integer.class)==1);
            sessions.owner("revoke",Map.of("generation",1,"mode","LOCAL"));
            await().atMost(Duration.ofSeconds(15)).until(() -> !dhanAuth.hasUsableCredentials());
            await().atMost(Duration.ofSeconds(15)).until(() -> !gateway.canConnect());
            assertTrue(gateway.quote(stock).isEmpty());
            assertTrue(quotes.getLatestQuote(1026).isPresent());
            assertEquals("KITE",authority.current(1026,key).at("/decision/selection/selected/PRICE/source").asText());
            assertFalse(authority.current(1026,key).at("/decision/selection/selected/OI").isObject());
            System.out.println("E09 hybrid local withdrawal fenced Dhan, Kite price retained");
            // No independent source remains after Kite also becomes unavailable.
            primary.setState(ConnectionState.SUSPENDED);
            var unavailable = authority.current(1026,key);
            assertFalse(unavailable.path("currentPriceEligible").asBoolean(true));
            assertFalse(unavailable.at("/decision/selection/selected/OI").isObject());
        }
        System.out.println("E07 EVENTS kite=8 dhanOrdinary=8 dhanDepth=6 pairs=6 price=6 changedOI=1 fallback=1 restoration=1 doubleCount=0");
    }
    static ByteBuffer side(int capacity,int code,int id,int n) {
        var b = ByteBuffer.allocate(12+n*16).order(ByteOrder.LITTLE_ENDIAN);
        b.putShort((short)b.capacity()).put((byte)code).put((byte)(capacity==20?1:2)).putInt(id).putInt(n);
        for (int i=0;i<n;i++) b.putDouble(code==41?500-i:501+i).putInt(i+1).putInt(i+7);
        return b.flip();
    }

    private void verifyCommitted(EmbeddedKafkaBroker broker, com.fasterxml.jackson.databind.ObjectMapper json,
                                 JdbcTemplate db, KiteMappingAuthority mappings, int kiteCount,int dhanCount) throws Exception {
        var ids=new HashSet<String>();
        var offsets=new HashSet<String>();
        var packets=new ArrayList<Integer>();
        var expectedKite=new HashSet<>(db.queryForList("SELECT delivery_id FROM market_tick_deliveries",String.class));
        var expectedDhan=new HashSet<>(db.queryForList("SELECT delivery FROM dhan_acquisition WHERE acknowledged_at IS NOT NULL",String.class));
        assertEquals(kiteCount,expectedKite.size());
        assertEquals(dhanCount,expectedDhan.size());
        int wideCount=0;
        var tokens=new HashSet<Integer>();
        var deliveries=new HashSet<String>();
        try (var consumer = new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                "isolation.level","read_committed","auto.offset.reset","earliest","enable.auto.commit",false),
                new StringDeserializer(),new StringDeserializer())) {
            var partitions=List.of("marketdata.ticks.normalized","fixture.dhan","fixture.wide").stream()
                    .flatMap(topic -> consumer.partitionsFor(topic).stream())
                    .map(p -> new org.apache.kafka.common.TopicPartition(p.topic(),p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var ends=consumer.endOffsets(partitions);
            long stop=System.nanoTime()+Duration.ofSeconds(20).toNanos();
            do {
                for (var record:consumer.poll(Duration.ofMillis(400))) {
                    assertTrue(record.partition()>=0 && record.offset()>=0);
                    var at=record.topic()+"/"+record.partition()+"/"+record.offset();
                    assertTrue(offsets.add(at));
                    var event=json.readTree(record.value());
                    if (record.topic().startsWith("fixture.")) {
                        boolean wide = event.path("product").asText().equals("FULL") && event.at("/data/security").asInt()==21;
                        assertEquals(wide ? "fixture.wide" : "fixture.dhan",record.topic());
                        assertEquals(wide ? 2 : 1,event.path("schema").asInt());
                        assertEquals("DHAN",event.path("provider").asText());
                        assertFalse(event.path("analyticsEligible").asBoolean(true));
                        String id=event.path("delivery").asText();
                        assertTrue(deliveries.add(id));
                        checkDhanDelivery(event);
                        assertEquals(event.at("/binding/canonical").asText(),record.key());
                        if (wide) {
                            wideCount++;
                            assertEquals(4294967295L,event.at("/observations/0/fields/BIDS/levels/4/quantity").asLong());
                            assertEquals("side-u32",event.at("/observations/0/fields/BIDS/type").asText());
                        }
                        if (kiteCount==8 && dhanCount==14)
                            System.out.println("E08 COMMITTED "+at+" "+id);
                        assertTrue(db.queryForObject("SELECT evidence=?::jsonb FROM dhan_acquisition WHERE delivery=?",
                                Boolean.class,record.value(),id));
                    } else {
                        int token=event.at("/metadata/instrumentToken").asInt();
                        tokens.add(token);
                        var wire=event.at("/payload/wireObservation");
                        var d=json.treeToValue(wire.path("delivery"),com.marketdata.observation.Delivery.class);
                        assertTrue(ids.add(d.key()));
                        assertEquals(0,d.component());
                        packets.add(d.packet());
                        assertTrue(db.queryForObject("""
                                SELECT instrument_token=? AND observation_provenance->'wire'=?::jsonb
                                FROM market_tick_deliveries WHERE delivery_id=?
                                """,Boolean.class,token,wire.toString(),d.key()));
                        if (kiteCount==8 && dhanCount==14)
                            System.out.println("E08 COMMITTED "+at+" "+d.key());
                        assertEquals(mappings.live(token,false).orElseThrow().canonical().toString(),
                                event.at("/metadata/canonicalInstrumentId").asText());
                        assertEquals("KITE",event.at("/payload/wireObservation/delivery/provider").asText());
                        assertEquals(token==257?25000:token==513?15:100.25,event.at("/payload/lastPrice").asDouble());
                        if (token>=769) {
                            // Tree conversion strips trailing decimal zeros. Read the typed payload
                            // directly from the committed bytes for the scale-sensitive book check.
                            var packet=json.readValue(record.value(),new TypeReference<MarketEventEnvelope<NormalizedTick>>() {});
                            checkKiteFull(packet.payload());
                        }
                        if (token==1026) {
                            assertEquals(1000000,event.at("/payload/totalVolume").asLong());
                            assertEquals(5000000,event.at("/payload/openInterest").asLong());
                        }
                    }
                }
            } while (partitions.stream().anyMatch(p -> consumer.position(p)<ends.get(p)) && System.nanoTime()<stop);
            for (var p:partitions) assertEquals(ends.get(p).longValue(),consumer.position(p));
        }
        assertEquals(Set.of(257,513,769,1026,1282,1538),tokens);
        assertEquals(expectedKite,ids);
        assertEquals(expectedDhan,deliveries);
        assertEquals(kiteCount+dhanCount,offsets.size());
        assertEquals(dhanCount==19 ? 3 : dhanCount-12,wideCount);
        Collections.sort(packets);
        assertEquals(kiteCount==6 ? List.of(0,1,2,3,4,5) : List.of(0,0,0,1,2,3,4,5),packets);
    }

    private static void checkDhanDelivery(JsonNode event) {
        var data = event.path("data");
        var delivery = event.path("delivery").asText();
        var source = event.path("sourceId").asText();
        if (event.path("product").asText().startsWith("DEPTH_")) {
            int tier = data.path("capacity").asInt();
            int frame = Integer.parseInt(delivery.split("/")[1]);
            assertEquals(source+"/"+frame+"/0",delivery);
            assertTrue(tier==20 || tier==200);
            assertEquals(tier==20?11:32,event.at("/binding/key/securityId").asInt());
            assertEquals(frame==2 ? "ASK" : "BID",data.path("side").asText());
            int n=frame==3 ? 2 : tier;
            assertEquals(n,data.path("levels").size());
            for (int i=0;i<n;i++) {
                var row=data.path("levels").get(i);
                assertEquals(1+i,row.path("rank").asInt());
                assertEquals(1+i,row.path("quantity").asInt());
                assertEquals(7+i,row.path("orders").asInt());
                assertEquals(frame==2 ? 501+i : 500-i,row.path("price").asDouble());
            }
            return;
        }
        int n=data.at("/capture/frame").asInt();
        assertEquals("v1:DHAN:"+source+":"+n+":0:0",delivery);
        assertEquals(1,event.path("observations").size());
        var o=event.path("observations").get(0);
        assertEquals(0,o.at("/delivery/packet").asInt(-1));
        assertEquals(0,o.at("/delivery/component").asInt(-1));
        assertEquals(event.at("/binding/canonical"),o.at("/scope/canonical"));
        assertEquals(event.path("master"),o.at("/scope/master"));
        assertEquals(event.path("receipt"),o.at("/clocks/receipt"));
        assertEquals(n<3 ? "IDX_I" : n==3 ? "NSE_EQ" : "NSE_FNO",o.at("/scope/segment").asText());
        int[] ids={11,12,11,21,31,32,21,21,21,31,31,31,31};
        double[] prices={25000,15,100.25,100.25,100.50,100.25,0,101.25,99,100,102,98,103};
        assertEquals(ids[n-1],o.at("/scope/securityId").asInt());
        if (n==7) {
            assertFalse(o.path("fields").has("PRICE"));
            assertEquals(0,o.at("/fields/OI/number").asLong(-1));
        } else {
            assertEquals(prices[n-1],o.at("/fields/PRICE/number").asDouble());
            if (n>2) {
                assertEquals(1000000,o.at("/fields/VOLUME/number").asLong());
                assertEquals(n==3 ? 0 : n==9 ? 5100000 : 5000000,o.at("/fields/OI/number").asLong(-1));
                assertEquals(6000000,o.at("/fields/OI_HIGH/number").asLong());
                assertEquals(4000000,o.at("/fields/OI_LOW/number").asLong());
                var fields=o.path("fields");
                assertEquals(5,fields.at("/LAST_QUANTITY/number").intValue());
                assertEquals(99,fields.at("/AVERAGE/number").intValue());
                assertEquals(25,fields.at("/BUY_TOTAL/number").intValue());
                assertEquals(23,fields.at("/SELL_TOTAL/number").intValue());
                assertEquals(98,fields.at("/OPEN/number").intValue());
                assertEquals(110,fields.at("/HIGH/number").intValue());
                assertEquals(90,fields.at("/LOW/number").intValue());
                assertFalse(fields.has("PRIOR_CLOSE"));
                if (ids[n-1]==31) assertEquals(97.25,fields.at("/DAY_CLOSE/number").doubleValue());
                else assertEquals("UNKNOWN",fields.at("/DAY_CLOSE/presence").asText());
                assertEquals(o.at("/clocks/receipt"),o.at("/clocks/knownAt"));
                for (int rank=0;rank<5;rank++) {
                    var bid=fields.at("/BIDS/levels/"+rank);
                    var ask=fields.at("/ASKS/levels/"+rank);
                    assertEquals(ids[n-1]==21 && rank==4 ? 4294967295L : 11+rank,bid.path("quantity").longValue());
                    assertEquals(18+rank,ask.path("quantity").intValue());
                    assertEquals(3,bid.path("orderCount").intValue());
                    assertEquals(4,ask.path("orderCount").intValue());
                    assertEquals(99-rank,bid.path("price").doubleValue());
                    assertEquals(102+rank,ask.path("price").doubleValue());
                }
            }
        }
    }

    // The call uses Dhan as its price source. Keep the Phase 8 checkpoints independent.
    private static void verifyPriceWitness(DhanStartupTest.Feed feed,HybridAuthority authority,
                                           KiteMappingAuthority mappings,JdbcTemplate db) {
        var key=mappings.live(1282,false).orElseThrow().canonical();
        int trade=(int)Instant.now().getEpochSecond();
        var bad=full(2,31,trade+61,100);
        send(feed,bad);
        var rejected=authority.current(1282,key);
        String path="/decision/selection/selected/PRICE/";
        String number=path+"fields/PRICE/number";
        assertEquals(100.50,rejected.at(number).doubleValue());
        assertEquals(5,rejected.at(path+"delivery/frame").intValue());
        assertArrayEquals(bad.array(),db.queryForObject("""
                SELECT original FROM dhan_acquisition WHERE product='FULL' AND price=100
                AND last_trade>received_at AND evidence#>>'{data,security}'='31'
                """,byte[].class));
        send(feed,full(2,31,trade,102));
        var newer=authority.current(1282,key);
        send(feed,full(2,31,trade-1,98));
        var delayed=authority.current(1282,key);
        send(feed,full(2,31,trade,103));
        var equal=authority.current(1282,key);
        System.out.printf("E08R1 current newer=%s delayed=%s equal=%s reason=%s%n",
                newer.at(number).asText("-"),delayed.at(number).asText("-"),equal.at(number).asText("-"),
                newer.at("/decision/selection/withheld/PRICE").asText("-"));
        assertEquals(102,newer.at(number).doubleValue());
        assertEquals(102,delayed.at(number).doubleValue());
        assertEquals(newer.at(path+"delivery"),delayed.at(path+"delivery"));
        assertEquals(103,equal.at(number).doubleValue());
        assertEquals(13,equal.at(path+"delivery/frame").asInt());
        assertEquals("DHAN",equal.at(path+"source").asText());
        assertEquals(102,authority.replay(newer.path("decisionId").asLong()).at(number).doubleValue());
        assertFalse(authority.replay(rejected.path("decisionId").asLong()).path("currentPriceEligible").asBoolean(true));
    }

    private void checkKiteFull(NormalizedTick packet) {
        var wire=packet.wireObservation();
        var row=ticks.byDelivery(wire.delivery()).orElseThrow();
        var day=wire.fields();
        boolean equity=packet.instrumentToken()==769;
        assertEquals(100.25,packet.lastPrice().doubleValue());
        assertEquals(5,packet.lastTradedQuantity());
        assertEquals(99,packet.averagePrice().doubleValue());
        assertEquals(25,packet.totalBuyQuantity());
        assertEquals(23,packet.totalSellQuantity());
        assertEquals(1000000L,packet.totalVolume());
        assertEquals(equity ? 0L : 5000000L,packet.openInterest());
        assertEquals(equity ? 0L : 6000000L,packet.oiDayHigh());
        assertEquals(equity ? 0L : 4000000L,packet.oiDayLow());
        assertEquals(98,day.dayOpen().doubleValue());
        assertEquals(110,day.dayHigh().doubleValue());
        assertEquals(90,day.dayLow().doubleValue());
        assertEquals(97,day.close().doubleValue());
        assertEquals(2,day.divisorPowerOfTen());
        assertEquals(Instant.ofEpochSecond(day.lastTradeSeconds()),packet.lastTradedTimestamp());
        assertEquals(Instant.ofEpochSecond(day.exchangeSeconds()),packet.exchangeTimestamp());
        for (int i=0;i<5;i++) {
            var bid=packet.marketDepth().bids()[i];
            var ask=packet.marketDepth().asks()[i];
            assertEquals(50+i,bid.quantity());
            assertEquals(55+i,ask.quantity());
            assertEquals(2,bid.orderCount());
            assertEquals(2,ask.orderCount());
            assertEquals(0,BigDecimal.valueOf(9900-5L*i,2).compareTo(bid.price()));
            assertEquals(0,BigDecimal.valueOf(10225+5L*i,2).compareTo(ask.price()));
        }
        assertEquals(wire.delivery(),row.provenance().wire().delivery());
        assertEquals(packet.instrumentToken(),row.instrumentToken());
        assertEquals(packet.lastTradedQuantity(),row.lastTradedQuantity());
        assertEquals(0,packet.averagePrice().compareTo(row.averageTradedPrice()));
        assertEquals(packet.totalBuyQuantity(),row.totalBuyQuantity());
        assertEquals(packet.totalSellQuantity(),row.totalSellQuantity());
        assertEquals(packet.totalVolume(),row.volumeTraded());
        assertEquals(packet.openInterest(),row.openInterest());
        assertEquals(packet.oiDayHigh(),row.openInterestDayHigh());
        assertEquals(packet.oiDayLow(),row.openInterestDayLow());
        assertArrayEquals(packet.marketDepth().bids(),row.marketDepth().bids());
        assertArrayEquals(packet.marketDepth().asks(),row.marketDepth().asks());
        assertTrue(packet.marketDepth().sameLevels(row.marketDepth()));
        assertEquals(packet.systemIngressTimestamp(),row.systemIngressTimestamp());
        assertEquals(packet.exchangeTimestamp(),row.exchangeTimestamp());
        assertEquals(packet.lastTradedTimestamp(),row.lastTradedTimestamp());
    }
}
