package com.marketdata.dhan;

import com.fasterxml.jackson.databind.*;
import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.config.application.*;
import com.marketdata.config.kafka.KafkaProducerConfig;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.rust.RustFrameForwardingBridge;
import com.marketdata.connectivity.websocket.JavaNetDhanWebSocketClient;
import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.dhan.*;
import com.marketdata.observation.ObservationJournal;
import com.sun.net.httpserver.HttpServer;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.context.support.TestPropertySourceUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static com.marketdata.dhan.DhanSettings.Product.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DhanAcquisitionTest {
    @org.junit.jupiter.api.io.TempDir java.nio.file.Path receipts;
    @org.springframework.boot.test.context.TestConfiguration
    @org.springframework.transaction.annotation.EnableTransactionManagement
    static class Transactions {}

    static final LocalDate TODAY = LocalDate.now(ZoneId.of("Asia/Kolkata"));
    static final LocalDate EXPIRY = TODAY.plusDays(6);
    static final int TRADE = (int)TODAY.atTime(10,0).atZone(ZoneId.of("Asia/Kolkata")).toEpochSecond();
    static final String TOPIC = "offline.dhan";
    static final ObjectMapper JSON = new JacksonConfig().objectMapper();
    static final String CSV = """
            SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_SMST_SECURITY_ID,SEM_INSTRUMENT_NAME,SEM_TRADING_SYMBOL,SEM_LOT_UNITS,SEM_EXPIRY_DATE,SEM_STRIKE_PRICE,SEM_OPTION_TYPE,SEM_TICK_SIZE,SEM_EXPIRY_FLAG
            NSE,I,11,INDEX,SPOT,1,,,,5,
            NSE,I,12,INDEX,VIX,1,,,,5,
            NSE,E,11,EQUITY,STOCK,1,,,,5,
            NSE,D,21,FUTIDX,ROOT-FUT,65,%1$s,,,5,M
            NSE,D,31,OPTIDX,ROOT-CALL,65,%1$s,25000,CE,5,M
            NSE,D,32,OPTIDX,ROOT-PUT,65,%1$s,25000,PE,5,M
            NSE,D,33,OPTIDX,ROOT-CALL2,65,%1$s,25050,CE,5,M
            NSE,D,34,OPTIDX,ROOT-PUT2,65,%1$s,25050,PE,5,M
            NSE,D,35,OPTIDX,ROOT-OLD,65,2000-01-01,25050,PE,5,M
            """.formatted(EXPIRY);

    static DhanSettings settings() { return settings(false); }

    private static DhanSettings settings(boolean recovery) {
        return new DhanSettings("SPOT","VIX","ROOT","test-1", List.of("STOCK"),1,1,1,List.of(),0,0,
                List.of("STOCK"),List.of("ROOT-FUT"),List.of("SPOT","STOCK"),4,Duration.ofSeconds(4),
                true,false,recovery ? Set.of(DhanSettings.Product.LTP) : EnumSet.allOf(DhanSettings.Product.class),List.of("RSI_14"),"5",10,
                Duration.ofMinutes(1),Duration.ofMinutes(5),TOPIC);
    }

    static ByteBuffer packet(int code,int size,int segment,int id) {
        return ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN).put((byte)code)
                .putShort((short)size).put((byte)segment).putInt(id);
    }

    static ByteBuffer prices(int code, int id) {
        var b = packet(code,code==4?50:162,2,id);
        b.putFloat(100.25f).putShort((short)2).putInt(TRADE)
                .putFloat(99.5f).putInt(21000).putInt(501).putInt(600);
        if (code==8) b.putInt(0).putInt(55).putInt(0);
        b.putFloat(98).putFloat(0).putFloat(104).putFloat(97);
        if (code==8) for (int i=0;i<5;i++) b.putInt(i+10).putInt(i+20).putShort((short)1).putShort((short)3)
                .putFloat(100-i).putFloat(101+i);
        return b.flip();
    }

    static ByteBuffer side(int capacity,int code,int id,int n) {
        var b = ByteBuffer.allocate(12+n*16).order(ByteOrder.LITTLE_ENDIAN);
        b.putShort((short)b.capacity()).put((byte)code).put((byte)(capacity==20?1:2)).putInt(id).putInt(n);
        for (int i=0;i<n;i++) b.putDouble(code==41?500-i:501+i).putInt(i+1).putInt(i+7);
        return b.flip();
    }

    @Test void configuredSocketToSqlKafkaAndRestArchive() throws Exception {
        exercise(false,false);
    }

    @Test void scheduledRefreshRecoversWithoutAnotherNotification() throws Exception {
        exercise(true,false);
    }

    private static void tick(DhanGateway gateway) throws Exception {
        var busy = (java.util.concurrent.atomic.AtomicBoolean)ReflectionTestUtils.getField(gateway,"scheduling");
        gateway.tick();
        org.awaitility.Awaitility.await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(1))
                .atMost(Duration.ofSeconds(20)).until(() -> !busy.get());
    }

    @Test void preCommitFailureSurvivesTakeoverAndPreservesWholeFrame() throws Exception {
        exercise(false,true);
    }

    @Test void openingBurstAcrossContractsAndExpiries() throws Exception {
        exercise(false,false,true);
    }
    private void exercise(boolean recovery,boolean custody) throws Exception {
        exercise(recovery,custody,false);
    }
    private void exercise(boolean recovery,boolean custody,boolean burst) throws Exception {
        var broker = new EmbeddedKafkaKraftBroker(1,1,TOPIC);
        broker.afterPropertiesSet();
        try (var pg = EmbeddedPostgres.builder().start(); var ctx = new AnnotationConfigApplicationContext()) {
            var db = new JdbcTemplate(pg.getPostgresDatabase());
            for (String name : List.of("11__canonical_instrument_mapping","45__live_gateway_ownership",
                    "51__typed_market_observations","54__gateway_generation","61__dhan_acquisition"))
                new ResourceDatabasePopulator(new ClassPathResource("db/migration/V"+name+".sql")).execute(db.getDataSource());
            var owner = GatewayGenerationTest.gateway(db);
            owner.initialize();
            var named = new NamedParameterJdbcTemplate(db);
            var mapping = new CanonicalInstrumentMappingServiceImpl(new JdbcCanonicalInstrumentRepository(named),
                    new JdbcProviderInstrumentMappingRepository(named),event -> {});
            var props = DhanTestProperties.with(DhanTestProperties.liveDhan("fixture","123",1,burst ? 16 : 12,"FULL"));
            var settings = burst ? new DhanSettings("SPOT","VIX","ROOT","test-1", List.of("STOCK"),2,2,1,
                    List.of(),0,1,List.of("STOCK"),List.of("ROOT-FUT"),List.of("SPOT","STOCK"),4,
                    Duration.ofSeconds(4),true,false,Set.of(),List.of(),"5",10,Duration.ofMinutes(1),
                    Duration.ofMinutes(5),TOPIC) : settings(recovery);
            var loader = mock(DhanInstrumentMappingSyncService.class);
            var entries = new ArrayList<DhanScripMasterParser.Entry>();
            String master=burst ? CSV + """
                    NSE,D,22,FUTIDX,ROOT-NEXT,65,%1$s,,,5,M
                    NSE,D,41,OPTIDX,ROOT-NEXT-CALL,65,%1$s,25000,CE,5,W
                    NSE,D,42,OPTIDX,ROOT-NEXT-PUT,65,%1$s,25000,PE,5,W
                    NSE,D,43,OPTIDX,ROOT-NEXT-CALL2,65,%1$s,25050,CE,5,W
                    NSE,D,44,OPTIDX,ROOT-NEXT-PUT2,65,%1$s,25050,PE,5,W
                    """.formatted(EXPIRY.plusDays(7)) : CSV;
            DhanScripMasterParser.parse(new ByteArrayInputStream(master.getBytes(StandardCharsets.UTF_8)),entries::add);
            when(loader.downloadRoster()).thenReturn(entries);
            var sockets = new ArrayList<WebSocket.Listener>();
            var clients = new ArrayList<WebSocket>();
            var http = mock(HttpClient.class);
            var builder = mock(WebSocket.Builder.class,RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            if (recovery) {
                @SuppressWarnings("unchecked")
                HttpResponse<byte[]> ltp = mock(HttpResponse.class);
                when(ltp.statusCode()).thenReturn(200);
                when(ltp.body()).thenReturn("""
                        {"data":{"IDX_I":{"11":{"last_price":25000.15},"12":{"last_price":14.1}},
                        "NSE_EQ":{"11":{"last_price":150}},"NSE_FNO":{"21":{"last_price":25001}}}}
                        """.getBytes(StandardCharsets.UTF_8));
                doReturn(ltp).when(http).send(any(),any());
            }
            when(builder.buildAsync(any(),any())).thenAnswer(inv -> {
                WebSocket.Listener listener = inv.getArgument(1);
                var socket = mock(WebSocket.class);
                when(socket.sendText(anyString(),eq(true))).thenReturn(CompletableFuture.completedFuture(socket));
                when(socket.sendClose(anyInt(),anyString())).thenReturn(CompletableFuture.completedFuture(socket));
                clients.add(socket);
                sockets.add(listener);
                listener.onOpen(socket);
                return CompletableFuture.completedFuture(socket);
            });
            var kafka = new KafkaProperties();
            kafka.setBootstrapServers(List.of(broker.getBrokersAsString()));
            var producer = new KafkaProducerConfig(JSON,kafka).durableKafkaTemplate();
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(ctx,"marketdata.provider.live-selection=DHAN",
                    "marketdata.provider.dhan.pro.receipt-directory="+receipts.toString().replace(File.separatorChar,'/'));
            var beans = ctx.getBeanFactory();
            beans.setConversionService(new org.springframework.boot.convert.ApplicationConversionService());
            beans.registerSingleton("liveGatewayOwnership",owner);
            beans.registerSingleton("durableKafkaTemplate",producer);
            beans.registerSingleton("wsHttpClient",http);
            beans.registerSingleton("mapper",JSON);
            beans.registerSingleton("db",db);
            beans.registerSingleton("transactionManager",
                    new org.springframework.jdbc.datasource.DataSourceTransactionManager(db.getDataSource()));
            ctx.register(Transactions.class);
            beans.registerSingleton("config",props);
            beans.registerSingleton("settings",settings);
            beans.registerSingleton("master",loader);
            beans.registerSingleton("mapping",mapping);
            beans.registerSingleton("heartbeat",mock(HeartbeatMonitor.class));
            var health = new com.marketdata.observability.health.WebSocketLivenessHealthIndicator(
                    Clock.systemUTC(),new io.micrometer.core.instrument.simple.SimpleMeterRegistry(),30);
            beans.registerSingleton("liveness",health);
            var shadow = mock(RustFrameForwardingBridge.class);
            beans.registerSingleton("shadow",shadow);
            beans.registerSingleton("metrics",mock(com.marketdata.observability.metrics.MarketDataMetricsFacade.class));
            ctx.register(DhanReadiness.class,DhanAuthServiceImpl.class,DhanGateway.class,DhanStore.class,DhanWebSocketConnectionManager.class,
                    JavaNetDhanWebSocketClient.class,DhanConnectionStateManager.class,ObservationJournal.class,
                    LiveMarketDataProvider.class);
            ctx.refresh();
            assertEquals(ProviderName.DHAN,ctx.getBean(LiveMarketDataProvider.class).current());
            assertEquals(ProviderName.KITE,ctx.getBean(LiveMarketDataProvider.class).legacySource());
            var manager = ctx.getBean(DhanWebSocketConnectionManager.class);
            var gateway = ctx.getBean(DhanGateway.class);
            var store = ctx.getBean(DhanStore.class);
            assertEquals("READY_FOR_CONTROLLED_TEST",ctx.getBean(DhanReadiness.class).health().getDetails().get("activation"));
            manager.onApplicationReady();
            assertEquals(4,sockets.size());
            verify(clients.get(0)).sendText(contains("\"RequestCode\":21"),eq(true));
            verify(clients.get(0)).sendText(contains("\"RequestCode\":15"),eq(true));
            verify(clients.get(1)).sendText(contains("\"SecurityId\":\"21\""),eq(true));
            verify(clients.get(2)).sendText(contains("\"InstrumentCount\":1"),eq(true));
            verify(clients.get(3)).sendText(contains("\"InstrumentCount\":2"),eq(true));
            if (burst) {
                try {
                    DhanCustodyTest.opening(sockets.getFirst(),clients.getFirst(),db,gateway,store,broker.getBrokersAsString());
                } finally { ((org.springframework.kafka.core.DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy(); }
                return;
            }
            if (custody) {
                try {
                    ((DhanRest)ReflectionTestUtils.getField(gateway,"rest")).stop();
                    var roster=(DhanRoster)ReflectionTestUtils.getField(gateway,"current");
                    var connected=manager.getPrimaryConnection().orElseThrow();
                    var connection=connected.getConnectionId().value()+"/"+connected.dhanAttempt();
                    DhanCustodyTest.exercise(receipts,db,owner,store,gateway,roster,connection,producer,
                            broker.getBrokersAsString());
                } finally { ((org.springframework.kafka.core.DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy(); }
                return;
            }
            if (recovery) {
                var downloads = new java.util.concurrent.atomic.AtomicInteger();
                doAnswer(call -> {
                    if (downloads.incrementAndGet()==1) throw new java.io.UncheckedIOException(new IOException("fixture"));
                    return entries;
                }).when(loader).downloadRoster();
                gateway.retryPolicy(Duration.ofSeconds(1),Duration.ofSeconds(2),3,Duration.ofSeconds(10));
                var start = Instant.ofEpochSecond(TRADE);
                java.util.function.LongConsumer at = offset -> ReflectionTestUtils.setField(gateway,"clock",
                        Clock.fixed(start.plusSeconds(offset),ZoneOffset.UTC));
                at.accept(0);
                gateway.requestMaster();
                tick(gateway);
                assertTrue(gateway.canConnect());
                assertEquals("RETRY_PENDING",gateway.health().getDetails().get("master"));
                for (int i=0;i<59;i++) tick(gateway);
                assertEquals(1,downloads.get());
                assertEquals(4,sockets.size());
                at.accept(1);
                tick(gateway);
                assertEquals(2,downloads.get());
                assertEquals(8,sockets.size());
                assertTrue(gateway.canConnect());
                assertEquals("INSTALLED",gateway.health().getDetails().get("master"));
                System.out.println("E06 REFRESH initial=4 retained=true cycles=60 autonomous=1 available=true");
                verify(clients.get(4),never()).sendText(contains("\"SecurityId\":\"31\""),eq(true));
                when(clients.get(4).sendText(contains("\"RequestCode\":21"),eq(true)))
                        .thenReturn(CompletableFuture.failedFuture(new IOException("ambiguous")));
                sockets.get(4).onBinary(clients.get(4),packet(2,16,0,11).putFloat(25000).putInt(0).flip(),true);
                tick(gateway);
                assertFalse(gateway.canConnect());
                assertEquals("RETRY_PENDING",gateway.health().getDetails().get("master"));
                at.accept(2);
                tick(gateway);
                assertEquals(12,sockets.size());
                var replacement = (DhanRoster)ReflectionTestUtils.getField(gateway,"current");
                assertSame(replacement,ReflectionTestUtils.getField(ReflectionTestUtils.getField(gateway,"rest"),"active"));
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(15)).until(() -> {
                    tick(gateway);
                    return db.queryForObject("""
                            SELECT count(*) FROM dhan_acquisition WHERE product='REST_LTP'
                              AND master=? AND canonical=? AND evidence#>>'{data,result,last_price}'='25000.15'
                            """,Integer.class,replacement.master,replacement.spot().canonical()) == 1;
                });
                verify(clients.get(9)).sendText(contains("\"SecurityId\":\"21\""),eq(true));
                verify(clients.get(10)).sendText(contains("\"InstrumentCount\":1"),eq(true));
                verify(clients.get(11)).sendText(contains("\"InstrumentCount\":2"),eq(true));
                verify(clients.get(8),never()).sendText(contains("\"SecurityId\":\"31\""),eq(true));
                sockets.get(8).onBinary(clients.get(8),packet(2,16,0,11).putFloat(25000).putInt(0).flip(),true);
                tick(gateway);
                tick(gateway);
                verify(clients.get(8),times(1)).sendText(contains("\"SecurityId\":\"31\""),eq(true));
                assertEquals("UNRESOLVED",owner.health().getDetails().get("marketCoverage"));

                var invalid = new ArrayList<DhanScripMasterParser.Entry>();
                String incomplete = CSV.replace("NSE,E,11,","NSE,E,901,").replace("ROOT-PUT2","OTHER-PUT2");
                DhanScripMasterParser.parse(new ByteArrayInputStream(incomplete.getBytes(StandardCharsets.UTF_8)),invalid::add);
                doReturn(invalid).when(loader).downloadRoster();
                gateway.requestMaster();
                tick(gateway);
                assertEquals("CANDIDATE_REJECTED",gateway.health().getDetails().get("master"));
                assertSame(replacement,ReflectionTestUtils.getField(gateway,"current"));
                assertEquals(0,db.queryForObject("""
                        SELECT count(*) FROM provider_instrument_mappings
                        WHERE provider='DHAN' AND provider_instrument_id=?
                        """,Integer.class,Long.toString((1L<<32)|901L)));
                assertEquals(3,count(db,"dhan_acquisition where product='ROSTER'"));
                var attempts = new java.util.concurrent.atomic.AtomicInteger();
                doAnswer(call -> {
                    attempts.incrementAndGet();
                    throw new java.io.UncheckedIOException(new IOException("offline"));
                }).when(loader).downloadRoster();
                at.accept(20);
                tick(gateway);
                assertEquals(0,attempts.get());
                gateway.requestMaster();
                for (long seconds : new long[]{20,21,22,23,32}) {
                    at.accept(seconds);
                    if (seconds==32) gateway.requestMaster();
                    tick(gateway);
                }
                assertEquals(3,attempts.get());
                assertEquals(12,sockets.size());
                at.accept(33);
                tick(gateway);
                assertEquals(4,attempts.get());
                at.accept(86400);
                tick(gateway);
                assertFalse(gateway.canConnect());
                assertNull(ReflectionTestUtils.getField(gateway,"current"));
                assertEquals(1,GatewayGenerationTest.fence(db,owner.executionId(),owner.generation()));
                owner.checkRegistration();
                at.accept(86500);
                tick(gateway);
                assertEquals(5,attempts.get());
                assertEquals(12,sockets.size());
                ((org.springframework.kafka.core.DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy();
                return;
            }
            var listener = sockets.getFirst();
            var ws = clients.getFirst();
            listener.onBinary(ws,packet(2,16,0,11).putFloat(25000.25f).putInt(0).flip(),true);
            assertEquals("STREAMING_ACTIVE",health.health().getDetails().get("state"));
            var roster = (DhanRoster) ReflectionTestUtils.getField(gateway,"current");
            assertFalse(roster.symbols.containsKey("ROOT-OLD"));
            var call = roster.symbols.get("ROOT-CALL");
            var next = roster.plan(new java.math.BigDecimal("25000.25"));
            assertTrue(next.contains(call.key()));
            assertFalse(roster.plan(new java.math.BigDecimal("25050")).contains(call.key()));
            var combined = ByteBuffer.allocate(162+50+12+16).put(prices(8,21)).put(prices(4,21))
                    .put(packet(5,12,2,21).putInt(89).flip()).put(packet(6,16,2,21).putFloat(94).putInt(88).flip()).flip();
            listener.onBinary(ws,combined.slice(0,17),false);
            listener.onBinary(ws,combined.slice(17,combined.remaining()-17),true);
            var future = roster.symbols.get("ROOT-FUT").key();
            var originalConnection = manager.getPrimaryConnection().orElseThrow();
            ((DhanRest)ReflectionTestUtils.getField(gateway,"rest")).stop(); // REST has its own loopback fixture
            gateway.reconcile();
            assertTrue(manager.allocatedInstruments(originalConnection.getConnectionId()).contains(call.key()));
            listener.onBinary(ws,packet(2,16,0,11).putFloat(25050f).putInt(0).flip(),true);
            gateway.reconcile();
            assertFalse(manager.allocatedInstruments(originalConnection.getConnectionId()).contains(call.key()));
            assertTrue(manager.allocatedInstruments(originalConnection.getConnectionId()).contains(
                    roster.symbols.get("ROOT-CALL2").key()));
            var now = Instant.now();
            String conn = originalConnection.getConnectionId().value()+"/"+originalConnection.dhanAttempt();
            var source = (UUID)ReflectionTestUtils.getField(listener,"source");
            var oi = packet(5,12,2,21).putInt(80).array();
            gateway.receive(conn,source,17,now,44,oi);
            gateway.receive(conn,source,17,now,44,oi);
            assertEquals(2,count(db,"dhan_acquisition where product='OI_ONLY'"));
            assertEquals("QUOTE",gateway.quote(future).orElseThrow().get("product").asText());
            var depth = packet(3,112,1,11).putFloat(101.5f).put(prices(8,21).slice(62,100));
            listener.onBinary(ws,depth.flip(),true);
            assertEquals(2,event(db,"DEPTH").path("observations").size());
            listener.onBinary(ws,packet(7,8,0,0).flip(),true);
            listener.onBinary(ws,prices(8,777),true);
            listener.onBinary(ws,ByteBuffer.wrap(new byte[]{5,12}),true);
            assertTrue(gateway.quote(future).isEmpty());
            verifyNoInteractions(shadow);
            assertEquals(10,count(db,"typed_market_observations"));
            assertEquals(2,count(db,"dhan_acquisition where product='QUARANTINE'"));
            assertEquals(2,count(db,"dhan_acquisition where price=100.25"));
            assertEquals(1,count(db,"dhan_observed_minutes where snapshots=2 and high=100.25 and not analytics_eligible"));
            JsonNode full = event(db,"FULL");
            var observation = full.at("/observations/0");
            assertTrue(observation.at("/clocks/exchange").isNull() || observation.at("/clocks/exchange").isMissingNode());
            assertTrue(observation.path("clocks").hasNonNull("lastTrade"));
            assertEquals(0,observation.at("/fields/OI/number").intValue());
            assertTrue(observation.at("/fields/OI").has("number"));
            assertFalse(event(db,"QUOTE").at("/observations/0/fields").has("OI"));
            assertEquals(14,observation.at("/fields/BIDS/levels/4/quantity").intValue());
            assertEquals(105,observation.at("/fields/ASKS/levels/4/price").intValue());
            assertEquals(21,observation.at("/scope/securityId").asInt());
            assertEquals("NSE_FNO",observation.at("/scope/segment").asText());
            assertEquals("LIVE",observation.at("/scope/role").asText());
            assertEquals(2,event(db,"REFERENCE").path("observations").size());
            assertEquals(0,count(db,"dhan_acquisition where product='OI_ONLY' and price is not null"));
            assertArrayEquals(pricesBytes(db),Base64.getDecoder().decode(full.at("/data/raw").asText()));
            specialists(db,sockets,clients);
            var book = gateway.depth(future).orElseThrow();
            assertEquals(200,book.bid().orElseThrow().at("/data/levels").size());
            assertEquals(2,book.ask().orElseThrow().at("/data/levels").size());
            var dedicated = (DhanSpecialists)ReflectionTestUtils.getField(gateway,"specialists");
            assertTrue(dedicated.book(future,Instant.now().plusSeconds(10)).orElseThrow().bid().isEmpty());
            gateway.receive(conn,source,17,now,44,packet(5,12,2,21).putInt(81).array());
            assertEquals(4,count(db,"dhan_acquisition where product='QUARANTINE'"));
            assertEquals(2,count(db,"dhan_acquisition where product='OI_ONLY'"));
            // Reselect the same strike on the same socket. SQL history survives this transition.
            var secondCall = roster.symbols.get("ROOT-CALL2");
            listener.onBinary(ws,packet(2,16,2,33).putFloat(14).putInt(TRADE).flip(),true);
            assertTrue(gateway.quote(secondCall.key()).isPresent());
            for (float index : new float[]{25000,25050}) {
                listener.onBinary(ws,packet(2,16,0,11).putFloat(index).putInt(0).flip(),true);
                gateway.reconcile();
                assertTrue(gateway.quote(secondCall.key()).isEmpty());
            }
            assertEquals(1,store.history(secondCall.canonical(),"LAST_PRICE",0,10).size());
            listener.onBinary(ws,packet(2,16,2,33).putFloat(15).putInt(TRADE).flip(),true);
            assertEquals(15,gateway.quote(secondCall.key()).orElseThrow()
                    .at("/observations/0/fields/PRICE/number").asInt());
            manager.forceReconnect(originalConnection.getConnectionId()).join();
            assertEquals(5,sockets.size());
            verify(clients.getLast()).sendText(contains("\"RequestCode\":21"),eq(true));
            listener.onBinary(ws,prices(8,21),true);
            assertEquals(1,count(db,"dhan_acquisition where product='FULL'"));
            assertTrue(gateway.quote(future).isEmpty());
            rest(db,store,roster,props);
            var saved = store.history(call.canonical(),"CHAIN",0,100);
            assertEquals(1,saved.size());
            assertEquals("CE",saved.getFirst().at("/data/result/side").asText());
            store.publish();
            store.publish();
            assertEquals(0,count(db,"dhan_acquisition where acknowledged_at is null and topic is not null"));
            int published = count(db,"dhan_acquisition where acknowledged_at is not null");
            var expected = db.queryForMap("select evidence::text from dhan_acquisition where product='FULL'");
            try (var consumer = new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                    "enable.auto.commit",false),new StringDeserializer(),new StringDeserializer())) {
                var part = new TopicPartition(TOPIC,0);
                consumer.assign(List.of(part));
                consumer.seekToBeginning(List.of(part));
                assertEquals(published,consumer.endOffsets(List.of(part)).get(part).intValue());
                var ids = new HashSet<String>();
                for (int i=0;i<8 && ids.size()<published;i++) {
                    for (var msg : consumer.poll(Duration.ofSeconds(2))) {
                        var doc = JSON.readTree(msg.value());
                        assertEquals("DHAN",doc.path("provider").asText());
                        assertTrue(ids.add(doc.path("delivery").asText()));
                        if (doc.path("product").asText().equals("FULL"))
                            assertEquals(JSON.readTree(expected.get("evidence").toString()),doc);
                    }
                }
                assertEquals(published,ids.size());
            } finally { ((org.springframework.kafka.core.DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy(); }
            sockets.getLast().onBinary(clients.getLast(),packet(50,10,0,0).putShort((short)807).flip(),true);
            assertFalse(ctx.getBean(DhanAuthServiceImpl.class).hasUsableCredentials());
            assertEquals("DISCONNECTED",health.health().getDetails().get("state"));
            assertEquals(1,count(db,"dhan_acquisition where product='DISCONNECT'"));
            store.publish();
            assertEquals(1,GatewayGenerationTest.fence(db,owner.executionId(),owner.generation()));
            assertThrows(IllegalStateException.class,() -> store.reserve("fenced",Duration.ofSeconds(1)));
        } finally { broker.destroy(); }
    }

    private static byte[] pricesBytes(JdbcTemplate db) {
        return db.queryForObject("select original from dhan_acquisition where product='FULL'",byte[].class);
    }

    private static int count(JdbcTemplate db,String query) {
        return db.queryForObject("select count(*) from "+query,Integer.class);
    }

    private static JsonNode event(JdbcTemplate db,String product) throws Exception {
        return JSON.readTree(db.queryForObject("select evidence::text from dhan_acquisition where product=? order by admission limit 1",String.class,product));
    }
    private static void specialists(JdbcTemplate db,List<WebSocket.Listener> sockets,List<WebSocket> clients) throws Exception {
        sockets.get(1).onBinary(clients.get(1),side(200,41,21,200),true);
        sockets.get(1).onBinary(clients.get(1),side(200,51,21,2),true);
        sockets.get(2).onBinary(clients.get(2),side(20,51,11,20),true);
        assertEquals(200,event(db,"DEPTH_200_BID").at("/data/levels/199/quantity").asInt());
        assertEquals(2,event(db,"DEPTH_200_ASK").at("/data/levels").size());
        assertEquals(520,event(db,"DEPTH_20_ASK").at("/data/levels/19/price").asInt());
        assertEquals(26,event(db,"DEPTH_20_ASK").at("/data/levels/19/orders").asInt());
        var auction = packet(9,128,1,11).putFloat(100.5f).putInt(110).putInt(140);
        auction.position(120).putInt(-30).putFloat(99);
        sockets.get(3).onBinary(clients.get(3),auction.flip(),true);
        sockets.get(3).onBinary(clients.get(3),packet(10,12,0,11).putFloat(25003).flip(),true);
        assertEquals(-30,event(db,"CAS_AUCTION").at("/data/imbalance").asInt());
        assertEquals(25003,event(db,"CAS_INDEX").path("data").asInt());
        sockets.get(2).onBinary(clients.get(2),side(20,41,11,21),true);
        assertEquals(3,count(db,"dhan_acquisition where product='QUARANTINE'"));
    }

    private static void rest(JdbcTemplate db,DhanStore store,DhanRoster r,ApplicationProperties props) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        var response = new AtomicReference<String>();
        var requested = new AtomicReference<JsonNode>();
        var endpoint = new AtomicReference<String>();
        server.createContext("/v2/",ex -> {
            requested.set(JSON.readTree(ex.getRequestBody()));
            endpoint.set(ex.getRequestURI().getPath());
            boolean rejected = "reject".equals(response.get()) || !"123".equals(ex.getRequestHeaders().getFirst("client-id"))
                    || !"fixture".equals(ex.getRequestHeaders().getFirst("access-token"));
            byte[] payload = response.get().getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(rejected?401:200,payload.length);
            ex.getResponseBody().write(payload);
            ex.close();
        });
        server.start();
        try {
            var auth = new DhanAuthServiceImpl(props);
            var api = new DhanRest(HttpClient.newHttpClient(),auth,store,"http://127.0.0.1:"+server.getAddress().getPort()+"/v2");
            api.plan(r,Set.of(r.spot().key()));
            var requests = api.requests(r,Instant.now());
            assertTrue(api.requests(r,Instant.now()).isEmpty());
            assertTrue(store.reserve("CHAIN",Duration.ofSeconds(30)));
            assertFalse(store.reserve("CHAIN",Duration.ofSeconds(30)));
            for (var job : requests) {
                String data = switch(job.product()) {
                    case EXPIRIES -> "[\""+EXPIRY+"\"]";
                    case CHAIN -> """
                            {"last_price":25000,"oc":{"25000.000000":{
                            "ce":{"security_id":31,"last_price":12.1,"volume":22,"oi":0,"implied_volatility":13.1,
                            "previous_oi":90,"top_ask_quantity":4,"greeks":{"delta":0.53,"theta":-3,"vega":9,"gamma":0.01}},
                            "pe":{"security_id":32,"last_price":12.5,"greeks":{"delta":-0.43}}}}}
                            """;
                    case LTP, OHLC, QUOTE -> """
                            {"IDX_I":{"11":{"last_price":25000.15,"ohlc":{"open":25001,"high":25023,"low":24900,"close":24990}}}}
                            """;
                    case NEWS -> "{\"latestNews\":[{\"headline\":\"fixture\",\"sentiment\":\"neutral\"}]}";
                    case MOVERS -> "[{\"securityId\":11}]";
                    case COMPANY -> "{\"CO\":{\"name\":\"fixture\"}}";
                    case TECHNICAL -> "{\"RSI_14\":52.5}";
                };
                response.set("{\"status\":\"success\",\"data\":"+data+"}");
                api.execute(r,job);
                assertEquals("/v2"+job.product().path,endpoint.get());
                assertEquals(JSON.readTree(JSON.writeValueAsString(job.parameters())),requested.get());
            }
            assertEquals(2,count(db,"dhan_acquisition where product='CHAIN'"));
            assertEquals(2,event(db,"CHAIN_COVERAGE").at("/data/missing").size());
            var leg = event(db,"CHAIN").at("/data/result/providerLeg");
            assertEquals(0.53,leg.at("/greeks/delta").asDouble());
            assertEquals(90,leg.path("previous_oi").asInt());
            assertEquals("fixture",event(db,"NEWS").at("/data/result/latestNews/0/headline").asText());
            assertEquals(52.5,event(db,"TECHNICAL").at("/data/result/RSI_14").asDouble());
            assertEquals("fixture",event(db,"COMPANY").at("/data/result/CO/name").asText());
            assertEquals(11,event(db,"MOVERS").at("/data/result/0/securityId").asInt());
            for (var type : List.of(LTP,OHLC,QUOTE))
                assertEquals(25000.15,event(db,"REST_"+type.name()).at("/data/result/last_price").asDouble());
            var chain = requests.stream().filter(j -> j.product()==CHAIN).findFirst().orElseThrow();
            response.set("{\"data\":{\"oc\":{\"25000\":{\"ce\":{\"security_id\":32,\"last_price\":5}}}}}");
            assertThrows(IllegalArgumentException.class,() -> api.execute(r,chain));
            assertEquals(2,count(db,"dhan_acquisition where product='CHAIN'"));
            response.set("{\"data\":{\"IDX_I\":{\"11\":{\"last_price\":\"bad\"}}}}");
            assertThrows(IllegalArgumentException.class,() -> api.execute(r,
                    requests.stream().filter(j -> j.product()==LTP).findFirst().orElseThrow()));
            response.set("reject");
            assertThrows(IllegalStateException.class,() -> api.execute(r,chain));
            assertFalse(auth.hasUsableCredentials());
        } finally { server.stop(0); }
    }

    @Test void invalidBudgetCannotActivate() {
        assertThrows(IllegalArgumentException.class,() -> settings().validate(2));
        assertEquals(ProviderName.KITE,new LiveMarketDataProvider().current());
    }
}
