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
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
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
        b.putFloat(98).putFloat(code==4 ? 96.75f : 0).putFloat(104).putFloat(97);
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
        exercise(Flow.MARKET);
    }

    @Test void scheduledRefreshRecoversWithoutAnotherNotification() throws Exception {
        exercise(Flow.REFRESH);
    }

    private static void tick(DhanGateway gateway) throws Exception {
        var busy = (java.util.concurrent.atomic.AtomicBoolean)ReflectionTestUtils.getField(gateway,"scheduling");
        gateway.tick();
        org.awaitility.Awaitility.await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(1))
                .atMost(Duration.ofSeconds(20)).until(() -> !busy.get());
    }

    @Test void preCommitFailureSurvivesTakeoverAndPreservesWholeFrame() throws Exception {
        exercise(Flow.CUSTODY);
    }

    @Test void openingBurstAcrossContractsAndExpiries() throws Exception {
        exercise(Flow.OPENING);
    }
    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="phase9.bss",matches=".+")
    void managedSessionChangesWhileObservationsAwaitPublication() throws Exception {
        exercise(Flow.MANAGED);
    }

    @Test void staticOrdinaryEntitlementDenial() throws Exception {
        exercise(Flow.STATIC_DENIAL);
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="phase9.bss",matches=".+")
    void managedDepthEntitlementDenial() throws Exception {
        exercise(Flow.DEPTH_DENIAL);
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="phase9.bss",matches=".+")
    void sealedFrameRecoversBeforePeerCloseAndSubscriptionsResume() throws Exception {
        exercise(Flow.SQL_HOLD);
    }

    private enum Flow { MARKET, REFRESH, CUSTODY, OPENING, CLOCK, MANAGED, STATIC_DENIAL, DEPTH_DENIAL, SQL_HOLD }

    private void exercise(Flow flow) throws Exception {
        boolean pressure=flow==Flow.SQL_HOLD;
        var allowClose=new CompletableFuture<Void>();
        boolean recovery=flow==Flow.REFRESH;
        boolean burst=flow==Flow.OPENING;
        var broker = new EmbeddedKafkaKraftBroker(1,1,TOPIC);
        broker.afterPropertiesSet();
        try (var pg = EmbeddedPostgres.builder().start();
             var firstPeer=pressure ? new com.marketdata.fixture.LoopbackWs(allowClose) : null;
             var secondPeer=pressure ? new com.marketdata.fixture.LoopbackWs() : null;
             var loopback=pressure ? HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build() : null;
             var sessions = pressure || flow==Flow.MANAGED || flow==Flow.DEPTH_DENIAL ? new PackagedSessions(pg,receipts,false) : null;
             var ctx = new AnnotationConfigApplicationContext()) {
            var db = new JdbcTemplate(pg.getPostgresDatabase());
            for (String name : List.of("11__canonical_instrument_mapping","45__live_gateway_ownership",
                    "51__typed_market_observations","54__gateway_generation","61__dhan_acquisition"))
                new ResourceDatabasePopulator(new ClassPathResource("db/migration/V"+name+".sql")).execute(db.getDataSource());
            var owner = GatewayGenerationTest.gateway(db);
            owner.initialize();
            var named = new NamedParameterJdbcTemplate(db);
            var mapping = new CanonicalInstrumentMappingServiceImpl(new JdbcCanonicalInstrumentRepository(named),
                    new JdbcProviderInstrumentMappingRepository(named),event -> {});
            var props = DhanTestProperties.with(sessions!=null ? sessions.configuration(false)
                    : DhanTestProperties.liveDhan("fixture","123",1,burst ? 16 : 12,"FULL"));
            var settings = burst ? new DhanSettings("SPOT","VIX","ROOT","test-1", List.of("STOCK"),2,2,1,
                    List.of(),0,1,List.of("STOCK"),List.of("ROOT-FUT"),List.of("SPOT","STOCK"),4,
                    Duration.ofSeconds(4),true,false,Set.of(),List.of(),"5",10,Duration.ofMinutes(1),
                    Duration.ofMinutes(5),TOPIC) : settings(recovery);
            if (pressure) settings = new DhanSettings("SPOT","VIX","ROOT","test-1",List.of(),1,1,1,
                    List.of(),0,0,List.of(),List.of(),List.of(),1,Duration.ofSeconds(4),
                    true,false,Set.of(),List.of(),"5",10,Duration.ofMinutes(1),Duration.ofMinutes(5),TOPIC);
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
                if (pressure) {
                    var peer=sockets.isEmpty() ? firstPeer : secondPeer;
                    sockets.add(listener);
                    return loopback.newWebSocketBuilder().buildAsync(peer.uri(),listener);
                }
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
            var calendarStore=mock(com.marketdata.calendar.repository.TradingCalendarRepository.class);
            when(calendarStore.attestedVersion(anyInt(),any(),any())).thenReturn(Optional.of("synthetic-calendar"));
            var days=new com.marketdata.calendar.resolver.TradingDayCalculator(calendarStore);
            var calendar=new com.marketdata.calendar.service.TradingCalendarServiceImpl(
                    calendarStore,null,days,null,new com.marketdata.calendar.resolver.MarketSessionResolver(days,calendarStore),
                    null,Clock.systemUTC());
            beans.registerSingleton("contractSessions",new com.marketdata.calendar.service.ContractSessions(
                    calendar,calendarStore,db,Set.of("ROOT")));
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
            var auth = ctx.getBean(DhanAuthServiceImpl.class);
            if (sessions!=null) {
                assertFalse(auth.hasUsableCredentials());
                sessions.issue(1);
                awaitGrant(auth,1);
            }
            assertEquals("READY_FOR_CONTROLLED_TEST",ctx.getBean(DhanReadiness.class).health().getDetails().get("activation"));
            manager.onApplicationReady();
            if (pressure) {
                try {
                    pressure(db, store, gateway, owner, auth, firstPeer, secondPeer, allowClose, broker.getBrokersAsString());
                } finally {
                    allowClose.complete(null);
                    ((org.springframework.kafka.core.DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy();
                }
                return;
            }
            assertEquals(4,sockets.size());
            verify(clients.get(0)).sendText(contains("\"RequestCode\":21"),eq(true));
            verify(clients.get(0)).sendText(contains("\"RequestCode\":15"),eq(true));
            verify(clients.get(1)).sendText(contains("\"SecurityId\":\"21\""),eq(true));
            verify(clients.get(2)).sendText(contains("\"InstrumentCount\":1"),eq(true));
            verify(clients.get(3)).sendText(contains("\"InstrumentCount\":2"),eq(true));
            if (sessions!=null || flow==Flow.STATIC_DENIAL) {
                try {
                    if (flow==Flow.MANAGED) rotate(sessions,auth,db,gateway,store,sockets,clients,broker.getBrokersAsString(),http,manager);
                    if (flow==Flow.DEPTH_DENIAL) {
                        // A genuine expiry still stops consumption until BSS reauthorizes the client.
                        sockets.getFirst().onBinary(clients.getFirst(),packet(50,10,0,0).putShort((short)807).flip(),true);
                        assertEquals(807,auth.rejectionReasonCode());
                        assertFalse(auth.hasUsableCredentials());
                        assertFalse(auth.dataDenied());
                        tick(gateway);
                        for (int i=0;i<4;i++) sockets.get(i).onClose(clients.get(i),1000,"closed");
                        assertTrue(auth.drained());
                        sessions.issue(2);
                        awaitGrant(auth,2);
                        tick(gateway);
                        assertEquals(8,sockets.size());
                        sockets.get(2).onBinary(clients.get(2),depthDenial(),true);
                        assertFalse(auth.dataDenied(),"retired specialist must not block the replacement");
                    }
                    checkDenial(ctx,db,sessions,auth,gateway,sockets,clients,
                            flow==Flow.MANAGED ? 8 : flow==Flow.DEPTH_DENIAL ? 6 : 0);
                    assertEquals("UNRESOLVED",owner.health().getDetails().get("marketCoverage"));
                    assertTrue(manager.forceReconnect(manager.getPrimaryConnection().orElseThrow()
                            .getConnectionId()).isCompletedExceptionally());
                    store.publish();
                    assertEquals(0,count(db,"dhan_acquisition where topic is not null and acknowledged_at is null"));
                } finally { ((org.springframework.kafka.core.DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy(); }
                return;
            }
            if (burst) {
                try {
                    DhanCustodyTest.opening(sockets.getFirst(),clients.getFirst(),db,gateway,store,broker.getBrokersAsString());
                } finally { ((org.springframework.kafka.core.DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy(); }
                return;
            }
            if (flow==Flow.CUSTODY || flow==Flow.CLOCK) {
                try {
                    ((DhanRest)ReflectionTestUtils.getField(gateway,"rest")).stop();
                    var roster=(DhanRoster)ReflectionTestUtils.getField(gateway,"current");
                    var connected=manager.getPrimaryConnection().orElseThrow();
                    var connection=connected.getConnectionId().value()+"/"+connected.dhanAttempt();
                    if (flow==Flow.CLOCK) {
                        new ResourceDatabasePopulator(new ClassPathResource(
                                "db/migration/V16__provider_instrument_master_snapshots.sql")).execute(db.getDataSource());
                        priceClocks(gateway,store,roster,connection,db,owner);
                        return;
                    }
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
            rest(db,store,roster,new DhanAuthServiceImpl(props),"fixture",true,null);
            var saved = store.history(call.canonical(),"CHAIN",0,100);
            assertEquals(1,saved.size());
            assertEquals("CE",saved.getFirst().at("/data/result/side").asText());
            var put=roster.symbols.get("ROOT-PUT");
            var legs=new HashSet<String>();
            for (var binding : List.of(call,put,secondCall)) {
                var page=store.history(binding.canonical(),"CHAIN",0,100);
                assertEquals(1,page.size());
                checkLeg(page.getFirst(),roster,db);
                assertTrue(legs.add(page.getFirst().path("delivery").asText()));
            }
            store.publish();
            store.publish();
            assertEquals(0,count(db,"dhan_acquisition where acknowledged_at is null and topic is not null"));
            int published = count(db,"dhan_acquisition where acknowledged_at is not null");
            var expected = db.queryForMap("select evidence::text from dhan_acquisition where product='FULL'");
            try (var consumer = new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                    "isolation.level","read_committed","enable.auto.commit",false),new StringDeserializer(),new StringDeserializer())) {
                var part = new TopicPartition(TOPIC,0);
                consumer.assign(List.of(part));
                consumer.seekToBeginning(List.of(part));
                assertEquals(published,consumer.endOffsets(List.of(part)).get(part).intValue());
                var ids = new HashSet<String>();
                for (int i=0;i<8 && ids.size()<published;i++) {
                    for (var msg : consumer.poll(Duration.ofSeconds(2))) {
                        var doc = JSON.readTree(msg.value());
                        assertEquals("DHAN",doc.path("provider").asText());
                        var delivery=doc.path("delivery").asText();
                        assertTrue(ids.add(delivery));
                        assertFalse(doc.path("analyticsEligible").asBoolean(true));
                        assertEquals(TOPIC,msg.topic());
                        assertEquals(ids.size()-1L,msg.offset());
                        assertTrue(db.queryForObject("""
                                SELECT evidence=?::jsonb AND coalesce(canonical::text,delivery)=?
                                FROM dhan_acquisition WHERE delivery=? AND topic=?
                                """,Boolean.class,msg.value(),msg.key(),delivery,TOPIC));
                        switch (doc.path("product").asText()) {
                            case "FULL","QUOTE","REFERENCE" -> checkDerivative(doc,roster,db);
                            case "CHAIN" -> {
                                checkLeg(doc,roster,db);
                                assertTrue(legs.remove(delivery));
                            }
                            case "NEWS" -> assertEquals("fixture",doc.at("/data/result/latestNews/0/headline").asText());
                            case "MOVERS" -> assertEquals(11,doc.at("/data/result/0/securityId").asInt());
                            case "TECHNICAL" -> assertEquals(52.5,doc.at("/data/result/RSI_14").doubleValue());
                            case "COMPANY" -> assertEquals("fixture",doc.at("/data/result/CO/name").asText());
                            case "CAS_AUCTION" -> assertEquals(-30,doc.at("/data/imbalance").intValue());
                            case "CAS_INDEX" -> assertEquals(25003,doc.path("data").intValue());
                        }
                        if (doc.path("product").asText().equals("FULL"))
                            assertEquals(JSON.readTree(expected.get("evidence").toString()),doc);
                    }
                }
                assertEquals(published,ids.size());
                assertTrue(legs.isEmpty());
                System.out.printf("E08R1 Dhan committed=%d unique=%d chain=2+sparse missingLegs=2+3%n",published,ids.size());
            } finally { ((org.springframework.kafka.core.DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy(); }
            sockets.getLast().onBinary(clients.getLast(),packet(50,10,0,0).putShort((short)807).flip(),true);
            assertFalse(ctx.getBean(DhanAuthServiceImpl.class).hasUsableCredentials());
            assertEquals(807,auth.rejectionReasonCode());
            assertFalse(auth.dataDenied());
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

    private static void rest(JdbcTemplate db,DhanStore store,DhanRoster r,DhanAuthServiceImpl auth,
                             String expectedToken,boolean reject,DhanRotationInputs inputs) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        var response = new AtomicReference<String>();
        var requested = new AtomicReference<JsonNode>();
        var endpoint = new AtomicReference<String>();
        server.createContext("/v2/",ex -> {
            requested.set(JSON.readTree(ex.getRequestBody()));
            endpoint.set(ex.getRequestURI().getPath());
            boolean rejected = "reject".equals(response.get()) || !"123".equals(ex.getRequestHeaders().getFirst("client-id"))
                    || !expectedToken.equals(ex.getRequestHeaders().getFirst("access-token"));
            byte[] payload = response.get().getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(rejected?401:200,payload.length);
            ex.getResponseBody().write(payload);
            ex.close();
        });
        server.start();
        try {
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
                            "ce":{"security_id":31,"last_price":12.1,"volume":22,"oi":0,"implied_volatility":13.125,
                            "previous_close_price":11.25,"previous_oi":90,"previous_volume":17,
                            "top_bid_price":12.05,"top_bid_quantity":9,"top_ask_price":12.15,"top_ask_quantity":4,
                            "greeks":{"delta":0.53,"theta":-3.15,"vega":9.81,"gamma":0.011234567890123456789}},
                            "pe":{"security_id":32,"last_price":12.5,"volume":73,"oi":101,"implied_volatility":15.375,
                            "previous_close_price":13.05,"previous_oi":0,"previous_volume":82,
                            "top_bid_price":12.45,"top_bid_quantity":6,"top_ask_price":12.55,"top_ask_quantity":11,
                            "greeks":{"delta":-0.43,"theta":-4.25,"vega":8.77,"gamma":0.0185}}}}}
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
                if (inputs!=null) inputs.response(r,job,response.get(),true,false);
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
            for (String invalid : List.of("\"oi\":-1","\"greeks\":{\"delta\":\"bad\"}")) {
                response.set("{\"data\":{\"oc\":{\"25000\":{\"ce\":{\"security_id\":31,\"last_price\":5,"+invalid+"}}}}}");
                assertThrows(IllegalArgumentException.class,() -> api.execute(r,chain));
                if (inputs!=null) inputs.response(r,chain,response.get(),false,false);
            }
            response.set("{\"data\":{\"oc\":{\"25000\":{\"ce\":{\"security_id\":32,\"last_price\":5}}}}}");
            assertThrows(IllegalArgumentException.class,() -> api.execute(r,chain));
            if (inputs!=null) inputs.response(r,chain,response.get(),false,false);
            assertEquals(2,count(db,"dhan_acquisition where product='CHAIN'"));
            response.set("{\"data\":{\"IDX_I\":{\"11\":{\"last_price\":\"bad\"}}}}");
            assertThrows(IllegalArgumentException.class,() -> api.execute(r,
                    requests.stream().filter(j -> j.product()==LTP).findFirst().orElseThrow()));
            if (inputs!=null) inputs.response(r,null,response.get(),false,false);
            response.set("""
                    {"data":{"last_price":25000,"oc":{"25050":{"ce":{"security_id":33,
                    "last_price":5.15,"oi":0,"previous_volume":null,"greeks":{"theta":null}}}}}}
                    """);
            api.execute(r,chain);
            if (inputs!=null) inputs.response(r,chain,response.get(),true,true);
            assertEquals(3,count(db,"dhan_acquisition where product='CHAIN'"));
            assertEquals(1,count(db,"dhan_acquisition where product='CHAIN_COVERAGE' "
                    + "and jsonb_array_length(evidence#>'{data,missing}')=3"));
            if (!reject) return;
            response.set("reject");
            assertThrows(IllegalStateException.class,() -> api.execute(r,chain));
            assertFalse(auth.hasUsableCredentials());
        } finally { server.stop(0); }
    }

    @Test void fiveDownloadFailuresRequireCooldownEvenWithQueuedCron() throws Exception {
        var props=DhanTestProperties.with(DhanTestProperties.liveDhan("fixture","123",1,12,"FULL"));
        var owner=mock(com.marketdata.connectivity.ownership.LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var loader=mock(DhanInstrumentMappingSyncService.class);
        when(loader.downloadRoster()).thenThrow(new java.io.UncheckedIOException(new IOException("offline")));
        var manager=mock(DhanWebSocketConnectionManager.class);
        var health=mock(com.marketdata.observability.health.WebSocketLivenessHealthIndicator.class);
        var gateway=new DhanGateway(props,settings(),owner,loader,null,new DhanAuthServiceImpl(props),
                mock(DhanStore.class),health,mock(HttpClient.class),false);
        gateway.retryPolicy(Duration.ofSeconds(5),Duration.ofMinutes(2),5,Duration.ofMinutes(10));
        var start=Instant.ofEpochSecond(TRADE);
        java.util.function.LongConsumer at=offset -> ReflectionTestUtils.setField(gateway,"clock",
                Clock.fixed(start.plusSeconds(offset),ZoneOffset.UTC));
        at.accept(0);
        gateway.start(manager);
        int downloads=1;
        for(long due:new long[]{5,15,35,75,675}) {
            assertEquals(start.plusSeconds(due).toString(),gateway.health().getDetails().get("nextAttempt"));
            at.accept(due-1);
            gateway.requestMaster();
            tick(gateway);
            verify(loader,times(downloads)).downloadRoster();
            at.accept(due);
            tick(gateway);
            verify(loader,times(++downloads)).downloadRoster();
        }
        verify(manager,never()).startConnections();
        assertFalse(gateway.canConnect());
        assertThrows(IllegalArgumentException.class,()->gateway.retryPolicy(Duration.ofSeconds(-1),
                Duration.ofMinutes(2),5,Duration.ofMinutes(10)));
        assertThrows(IllegalStateException.class,()->new DhanGateway(props,settings(),owner,loader,null,
                new DhanAuthServiceImpl(props),mock(DhanStore.class),health,mock(HttpClient.class),true));
    }

    @Test void invalidBudgetCannotActivate() {
        assertThrows(IllegalArgumentException.class,() -> settings().validate(2));
        assertEquals(ProviderName.KITE,new LiveMarketDataProvider().current());
    }

    @Test void retainedFullPriceUsesOriginalReceiptAfterReaderRestart() throws Exception {
        exercise(Flow.CLOCK);
    }

    private static void priceClocks(DhanGateway gateway,DhanStore store,DhanRoster roster,String connection,
                                    JdbcTemplate db,LiveGatewayOwnership registration) {
        long owner=registration.generation();
        var run=UUID.randomUUID();
        var source=UUID.randomUUID();
        var binding=roster.symbols.get("ROOT-FUT");
        // Use a synthetic same-session installation before all receipt times.
        var opened=Instant.ofEpochSecond(TRADE-60);
        var start=java.sql.Timestamp.from(opened);
        var key=Long.toString(binding.key().compositeToken());
        assertEquals(1,db.update("""
                UPDATE provider_instrument_mappings SET effective_from=?
                WHERE provider='DHAN' AND provider_instrument_id=? AND mapping_version=?
                """,start,key,binding.version()));
        db.update("""
                INSERT INTO instrument_master_snapshot_runs
                (run_id,provider,snapshot_date,started_at,completed_at,run_status,total_parsed,total_persisted)
                VALUES (?,'DHAN',?,?,?,'COMPLETED',1,1)
                """,run,roster.day,start,start);
        db.update("""
                INSERT INTO provider_instrument_master_snapshots
                (run_id,provider,snapshot_date,provider_instrument_id,instrument_class,underlying,expiry_date,
                 exchange,segment,lot_size,tick_size,trading_symbol)
                VALUES (?,'DHAN',?,?,'FUTURE','ROOT',?,'NSE','NSE_FNO',65,0.05,'ROOT-FUT')
                """,run,roster.day,key,EXPIRY);
        var link=new HybridSources.Link(roster,binding,new DhanGateway.Subscription(roster.master,run,source,
                com.marketdata.rustsidecar.nativefeed.NativeWire.digest(connection.getBytes(StandardCharsets.UTF_8)),opened));
        var rule=HybridSelectionTest.RECEIPT;
        var policy=HybridSelectionTest.policy("retained",rule);
        var state=HybridSelection.State.EMPTY;
        var missed=new LinkedHashMap<Integer,String>();
        for (int n=1;n<=65;n++) {
            // This isolated context has no scheduler. Reconfirm the same execution in PostgreSQL
            // as the service would while the retained reader is being reconstructed.
            if ((n-1)%5==0) {
                registration.checkRegistration();
                assertTrue(registration.acceptsLiveWork());
                assertEquals(owner,registration.generation());
            }
            // A at 1..3. B at 4..64. A final delayed FULL must leave the strongest valid price intact.
            int trade=n==1 ? 3 : n==4 ? 64 : n==65 ? 62 : n;
            int px=n==1 || n==4 ? 100 : 100+n;
            var receipt=Instant.ofEpochSecond(TRADE+n);
            byte[] wire=prices(8,21).putInt(14,TRADE+trade).putFloat(8,px).putInt(34,5000+n).array();
            gateway.receive(connection,source,n,receipt,n,wire);
            // A fresh reader has only SQL, its scope and the last decision.
            var reader=new HybridSources(gateway,store,null,null,null,null);
            var input=reader.dhan(db,owner,link,opened);
            var choice=HybridSelection.decide(policy,rule,receipt,owner,state,HybridSelection.Inputs.EMPTY,input);
            state=choice.next();
            var price=choice.selected().get(HybridSelection.Product.PRICE);
            var oi=choice.selected().get(HybridSelection.Product.OI);
            assertEquals(5000+n,oi.number(com.marketdata.observation.MarketObservation.Field.OI).intValueExact());
            if (n==1 || n==4) {
                assertTrue(price==null || price.delivery().frame()!=n);
            } else if (price==null) {
                missed.put(n,choice.withheld().get(HybridSelection.Product.PRICE));
            } else {
                assertEquals(Math.min(n,64),price.delivery().frame());
                assertEquals(100+Math.min(n,64),price.number(com.marketdata.observation.MarketObservation.Field.PRICE).intValueExact());
            }
        }
        System.out.printf("E08R1 PostgreSQL A=%s B=%d delayed=%s%n",
                missed.get(2),missed.keySet().stream().filter(i -> i>=5 && i<=64).count(),missed.get(65));
        assertTrue(missed.isEmpty(),missed::toString);
        // SQL rounds this capture up to the next second. Its wire clock remains one nanosecond early.
        var justBefore=Instant.ofEpochSecond(TRADE+67).minusNanos(1);
        gateway.receive(connection,source,66,justBefore,66,prices(8,21).putInt(14,TRADE+67).putFloat(8,199).array());
        gateway.receive(connection,source,67,Instant.ofEpochSecond(TRADE+68),67,
                prices(8,21).putInt(14,TRADE+63).putFloat(8,97).array());
        var reloaded=new HybridSources(gateway,store,null,null,null,null).dhan(db,owner,link,opened);
        var cold=HybridSelection.decide(policy,rule,Instant.ofEpochSecond(TRADE+68),owner,
                HybridSelection.State.EMPTY,HybridSelection.Inputs.EMPTY,reloaded);
        assertEquals(64,cold.selected().get(HybridSelection.Product.PRICE).delivery().frame());
        HybridSelectionTest.price(cold,HybridPolicy.Source.DHAN,164);
        assertEquals(67,count(db,"dhan_acquisition where product='FULL'"));
        assertEquals(67,count(db,"typed_market_observations"));
    }

    static void exact(JsonNode object,String path,String expected) {
        var value=object.at(path);
        assertTrue(value.isNumber(),path);
        assertEquals(0,new java.math.BigDecimal(expected).compareTo(value.decimalValue()),path+" = "+value);
    }

    private static void checkLeg(JsonNode doc,DhanRoster roster,JdbcTemplate db) throws Exception {
        var result=doc.at("/data/result");
        String side=result.path("side").asText();
        assertTrue(Set.of("CE","PE").contains(side));
        boolean call=side.equals("CE");
        boolean sparse=result.path("strike").intValue()==25050;
        var binding=roster.symbols.get(sparse ? "ROOT-CALL2" : call ? "ROOT-CALL" : "ROOT-PUT");
        assertEquals("DHAN",doc.path("provider").asText());
        assertEquals(binding.canonical().toString(),doc.at("/binding/canonical").asText());
        assertEquals(roster.master.toString(),doc.path("master").asText());
        assertEquals("NSE_FNO",doc.at("/binding/key/segment").asText());
        assertEquals(EXPIRY.toString(),doc.at("/binding/instrument/expiryDate").asText());
        assertEquals(side,doc.at("/binding/instrument/optionType").asText());
        assertEquals(roster.spot().canonical().toString(),result.at("/underlying/canonical").asText());
        assertEquals(0,doc.path("observations").size());
        assertFalse(doc.path("analyticsEligible").asBoolean(true));
        exact(result,"/strike",sparse ? "25050" : "25000");
        exact(result,"/underlyingPrice","25000");
        var leg=result.path("providerLeg");
        byte[] response=db.queryForObject("""
                SELECT original FROM dhan_acquisition WHERE product='RESPONSE' AND source_id=?
                AND evidence->>'receipt'=? AND master=?
                """,byte[].class,UUID.fromString(doc.path("sourceId").asText()),
                doc.path("receipt").asText(),roster.master);
        var raw=JSON.readTree(response).path("data").path("oc").path(sparse ? "25050" : "25000.000000");
        assertEquals(raw.path(side.toLowerCase(Locale.ROOT)),leg);
        if (sparse) {
            assertEquals("CE",side);
            exact(leg,"/security_id","33");
            exact(leg,"/last_price","5.15");
            exact(leg,"/oi","0");
            assertTrue(leg.path("previous_volume").isNull());
            assertTrue(leg.at("/greeks/theta").isNull());
            assertFalse(leg.has("previous_oi"));
            assertFalse(leg.has("implied_volatility"));
            assertFalse(leg.has("top_bid_quantity"));
            assertTrue(leg.at("/greeks/delta").isMissingNode());
            return;
        }
        exact(leg,"/security_id",call ? "31" : "32");
        exact(leg,"/last_price",call ? "12.1" : "12.5");
        exact(leg,"/previous_close_price",call ? "11.25" : "13.05");
        exact(leg,"/oi",call ? "0" : "101");
        exact(leg,"/previous_oi",call ? "90" : "0");
        exact(leg,"/volume",call ? "22" : "73");
        exact(leg,"/previous_volume",call ? "17" : "82");
        exact(leg,"/top_bid_price",call ? "12.05" : "12.45");
        exact(leg,"/top_ask_price",call ? "12.15" : "12.55");
        exact(leg,"/top_bid_quantity",call ? "9" : "6");
        exact(leg,"/top_ask_quantity",call ? "4" : "11");
        exact(leg,"/implied_volatility",call ? "13.125" : "15.375");
        exact(leg,"/greeks/delta",call ? "0.53" : "-0.43");
        exact(leg,"/greeks/theta",call ? "-3.15" : "-4.25");
        exact(leg,"/greeks/vega",call ? "9.81" : "8.77");
        exact(leg,"/greeks/gamma",call ? "0.011234567890123456789" : "0.0185");
    }

    static void checkDerivative(JsonNode doc,DhanRoster roster,JdbcTemplate db) {
        var future=roster.symbols.get("ROOT-FUT");
        String product=doc.path("product").asText();
        var observations=doc.path("observations");
        assertEquals("REFERENCE".equals(product) ? 2 : 1,observations.size());
        var wire=Base64.getDecoder().decode(doc.at("/data/raw").asText());
        assertArrayEquals(db.queryForObject("SELECT original FROM dhan_acquisition WHERE delivery=?",
                byte[].class,doc.path("delivery").asText()),wire);
        for (int i=0;i<observations.size();i++) {
            var obs=observations.get(i);
            assertEquals("DHAN",obs.at("/scope/provider").asText());
            assertEquals("NSE_FNO",obs.at("/scope/segment").asText());
            assertEquals(21,obs.at("/scope/securityId").asInt());
            assertEquals(future.canonical().toString(),obs.at("/scope/canonical").asText());
            assertEquals(roster.master.toString(),obs.at("/scope/master").asText());
            assertEquals(future.version(),doc.at("/binding/version").longValue());
            assertEquals(doc.path("receipt"),obs.at("/clocks/receipt"));
            assertEquals(doc.path("receipt"),obs.at("/clocks/knownAt"));
            assertFalse(obs.path("clocks").hasNonNull("exchange"));
            assertEquals(i,obs.at("/delivery/component").asInt(-1));
            String key=doc.path("delivery").asText();
            String component=key.substring(0,key.lastIndexOf(':')+1)+i;
            assertTrue(db.queryForObject("""
                    SELECT evidence=?::jsonb FROM typed_market_observations WHERE delivery_id=?
                    """,Boolean.class,obs.toString(),component));
        }
        var fields=observations.get(0).path("fields");
        if ("REFERENCE".equals(product)) {
            assertEquals(1,fields.size());
            assertEquals(1,observations.get(1).path("fields").size());
            exact(fields,"/PRIOR_CLOSE/number","94");
            exact(observations.get(1),"/fields/PRIOR_OI/number","88");
            assertFalse(observations.get(0).path("clocks").hasNonNull("lastTrade"));
            return;
        }
        assertEquals(Instant.ofEpochSecond(TRADE),Instant.parse(observations.get(0).at("/clocks/lastTrade").asText()));
        exact(fields,"/PRICE/number","100.25");
        exact(fields,"/LAST_QUANTITY/number","2");
        exact(fields,"/AVERAGE/number","99.5");
        exact(fields,"/VOLUME/number","21000");
        exact(fields,"/SELL_TOTAL/number","501");
        exact(fields,"/BUY_TOTAL/number","600");
        exact(fields,"/OPEN/number","98");
        exact(fields,"/HIGH/number","104");
        exact(fields,"/LOW/number","97");
        assertFalse(fields.has("PRIOR_CLOSE"));
        if ("QUOTE".equals(product)) {
            assertFalse(fields.has("OI"));
            exact(fields,"/DAY_CLOSE/number","96.75");
        } else {
            exact(fields,"/OI/number","0");
            exact(fields,"/OI_HIGH/number","55");
            exact(fields,"/OI_LOW/number","0");
            assertEquals("UNKNOWN",fields.at("/DAY_CLOSE/presence").asText());
            assertEquals(0,ByteBuffer.wrap(wire).order(ByteOrder.LITTLE_ENDIAN).getInt(50));
        }
    }
    private static void pressure(JdbcTemplate db, DhanStore store, DhanGateway gateway, LiveGatewayOwnership owner,
                                 DhanAuthServiceImpl auth, com.marketdata.fixture.LoopbackWs first,
                                 com.marketdata.fixture.LoopbackWs second, CompletableFuture<Void> allowClose,
                                 String bootstrap) throws Exception {
        var wait=org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(15));
        wait.until(() -> first.messages().size()==2);
        var before=gateway.installed();
        assertNotNull(before);
        var data=ByteBuffer.allocate(12*12);
        for (int i=0;i<12;i++) data.put(packet(5,12,2,21).putInt(i).flip());
        owner.checkRegistration();
        try (var hold=db.getDataSource().getConnection(); var statement=hold.createStatement()) {
            hold.setAutoCommit(false);
            statement.execute("LOCK TABLE dhan_acquisition IN SHARE MODE");
            long start=System.nanoTime();
            first.binary(data.array());
            wait.until(() -> store.pendingReceipts()==1);
            assertFalse(gateway.canConnect());
            assertEquals(0,count(db,"dhan_acquisition where product='OI_ONLY'"));
            TimeUnit.NANOSECONDS.sleep(Math.max(0,start+5_000_000_000L-System.nanoTime()));
            hold.rollback();
        }
        gateway.retryPolicy(Duration.ofSeconds(1),Duration.ofSeconds(2),3,Duration.ofSeconds(10));
        tick(gateway);
        wait.until(() -> { tick(gateway); return store.pendingReceipts()==0; });
        assertEquals(1,store.recoveredReceipts());
        assertFalse(auth.drained());
        assertEquals("TRANSPORT_CLOSURE_PENDING",gateway.health().getDetails().get("master"));
        assertTrue(second.messages().isEmpty());
        assertEquals(12,count(db,"dhan_acquisition where product='OI_ONLY' and master='"+before.master+"'"));
        assertEquals("UNRESOLVED",owner.health().getDetails().get("marketCoverage"));
        store.publish();
        assertEquals(12,count(db,"dhan_acquisition where product='OI_ONLY' and acknowledged_at is not null"));
        allowClose.complete(null);
        first.awaitClosed();
        wait.until(auth::drained);
        tick(gateway);
        wait.until(() -> second.messages().size()==2);
        assertNotEquals(before.master,gateway.installed().master);
        assertTrue(second.messages().stream().anyMatch(v -> v.contains("\"SecurityId\":\"21\"")));
        second.binary(prices(8,21).array());
        wait.until(() -> count(db,"dhan_acquisition where product='FULL'")==1);
        store.publish();
        try (var consumer=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",bootstrap,
                "isolation.level","read_committed","enable.auto.commit",false),new StringDeserializer(),new StringDeserializer())) {
            var part=new TopicPartition(TOPIC,0);
            consumer.assign(List.of(part));
            consumer.seekToBeginning(List.of(part));
            assertEquals(13,consumer.endOffsets(List.of(part)).get(part).longValue());
            var expected=new HashSet<>(db.queryForList("select delivery from dhan_acquisition where topic is not null",String.class));
            assertEquals(13,expected.size());
            for (int n=0;n<6 && !expected.isEmpty();n++) for (var message:consumer.poll(Duration.ofSeconds(2))) {
                var doc=JSON.readTree(message.value());
                assertTrue(expected.remove(doc.path("delivery").asText()));
                assertFalse(doc.path("analyticsEligible").asBoolean(true));
                assertTrue(db.queryForObject("select evidence=?::jsonb from dhan_acquisition where delivery=?",
                        Boolean.class,message.value(),doc.path("delivery").asText()));
            }
            assertTrue(expected.isEmpty());
        }
        System.out.println("FF01 pressure: five-second SHARE hold, recovered=12 before peer release, "
                +"replacement=1, SQL+read_committed=13 unique, market coverage unresolved");
    }

    private static void awaitGrant(DhanAuthServiceImpl auth,int generation) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(12)).until(() -> {
            if (auth.current().filter(s -> s.generation()==generation).isPresent()) return true;
            auth.poll();
            return false;
        });
    }

    private static long demand(WebSocket socket) {
        return mockingDetails(socket).getInvocations().stream()
                .filter(call -> call.getMethod().getName().equals("request") && call.getArgument(0).equals(1L)).count();
    }

    private static ByteBuffer depthDenial() {
        return ByteBuffer.allocate(10).order(ByteOrder.LITTLE_ENDIAN)
                .putShort((short)10).put((byte)50).put((byte)0).putInt(0).putShort((short)806).flip();
    }

    private static void checkDenial(AnnotationConfigApplicationContext ctx,JdbcTemplate db,PackagedSessions sessions,
                                    DhanAuthServiceImpl auth,DhanGateway gateway,List<WebSocket.Listener> listeners,
                                    List<WebSocket> clients,int denied) throws Exception {
        var grant=auth.current().orElseThrow();
        var transport=mock(HttpClient.class);
        var rest=new DhanRest(transport,auth,ctx.getBean(DhanStore.class),"http://127.0.0.1:1/v2");
        var roster=gateway.installed();
        rest.plan(roster,Set.of(roster.spot().key()));
        var quote=rest.requests(roster,Instant.now()).stream().filter(job -> job.product()==LTP).findFirst().orElseThrow();
        boolean depth=denied==6;
        var reason=depth ? depthDenial() : packet(50,10,0,0).putShort((short)806).flip();
        listeners.get(denied).onBinary(clients.get(denied),reason,true);
        System.out.printf("E09R1 806 managed=%b depth=%b rejected=%d usable=%b%n",
                grant.managed(),depth,auth.rejectionReasonCode(),auth.hasUsableCredentials());
        assertEquals(0,auth.rejectionReasonCode());
        assertTrue(auth.active(grant));
        assertEquals(1,count(db,"dhan_acquisition where product='"+(depth?"SPECIAL_DISCONNECT":"DISCONNECT")+"'"));
        int n=listeners.size();
        int rows=count(db,"dhan_acquisition");
        listeners.get(denied).onBinary(clients.get(denied),depth ? side(20,41,11,20) : prices(8,21),true);
        assertFalse(gateway.canConnect());
        assertTrue(auth.dataDenied());
        assertFalse(auth.permitsData(grant));
        assertThrows(IllegalStateException.class,() -> rest.execute(roster,quote));
        verifyNoInteractions(transport);
        assertThrows(IllegalStateException.class,() -> auth.reserve(grant));
        gateway.requestMaster();
        tick(gateway);
        tick(gateway);
        assertEquals(n,listeners.size());
        assertEquals(rows,count(db,"dhan_acquisition"));
        assertEquals("ENTITLEMENT_DENIED",gateway.health().getDetails().get("master"));
        assertEquals("DENIED",ctx.getBean(DhanReadiness.class).health().getDetails().get("entitlement"));
        if (sessions!=null) {
            var status=sessions.owner("status",null);
            assertEquals(grant.generation(),status.path("generation").longValue());
            assertEquals("ACTIVE",status.path("state").asText());
            assertTrue(auth.active(grant));
            sessions.issue(3);
            awaitGrant(auth,3);
            tick(gateway);
            assertTrue(auth.dataDenied(),"token rotation cannot repair missing entitlement");
            assertEquals(n,listeners.size());
        }
    }

    private static void rotate(PackagedSessions sessions,DhanAuthServiceImpl auth,JdbcTemplate db,
                               DhanGateway gateway,DhanStore store,List<WebSocket.Listener> listeners,
                               List<WebSocket> clients,String bootstrap,HttpClient http,
                               DhanWebSocketConnectionManager manager) throws Exception {
        var old=auth.current().orElseThrow();
        var roster=(DhanRoster)ReflectionTestUtils.getField(gateway,"current");
        var future=roster.symbols.get("ROOT-FUT").key();
        var inputs=new DhanRotationInputs(store);
        inputs.socket(listeners.getFirst(),clients.getFirst(),roster,prices(8,21),"FULL","ROOT-FUT");
        assertEquals(1,count(db,"dhan_acquisition where product='FULL' and acknowledged_at is null"));
        inputs.socket(listeners.get(1),clients.get(1),roster,side(200,41,21,200),"DEPTH_200_BID","ROOT-FUT");
        rest(db,store,roster,auth,PackagedSessions.PREFIX+"1",false,inputs);
        assertEquals(25,count(db,"dhan_acquisition where topic is not null and acknowledged_at is null"));

        // Force two in-flight responses to finish after the new generation becomes visible.
        var api=new DhanRest(http,auth,store,"http://127.0.0.1:1/v2");
        api.plan(roster,Set.of(roster.spot().key()));
        var job=api.requests(roster,Instant.now()).stream().filter(j -> j.product()==LTP).findFirst().orElseThrow();
        var started=new java.util.concurrent.CountDownLatch(2);
        var finish=new java.util.concurrent.CountDownLatch(1);
        var called=new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(inv -> {
            HttpRequest req=inv.getArgument(0);
            assertTrue(req.headers().firstValue("access-token").orElseThrow().equals(old.token()));
            started.countDown();
            assertTrue(finish.await(20,java.util.concurrent.TimeUnit.SECONDS));
            @SuppressWarnings("unchecked") HttpResponse<byte[]> response=mock(HttpResponse.class);
            when(response.statusCode()).thenReturn(called.incrementAndGet()==1 ? 401 : 200);
            when(response.body()).thenReturn("""
                    {"data":{"IDX_I":{"11":{"last_price":999}}}}
                    """.getBytes(StandardCharsets.UTF_8));
            return response;
        }).when(http).send(any(),any());
        try (var executor=java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var jobs=List.of(executor.submit(() -> assertThrows(IllegalStateException.class,() -> api.execute(roster,job))),
                    executor.submit(() -> assertThrows(IllegalStateException.class,() -> api.execute(roster,job))));
            try {
                if (!started.await(5,java.util.concurrent.TimeUnit.SECONDS)) {
                    for (var j : jobs) if (j.isDone()) fail("early request exit: "+j.get().getMessage());
                    fail("delayed requests did not enter the transport");
                }
                sessions.issue(2);
                awaitGrant(auth,2);
            } finally { finish.countDown(); }
            for (var j : jobs) j.get();
        }
        assertEquals(2,called.get());
        var restored=new CompletableFuture<Boolean>();
        doAnswer(inv -> {
            HttpRequest req=inv.getArgument(0);
            restored.complete(req.headers().firstValue("access-token").orElseThrow().equals(PackagedSessions.PREFIX+"2"));
            @SuppressWarnings("unchecked") HttpResponse<byte[]> response=mock(HttpResponse.class);
            when(response.statusCode()).thenReturn(503);
            return response;
        }).when(http).send(any(),any());
        assertEquals(1,count(db,"dhan_acquisition where product='REST_LTP'"));
        assertTrue(auth.hasUsableCredentials());
        assertTrue(gateway.quote(future).isEmpty());
        listeners.getFirst().onBinary(clients.getFirst(),prices(8,21),true);
        listeners.get(1).onBinary(clients.get(1),side(200,41,21,2),true);
        tick(gateway);
        assertFalse(auth.drained());
        assertEquals(4,listeners.size());
        assertEquals("TRANSPORT_CLOSURE_PENDING",gateway.health().getDetails().get("master"));
        for (int i=0;i<4;i++) {
            var transport=clients.get(i);
            var retired=listeners.get(i);
            long before=demand(transport);
            retired.onPing(transport,ByteBuffer.allocate(0));
            retired.onPong(transport,ByteBuffer.allocate(0));
            retired.onText(transport,"discard",true);
            assertEquals(before+3,demand(transport));
            assertFalse(auth.drained());
            retired.onClose(transport,1000,"closed");
            retired.onClose(transport,1000,"duplicate");
        }
        assertTrue(auth.drained());
        tick(gateway);
        assertEquals(8,listeners.size());
        assertTrue(restored.get(5,java.util.concurrent.TimeUnit.SECONDS));
        verify(clients.get(4)).sendText(contains("\"RequestCode\":21"),eq(true));
        verify(clients.get(5)).sendText(contains("\"SecurityId\":\"21\""),eq(true));
        verify(clients.get(6)).sendText(contains("\"InstrumentCount\":1"),eq(true));
        verify(clients.get(7)).sendText(contains("\"InstrumentCount\":2"),eq(true));
        assertTrue(gateway.quote(future).isEmpty());
        var replacement=gateway.installed();
        assertEquals("INSTALLED",gateway.health().getDetails().get("master"));
        assertNotEquals(roster.master,replacement.master);
        assertEquals(1,roster.session().generation());
        assertEquals(old.identity(),roster.session());
        assertEquals(2,replacement.session().generation());
        assertEquals(auth.current().orElseThrow().identity(),replacement.session());
        inputs.socket(listeners.get(4),clients.get(4),replacement,prices(8,21).putFloat(8,112.5f),"FULL","ROOT-FUT");
        inputs.socket(listeners.get(6),clients.get(6),replacement,side(20,51,11,20),"DEPTH_20_ASK","STOCK");
        listeners.getFirst().onBinary(clients.getFirst(),prices(8,21).putFloat(8,999),true);
        listeners.getFirst().onBinary(clients.getFirst(),packet(50,10,0,0).putShort((short)807).flip(),true);
        listeners.getFirst().onBinary(clients.getFirst(),packet(50,10,0,0).putShort((short)806).flip(),true);
        assertFalse(auth.dataDenied());
        assertTrue(auth.hasUsableCredentials());
        assertEquals(112.5,gateway.quote(future).orElseThrow().at("/observations/0/fields/PRICE/number").asDouble());
        assertEquals(2,count(db,"dhan_acquisition where product='FULL'"));
        assertEquals(1,count(db,"dhan_acquisition where product='DEPTH_200_BID'"));
        var versions=db.queryForMap("""
                select count(*) n,count(distinct master) masters from dhan_acquisition where product='ROSTER'
                and evidence#>>'{brokerSession,id}' in (?,?)
                """,old.id().toString(),auth.current().orElseThrow().id().toString());
        assertEquals(2L,versions.get("n"));
        assertEquals(2L,versions.get("masters"));
        for (var master:List.of(roster,replacement)) {
            assertEquals(1,count(db,"dhan_acquisition where product='ROSTER' and master='"+master.master+
                    "' and evidence#>>'{brokerSession,id}'='"+master.session().id()+
                    "' and evidence#>>'{brokerSession,generation}'='"+master.session().generation()+"'"));
        }
        var expected=new HashSet<>(inputs.pendingIds());
        int total=expected.size();
        inputs.checkSql(db,false);
        var current=gateway.quote(future).orElseThrow();
        inputs.checkDelivery(current.path("delivery").asText(),current);
        assertEquals(replacement.master.toString(),current.path("master").asText());
        assertEquals(expected,new HashSet<>(db.queryForList(
                "select delivery from dhan_acquisition where topic is not null",String.class)));
        store.publish();
        store.publish();
        inputs.checkSql(db,true);
        assertEquals(0,count(db,"dhan_acquisition where topic is not null and acknowledged_at is null"));
        try (var consumer=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",bootstrap,
                "isolation.level","read_committed","enable.auto.commit",false),new StringDeserializer(),new StringDeserializer())) {
            var part=new TopicPartition(TOPIC,0);
            consumer.assign(List.of(part));
            consumer.seekToBeginning(List.of(part));
            assertEquals(total,consumer.endOffsets(List.of(part)).get(part).longValue());
            var prices=new HashSet<Double>();
            for (int i=0;i<8 && !expected.isEmpty();i++) for (var msg : consumer.poll(Duration.ofSeconds(2))) {
                assertFalse(msg.value().contains(PackagedSessions.PREFIX));
                var doc=JSON.readTree(msg.value());
                var id=doc.path("delivery").asText();
                assertTrue(expected.remove(id));
                inputs.checkDelivery(id,doc);
                assertFalse(doc.path("analyticsEligible").asBoolean(true));
                assertTrue(db.queryForObject("select evidence=?::jsonb from dhan_acquisition where delivery=?",
                        Boolean.class,msg.value(),id));
                if (doc.path("product").asText().equals("CHAIN")) checkLeg(doc,roster,db);
                if (doc.path("product").asText().equals("FULL")) {
                    var fields=doc.at("/observations/0/fields");
                    double price=fields.at("/PRICE/number").asDouble();
                    prices.add(price);
                    if (price==100.25) checkDerivative(doc,roster,db);
                    exact(fields,"/LAST_QUANTITY/number","2");
                    exact(fields,"/AVERAGE/number","99.5");
                    exact(fields,"/VOLUME/number","21000");
                    exact(fields,"/OI/number","0");
                }
            }
            assertEquals(Set.of(100.25,112.5),prices);
            assertTrue(expected.isEmpty());
        }
        var reconnect=manager.forceReconnect(manager.getPrimaryConnection().orElseThrow().getConnectionId());
        assertFalse(reconnect.isDone());
        assertEquals(8,listeners.size());
        listeners.get(4).onClose(clients.get(4),1000,"closed");
        reconnect.get(5,java.util.concurrent.TimeUnit.SECONDS);
        assertEquals(9,listeners.size());
        verify(clients.getLast()).sendText(contains("\"RequestCode\":21"),eq(true));
        System.out.println("E09R1 input=24 rawRest=20 quarantined=4 oldPending=25 new=2 retiredBinary=5 staleHttp=2");
        System.out.printf("E09 rotations=1 restored=4 delayedHttp=2 committed=%d pending=0 unique=%d%n",total,total);
    }
}
