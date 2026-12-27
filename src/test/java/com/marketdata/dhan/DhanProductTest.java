package com.marketdata.dhan;

import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.sun.net.httpserver.HttpServer;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static com.marketdata.dhan.DhanSettings.Product.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class DhanProductTest {
    @TempDir Path receipts;
    private record Reply(int status,String body) {}
    private final AtomicReference<Reply> response=new AtomicReference<>();
    private final AtomicInteger hits=new AtomicInteger();
    private HttpServer server;
    private EmbeddedPostgres pg;
    private DhanRig rig;
    private DhanRest api;
    private List<DhanRest.Request> requests;

    @BeforeEach void open() throws Exception {
        server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        server.createContext("/",exchange -> {
            try (exchange) {
                hits.incrementAndGet();
                exchange.getRequestBody().readAllBytes();
                var reply=response.get();
                if (reply.status==408) {
                    try { Thread.sleep(15_500); }
                    catch (InterruptedException stopped) { Thread.currentThread().interrupt(); }
                    return;
                }
                byte[] bytes=reply.body.getBytes(UTF_8);
                if (reply.status==429) exchange.getResponseHeaders().add("Retry-After","45");
                exchange.sendResponseHeaders(reply.status,bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.setExecutor(command->Thread.startVirtualThread(command));
        server.start();
        pg=EmbeddedPostgres.builder().start();
        rig=new DhanRig(pg,receipts,null);
        api=client(rig.auth);
        requests=api.requests(rig.roster,Instant.now());
    }

    private DhanRest client(DhanAuthServiceImpl auth) {
        var r=new DhanRest(rig.client,auth,rig.store,"http://127.0.0.1:"+server.getAddress().getPort());
        r.plan(rig.roster,Set.of(rig.roster.spot().key(),rig.roster.symbols.get("STOCK").key()));
        return r;
    }

    @AfterEach void close() throws Exception {
        if (server!=null) server.stop(0);
        if (rig!=null) rig.close();
        if (pg!=null) pg.close();
    }

    private DhanRest.Request job(DhanSettings.Product p) {
        return requests.stream().filter(j -> j.product()==p).findFirst().orElseThrow();
    }
    private int count(String product) {
        return rig.db.queryForObject("select count(*) from dhan_acquisition where product=?",Integer.class,product);
    }

    @Test void deniedMarketDataDoesNotRejectLoginOrRetryWithSamePermission() {
        var all=new ArrayList<org.junit.jupiter.api.function.Executable>();
        for (int status:List.of(200,401,403)) all.add(()->{
            var auth=new DhanAuthServiceImpl(DhanTestProperties.with(DhanTestProperties.liveDhan("local-fixture","123",2,16,"FULL")));
            var market=client(auth);
            response.set(new Reply(status,"{\"status\":\"failure\",\"errorCode\":\"DH-902\"}"));
            var before=hits.get();
            assertThrows(RuntimeException.class,()->market.execute(rig.roster,job(LTP)));
            assertEquals(before+1,hits.get());
            System.out.printf("E10DENIAL status=%d rejected=%d denied=%b%n",status,auth.rejectionReasonCode(),auth.dataDenied());
            assertEquals(0,auth.rejectionReasonCode());
            assertTrue(auth.dataDenied());
            assertTrue(auth.hasUsableCredentials());
            assertThrows(RuntimeException.class,()->market.execute(rig.roster,job(LTP)));
            assertEquals(before+1,hits.get());
        });
        assertAll(all);
        assertEquals(0,count("REST_LTP"));
        response.set(new Reply(401,"{}"));
        assertThrows(IllegalStateException.class,()->api.execute(rig.roster,job(LTP)));
        assertEquals(401,rig.auth.rejectionReasonCode());
        assertFalse(rig.auth.dataDenied());
    }

    @Test void concurrentLiveChainAndFixedHistoryKeepSeparateResults() throws Exception {
        // Build the complete expected live key set and fixture values before any market input.
        try (var live=rig.new Feed(1,"STOCK"); var tasks=java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            final int frames=50, perFrame=24;
            var packets=new ArrayList<byte[]>();
            var expected=new HashMap<String,Integer>();
            for (int frame=1;frame<=frames;frame++) {
                var group=new java.io.ByteArrayOutputStream();
                for (int i=0;i<perFrame;i++) {
                    int quarters=400+(frame+i)%12;
                    group.writeBytes(packet(2,16,1,11).putFloat(quarters/4f).putInt(TRADE).array());
                    expected.put("v1:DHAN:"+live.source+":"+frame+":"+i+":0",quarters);
                }
                packets.add(group.toByteArray());
            }
            var spacing=Duration.ofSeconds(3);
            assertTrue(rig.store.reserve("CHAIN",spacing));
            response.set(new Reply(200,"{\"data\":[\""+EXPIRY+"\"]}"));
            api.execute(rig.roster,job(EXPIRIES));
            var entered=new java.util.concurrent.CountDownLatch(2);
            var start=new java.util.concurrent.CountDownLatch(1);
            String historical="""
                    {"timestamp":[1704167100],"open":[95],"high":[102],"low":[94],"close":[100.25],"volume":[75]}
                    """;
            String chain="""
                    {"data":{"last_price":25000,"oc":{"25000":{"ce":{"security_id":31,"last_price":12.5,"oi":0}}}}}
                    """;
            var bodies=new java.util.concurrent.ConcurrentHashMap<String,String>();
            for (var path:List.of("/v2/charts/intraday","/optionchain")) server.createContext(path, exchange->{
                try(exchange) {
                    bodies.put(path,new String(exchange.getRequestBody().readAllBytes(),UTF_8));
                    entered.countDown();
                    if (!start.await(10,java.util.concurrent.TimeUnit.SECONDS)) return;
                    var body=(path.equals("/optionchain")?chain:historical).getBytes(UTF_8);
                    exchange.getResponseHeaders().add("Content-Type","application/json");
                    exchange.sendResponseHeaders(200,body.length);
                    exchange.getResponseBody().write(body);
                } catch(InterruptedException stop) { Thread.currentThread().interrupt(); }
            });
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10)).until(()->rig.store.reserve("CHAIN",spacing));
            // The HTTP rendezvous below can outlast the three-second slot. Check rejection
            // within the window and independently verify that the workers leave its deadline intact.
            assertFalse(rig.store.reserve("CHAIN",spacing));
            String deadlineSql="SELECT next_request FROM dhan_request_slot WHERE family='CHAIN'";
            var slot=rig.db.queryForObject(deadlineSql,java.sql.Timestamp.class);
            assertNotNull(slot);
            var history=tasks.submit(()->com.marketdata.historical.dhan.LoopbackHistory.read(server.getAddress().getPort()));
            var snapshot=tasks.submit(()->{ api.execute(rig.roster,job(CHAIN)); return true; });
            assertTrue(entered.await(12,java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(slot,rig.db.queryForObject(deadlineSql,java.sql.Timestamp.class));
            long origin=System.nanoTime();
            long deadline=origin+5_000_000_000L;
            int sentBefore=0;
            try {
                for(int i=0;i<frames;i++) {
                    long due=origin+i*100_000_000L;
                    while (System.nanoTime()<due)
                        java.util.concurrent.locks.LockSupport.parkNanos(Math.max(0,due-System.nanoTime()));
                    live.peer.binary(packets.get(i));
                    if (i==0) start.countDown();
                    if(System.nanoTime()<=deadline) sentBefore+=perFrame;
                }
                while(System.nanoTime()<deadline)
                    java.util.concurrent.locks.LockSupport.parkNanos(Math.max(0,deadline-System.nanoTime()));
            } finally { start.countDown(); }
            int atCut=count("LAST_PRICE");
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(45)).until(()->count("LAST_PRICE")==expected.size());
            System.out.printf("E10CONCURRENT planned=%d sentByCut=%d sqlAtFirstPostCutRead=%d final=%d elapsedMs=%d%n",
                    expected.size(),sentBefore,atCut,count("LAST_PRICE"),(System.nanoTime()-origin)/1_000_000);
            assertTrue(snapshot.get());
            assertEquals(1,count("CHAIN"));
            assertEquals("11",JSON.readTree(bodies.get("/v2/charts/intraday")).path("securityId").asText());
            assertEquals(EXPIRY.toString(),JSON.readTree(bodies.get("/optionchain")).path("Expiry").asText());
            var candles=history.get();
            assertEquals(1,candles.size());
            var candle=candles.getFirst();
            assertEquals(11,candle.instrumentToken());
            assertEquals(Instant.parse("2024-01-02T03:45:00Z"),candle.bucketStartTime());
            assertEquals(100.25,candle.close().doubleValue());
            assertEquals(75,candle.volume());
            var leg=JSON.readTree(rig.db.queryForObject("select evidence::text from dhan_acquisition where product='CHAIN'",String.class));
            exact(leg,"/data/result/providerLeg/oi","0");
            exact(leg,"/data/result/providerLeg/last_price","12.5");
            assertTrue(leg.path("observations").isEmpty());
            assertEquals(expected.size(),rig.db.queryForObject("select count(*) from typed_market_observations",Integer.class));
            rig.db.query("select delivery,canonical,price from dhan_acquisition where product='LAST_PRICE'",rs->{
                var planned=expected.remove(rs.getString(1));
                assertNotNull(planned);
                assertEquals(rig.roster.symbols.get("STOCK").canonical(),rs.getObject(2));
                assertEquals(planned/4d,rs.getDouble(3));
            });
            assertTrue(expected.isEmpty());
        }
    }

    @Test void snapshotsDoNotUpdateLatestLivePriceOrOpenSubscriptions() throws Exception {
        try (var live=rig.new Feed(1,"STOCK","SPOT")) {
            org.mockito.Mockito.when(rig.routes.getConnections()).thenReturn(List.of(live.connection));
            live.connection.setState(com.marketdata.connectivity.model.ConnectionState.CONNECTED);
            live.peer.binary(packet(2,16,1,11).putFloat(111.25f).putInt(TRADE).array());
            var stock=rig.roster.symbols.get("STOCK").key();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(15)).until(()->rig.gateway.quote(stock).isPresent());
            var before=rig.gateway.quote(stock).orElseThrow();
            exact(before,"/observations/0/fields/PRICE/number","111.25");
            var assigned=rig.routes.allocatedInstruments(live.connection.getConnectionId());
            assertEquals(Set.of(stock,rig.roster.spot().key()),assigned);
            response.set(new Reply(200,"""
                    {"data":{"NSE_EQ":{"11":{"last_price":99,"last_trade_time":"2020-01-01 09:15:00"}},
                        "IDX_I":{"11":{"last_price":25000}}}}
                    """));
            api.execute(rig.roster,job(LTP));
            response.set(new Reply(200,"{\"data\":[\""+EXPIRY+"\"]}"));
            api.execute(rig.roster,job(EXPIRIES));
            response.set(new Reply(200,"""
                    {"data":{"last_price":25000,"oc":{"25050":{"pe":{"security_id":34,"last_price":12.5}}}}}
                    """));
            api.execute(rig.roster,job(CHAIN));
            assertEquals(1,count("CHAIN"));
            assertEquals(2,count("REST_LTP"));
            assertEquals(before,rig.gateway.quote(stock).orElseThrow());
            assertTrue(rig.gateway.quote(rig.roster.symbols.get("ROOT-PUT2").key()).isEmpty());
            assertEquals(Set.of(stock,rig.roster.spot().key()),assigned);
            org.mockito.Mockito.verify(rig.routes,org.mockito.Mockito.never()).subscribe(org.mockito.Mockito.any());
            assertTrue(api.requests(rig.roster,Instant.now()).stream().noneMatch(job->job.product()==CHAIN));
            assertEquals(1,rig.db.queryForObject("select count(*) from typed_market_observations",Integer.class));
        }
    }

    @Test void timeoutThenServerUnavailableThenHealthyAtNextSlot() throws Exception {
        var request=job(EXPIRIES);
        var spacing=Duration.ofSeconds(3);
        assertTrue(rig.store.reserve("CHAIN",spacing));
        response.set(new Reply(408,""));
        assertThrows(java.net.http.HttpTimeoutException.class,()->api.execute(rig.roster,request));
        assertEquals(1,hits.get());
        assertEquals(0,count("EXPIRIES"));
        assertTrue(rig.store.reserve("CHAIN",spacing));
        response.set(new Reply(503,"{}"));
        assertThrows(IllegalStateException.class,()->api.execute(rig.roster,request));
        assertEquals(2,hits.get());
        assertEquals(0,count("EXPIRIES"));
        assertFalse(rig.store.reserve("CHAIN",spacing));
        response.set(new Reply(200,"{\"data\":[\""+EXPIRY+"\"]}"));
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10)).until(()->rig.store.reserve("CHAIN",spacing));
        api.execute(rig.roster,request);
        assertEquals(3,hits.get());
        assertEquals(1,count("EXPIRIES"));
        assertEquals(1,count("RESPONSE"));
        assertTrue(rig.auth.hasUsableCredentials());
    }

    @Test void retryAfterExtendsExistingFamilyReservation() {
        assertTrue(rig.store.reserve("CHAIN",Duration.ofSeconds(3)));
        response.set(new Reply(429,"{}"));
        assertThrows(IllegalStateException.class,()->api.execute(rig.roster,job(EXPIRIES)));
        assertTrue(rig.db.queryForObject("""
                select next_request > clock_timestamp()+interval '40 seconds' from dhan_request_slot where family='CHAIN'
                """,Boolean.class));
        assertFalse(rig.store.reserve("CHAIN",Duration.ofSeconds(3)));
        assertTrue(rig.store.reserve("DATA",Duration.ofSeconds(1)));
        assertTrue(rig.auth.hasUsableCredentials());
    }

    @Test void chainRequiresTheActualUnderlyingAndUniqueStrikeLeg() throws Exception {
        response.set(new Reply(200,"{\"data\":[\""+EXPIRY+"\"]}"));
        api.execute(rig.roster,job(EXPIRIES));
        var leg="{\"ce\":{\"security_id\":31,\"last_price\":10.5}}";
        String valid="{\"data\":{\"last_price\":25000.10,\"oc\":{\"25000\":"+leg+"}}}";
        var cases=List.of(valid.replace("25000.10","\"unknown\""),
                valid.replace("25000.10","-1"),valid.replace("31","41"),
                valid.replace("\"25000\":","\"25000\":"+leg+",\"25000\":"),
                valid.replace("\"25000\":","\"25000\":"+leg+",\"25000.000\":"));
        assertAll(cases.stream().map(body -> () -> {
            response.set(new Reply(200,body));
            assertThrows(Exception.class,()->api.execute(rig.roster,job(CHAIN)));
        }));
        assertEquals(0,count("CHAIN"));
        assertEquals(cases.size(),count("QUARANTINE"));
    }

    @Test void snapshotsBySegmentAndIndependentProviderProducts() throws Exception {
        String shape="""
                {"last_price":%s,"ohlc":{"open":1,"high":30000,"low":1,"close":2}}
                """;
        String valid="{\"data\":{\"NSE_EQ\":{\"11\":"+shape.formatted("160.75")+
                "},\"IDX_I\":{\"11\":"+shape.formatted("25000.05")+"}}}";
        for (var p:List.of(LTP,OHLC,QUOTE)) {
            var q=job(p);
            assertEquals(Map.of("IDX_I",List.of(11L),"NSE_EQ",List.of(11L)),q.parameters());
            response.set(new Reply(200,valid));
            api.execute(rig.roster,q);
            for (var symbol:List.of("STOCK","SPOT")) {
                var data=JSON.readTree(rig.db.queryForObject("""
                        select evidence::text from dhan_acquisition where canonical=? and product=?
                        """,String.class,rig.roster.symbols.get(symbol).canonical(),"REST_"+p.name()));
                exact(data,"/data/result/last_price",symbol.equals("STOCK")?"160.75":"25000.05");
                assertFalse(data.path("analyticsEligible").asBoolean(true));
                assertTrue(data.path("observations").isEmpty());
            }
        }
        var q=job(LTP);
        for (String bad:List.of(valid.replace("NSE_EQ","NSE_FNO"),valid.replace("11","33"),
                "{\"status\":\"failure\",\"data\":{}}","{\"data\":{}}","{\"data\"")) {
            response.set(new Reply(200,bad));
            assertThrows(Exception.class,()->api.execute(rig.roster,q));
        }
        assertEquals(2,count("REST_LTP"));
        assertEquals(4,count("QUARANTINE"));
        response.set(new Reply(200,"{\"data\":[\""+EXPIRY+"\"]}"));
        api.execute(rig.roster,job(EXPIRIES));
        for (String iv:List.of("18.1234","0.181234")) {
            String body="""
                    {"data":{"last_price":25000,"oc":{"25050":{"pe":{
                    "security_id":34,"last_price":10.25,"oi":0,"implied_volatility":%s,
                    "greeks":{"delta":-0.21,"theta":-3.4}}}}}}
                    """.formatted(iv);
            response.set(new Reply(200,body));
            api.execute(rig.roster,job(CHAIN));
            var leg=JSON.readTree(rig.db.queryForObject("""
                    select evidence::text from dhan_acquisition where canonical=? and product='CHAIN'
                    order by admission desc limit 1
                    """,String.class,rig.roster.symbols.get("ROOT-PUT2").canonical()));
            var data=leg.at("/data/result/providerLeg");
            exact(data,"/implied_volatility",iv);
            exact(data,"/greeks/delta","-0.21");
            exact(data,"/greeks/theta","-3.4");
            exact(data,"/oi","0");
            assertFalse(data.has("top_bid_price"));
            assertFalse(data.has("previous_oi"));
            assertFalse(data.path("greeks").has("gamma"));
            assertEquals("PE",leg.at("/data/result/side").asText());
        }
        assertEquals(2,count("CHAIN_COVERAGE"));
        assertEquals(2,rig.db.queryForObject("""
                select count(*) from dhan_acquisition where product='CHAIN_COVERAGE'
                and jsonb_array_length(evidence#>'{data,missing}')=3
                """,Integer.class));
        for (var p:List.of(NEWS,MOVERS,COMPANY,TECHNICAL)) {
            var request=job(p);
            var entries=switch(p) {
                case NEWS -> List.of("{\"latestNews\":[{\"headline\":\"first\",\"published\":\"2026-01-02\"}]}",
                        "{\"latestNews\":[{\"headline\":\"first\",\"published\":\"2026-01-02\"}]}",
                        "{\"latestNews\":[{\"headline\":\"corrected\",\"published\":\"2026-01-01\"}]}");
                case MOVERS -> List.of("[{\"securityId\":11},{\"securityId\":12}]","[{\"securityId\":12},{\"securityId\":11}]");
                case COMPANY -> List.of("{\"RATIOS\":{\"period\":\"2025-12-31\",\"value\":10.15}}");
                case TECHNICAL -> List.of("{\"RSI_14\":52.5}","{\"RSI_14\":52.6}");
                default -> throw new AssertionError(p);
            };
            for(String entry:entries) {
                response.set(new Reply(200,"{\"data\":"+entry+"}"));
                api.execute(rig.roster,request);
            }
            var rows=rig.db.queryForList("select evidence::text from dhan_acquisition where product=? order by admission",
                    String.class,p.name());
            assertEquals(entries.size(),rows.size());
            var deliveries=new HashSet<String>();
            for(int i=0;i<entries.size();i++) {
                var doc=JSON.readTree(rows.get(i));
                assertTrue(deliveries.add(doc.path("delivery").asText()));
                assertEquals("DHAN",doc.path("provider").asText());
                assertEquals(JSON.readTree(entries.get(i)),doc.at("/data/result"));
                assertEquals(JSON.readTree(JSON.writeValueAsString(request.parameters())),doc.at("/data/request"));
                assertTrue(doc.path("observations").isEmpty());
                assertNotNull(Instant.parse(doc.path("receipt").asText()));
            }
        }
    }
}
