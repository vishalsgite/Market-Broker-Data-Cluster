"""Guarded fixture variants for qualification only. Operates on source strings in memory."""
from hashlib import sha256
from pathlib import Path


def check(name, text, expected):
    # Universal newlines match the Windows test checkout and published LF copies.
    if sha256(text.encode("utf8")).hexdigest() != expected:
        raise ValueError("Different test revision for " + name)
    return text


def generate(mbdc, bss):
    tests = mbdc / "src/test/java/com/marketdata"
    here = Path(__file__).resolve().parent
    sources = {}

    def change(base, name, expected, edits):
        # Zero-based half-open ranges in the unchanged source after a class rename.
        lines = sources[base].replace(base, name).splitlines(keepends=True)
        for start, end, replacement in reversed(edits):
            lines[start:end] = [replacement]
        sources[name] = check(name, "".join(lines), expected)

    sources["ArchiveVintageTest"] = check(
        "ArchiveVintageTest", (tests / "historical/archive/ArchiveVintageTest.java").read_text("utf8"),
        "71f742eaf737a1c24a21a8209f2aa023b672e95a08fe36705b9e1bffcc0597a4")
    sources["DhanHistoricalClientTest"] = check(
        "DhanHistoricalClientTest", (tests / "historical/dhan/DhanHistoricalClientTest.java").read_text("utf8"),
        "ee9299a8071d6ee491d10a28e863c317eb03acf849128aed83ae59d21c4ceb4c")
    sources["PackagedSessions"] = check(
        "PackagedSessions", (tests / "dhan/PackagedSessions.java").read_text("utf8"),
        "75cbfc213996df2182f54f6df8a90ba8fd937785584e3c5d820a2f5b5b0c314f")
    sources["PairRig"] = check(
        "PairRig", (bss / "verification/cross/PairRig.java").read_text("utf8"),
        "23a66a39466a1ab67be0241a0ce13fc6abdacc86db07f7c4f8eb2d1191a04555")
    sources["ColdJoin"] = check(
        "ColdJoin", (here / "ColdJoin.java").read_text("utf8"),
        "4485be52b39bee00a7539904f86bb1a5d80fcb049416d4b48d196232c0fa5758")
    sources["BudgetBridge"] = check(
        "BudgetBridge", (here / "BudgetBridge.java").read_text("utf8"),
        "7ba425120961380d8e4804973675e8606fca9518b4383992c24406ffe3db6cc6")
    sources["Ceiling"] = check(
        "Ceiling", (here / "Ceiling.java").read_text("utf8"),
        "6ed52540077bc8d72acd1bba4229385496d005b783663c489eb58f2372844661")

    change("PackagedSessions", "ColdSessions",
           "e635e6d8ca5b774c7a7f6bdc4f8d82e18b9392c2fee7aa95854e8f436e39f199", [
        (37, 38, r'''    public static final String KITE_OWNER="operator_"+"o".repeat(36);
'''),
        (54, 54, r'''            if (ex.getRequestMethod().equals("DELETE") && ex.getRequestURI().getPath().equals("/session/token")) {
                byte[] reply="{\"status\":\"success\",\"data\":true}".getBytes(UTF_8);
                ex.sendResponseHeaders(200,reply.length); try(ex) { ex.getResponseBody().write(reply); }
                return;
            }
'''),
        (103, 105, r'''        env.put("BSS_CONNECTION_CEILING",System.getProperty("slots","4"));
        env.put("BSS_MBDC_SLOTS",System.getProperty("slots","4"));
'''),
        (127, 128, r'''
'''),
        (130, 131, r'''    public void start() throws Exception {
'''),
        (143, 144, r'''    public void stop() throws Exception {
'''),
        (155, 156, r'''    public HttpResponse<String> request(String path,String bearer,Object body) throws Exception {
'''),
    ])

    change("ColdSessions", "LeaseSessions",
           "e70196f89722a572bda1192ed175ffb96b1b54b4116aa96e590055d7986fe58a", [
        (34, 35, r'''    public volatile boolean unknown;
'''),
        (53, 53, r'''            if (unknown && ex.getRequestURI().getPath().equals("/v2/profile")) { ex.close();return; }
'''),
        (131, 131, r'''        env.put("BSS_REQUEST_TIMEOUT","1s");
        env.put("BSS_RECONCILE_INTERVAL","500ms");
        env.put("BSS_VALIDATION_INTERVAL","3s");
        env.put("BSS_VALIDATION_RETRY","1s");
        env.put("BSS_VALIDATION_MAX_AGE","7s");
'''),
    ])

    change("DhanHistoricalClientTest", "HistoryRotation",
           "d5f753612abe3c32e27b837f5783d376aaf6b028b4693d0f57199228192811d2", [
        (631, 632, r'''                if (!("synthetic_market_"+(n<=4 ? 1 : n<=7 ? 2 : n<=11 ? 3 : 4)).equals(header)) errors.incrementAndGet();
'''),
        (637, 637, r'''                if (n==7 || n==8) {
                    var mixed=JSON.valueToTree(Map.of("timestamp",List.of(1704167100,1704253500),
                      "open",List.of(10.0,11.0),"high",List.of(12.0,14.0),"low",List.of(9.0,10.0),
                      "close",List.of(11.0,13.0),"volume",List.of(100,130),"open_interest",List.of(123,146)));
                    data=mixed.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                }
                if (n==9) {
                    ex.sendResponseHeaders(429,-1); ex.close(); return;
                }
                if (n==11) {
                    try {
                        var stop=PackagedSessions.class.getDeclaredMethod("stop"); stop.setAccessible(true); stop.invoke(sessions);
                        auth.poll();
                        Thread.sleep(3500);
                        if (auth.current().isPresent()) errors.incrementAndGet();
                    } catch(Exception e) { errors.incrementAndGet(); }
                }
'''),
        (654, 654, r'''                assertEquals(TOKEN,minute.instrumentToken());
                assertEquals(0,minute.close().compareTo(new BigDecimal("11")));
                assertEquals(FROM,minute.bucketStartTime());
                assertEquals(TO,minute.bucketEndTime());
'''),
        (666, 667, r'''                var g2=rolling.fetchSeries(req).getFirst();
                assertEquals(0L,g2.openInterest());
                assertEquals(0,g2.impliedVolatility().compareTo(new BigDecimal("12.34")));
                System.out.println("HIST-03/04/06 G2 close=11 OI=123 CE OI=0 IV=12.34");
                var boundary=Instant.parse("2024-01-02T18:30:00Z");
                var first=fixed.fetchCandles(TOKEN,boundary.minusSeconds(86400),boundary,HistoricalInterval.DAY,false,true);
                assertEquals(1,first.size());
                sessions.issue(3);
                waitGeneration(auth,3);
                var second=fixed.fetchCandles(TOKEN,boundary,boundary.plusSeconds(86400),HistoricalInterval.DAY,false,true);
                assertEquals(1,second.size());
                assertEquals(TOKEN,second.getFirst().instrumentToken());
                assertEquals(123L,first.getFirst().openInterest());
                assertEquals(146L,second.getFirst().openInterest());
                assertEquals(0,second.getFirst().close().compareTo(new BigDecimal("13")));
                assertNotEquals(first.getFirst().bucketStartTime(),second.getFirst().bucketStartTime());
                System.out.println("HIST-05 two overlapping daily replies across G2/G3 yielded one per requested date");
                waitGeneration(auth,3);
                assertEquals(minute,fixed.fetchCandles(TOKEN,FROM,TO,HistoricalInterval.MINUTE,false,true).getFirst());
                assertEquals(10,hits.get());
                assertEquals(1.0,meters.get("historical.provider.requests").tag("provider","dhan")
                    .tag("outcome","retry").counter().count());
                System.out.println("HIST-08 G3 429 and one retry, close=11 OI=123");
                waitGeneration(auth,3);
                var expired=assertThrows(HistoricalClientException.class,()->
                    fixed.fetchCandles(TOKEN,FROM,TO,HistoricalInterval.MINUTE,false,true));
                assertTrue(expired.retryable());
                assertTrue(auth.current().isEmpty());
                var start=PackagedSessions.class.getDeclaredMethod("start"); start.setAccessible(true); start.invoke(sessions);
                sessions.issue(4); waitGeneration(auth,4);
                assertEquals(minute,fixed.fetchCandles(TOKEN,FROM,TO,HistoricalInterval.MINUTE,false,true).getFirst());
                System.out.println("HIST-07 BSS process terminated during request, withheld after 3s cutoff, recovered G4 exact interval");
'''),
        (674, 675, r'''                assertEquals(12,hits.get());
'''),
        (686, 686, r'''    public static void main(String[] args) throws Exception {
        var test=new HistoryRotation();
        test.setUp();
        test.managedHistoryPinsOneGenerationAcrossFixedAndRollingRequests(java.nio.file.Path.of(args[0]));
        System.out.println("PASS headers=12 mismatches=0");
    }
'''),
    ])

    change("ArchiveVintageTest", "ChartBridge",
           "6176289a5d5056a95cca413fba4fa74907bef0c2ddb391bd8e5025a84f933b9a", [
        (249, 250, r'''    public static void main(String[] args) throws Exception {
'''),
        (302, 319, r'''            var now=f.db.queryForObject("SELECT (now() AT TIME ZONE 'Asia/Kolkata')::date",java.sql.Date.class).toLocalDate();
'''),
        (320, 346, r'''            try(var sessions=new com.marketdata.dhan.PackagedSessions(f.pg,Path.of(args[0]),false)){
                var base=com.marketdata.historical.HistoricalTestProperties.create();
                var cfg=new ApplicationProperties(new ApplicationProperties.Provider("dhan",base.provider().kite(),
                        sessions.configuration(true)),base.ingestion(),base.buffer(),base.health(),base.historical());
                var candle=com.marketdata.historical.dhan.ChartFetch.run(sessions,cfg,resolver,START);
                assertEquals(TOKEN,candle.instrumentToken());
                assertEquals("DHAN",candle.sourceProvider());
                assertEquals(START,candle.bucketStartTime());
                assertEquals(START.plusSeconds(60),candle.bucketEndTime());
                assertEquals(123L,candle.openInterest());
                assertEquals(0,new BigDecimal("11").compareTo(candle.close()));
                f.publisher.publishCandleOrThrow(candle,JOB,CHUNK);
                f.publisher.publishCandleOrThrow(candle,JOB,CHUNK);
                assertEquals(1,f.db.queryForObject("select count(*) from historical_archive_outbox",Integer.class));
                assertEquals(original.instrument().canonicalInstrumentId(),
                   f.db.queryForObject("select canonical_instrument_id::uuid from historical_archive_outbox",UUID.class));
                System.out.println("PASS HIST-03 HIST-11 HIST-12 priorCutoff=empty bridge=111/NSE_FNO/CE old=50001,112/PE withheld, duplicateArchive=1");
            }
'''),
        (348, 482, ""),
    ])

    change("ChartBridge", "GridBridge",
           "f28eb884088092e38683e1ba9b9a7caada77d69ffba7d9920e900efa592124bf", [
        (22, 25, r'''    static final Instant START=Instant.parse("2026-11-11T03:45:00Z");
    static final Instant SWITCH=START.plusSeconds(22500);
    static final Instant END=START.plusSeconds(22650);
'''),
        (308, 309, r'''                var candle=com.marketdata.historical.dhan.GridFetch.run(sessions,cfg,resolver,START);
'''),
        (320, 321, r'''                System.out.println("PASS HIST-09 HIST-10 priorCutoff=empty bridge=111/NSE_FNO/CE old=50001,112/PE withheld, duplicateArchive=1");
'''),
    ])

    change("ChartBridge", "RestartBridge",
           "d381475d28de4a33c46254740396f21153e5d4e4d2fe10203ea09bfd1ae81b07", [
        (304, 305, r'''            Path scripts=Path.of("src/main/resources/db/migration");
            var baseSql=Files.readString(scripts.resolve("V1__initial_schema.sql"));
            var pos=baseSql.indexOf("CREATE TABLE IF NOT EXISTS market_candles_1m");
            f.db.execute(baseSql.substring(pos,baseSql.indexOf(";",pos)+1));
            f.db.execute("alter table market_candles_1m add column canonical_instrument_id uuid");
            for(var name: List.of("V6__historical_backfill_and_archive", "V7__historical_candle_provenance",
                         "V31__historical_backfill_job_provider", "V34__historical_backfill_archive_publication_counters"))
                f.db.execute(Files.readString(scripts.resolve(name+".sql")));
            var repo=new com.marketdata.historical.repository.JdbcHistoricalBackfillRepository(
                    named,service,mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class),null,f.publisher);
            try(var sessions=new com.marketdata.dhan.LeaseSessions(f.pg,Path.of(args[0]),false)){
                sessions.start();
'''),
        (308, 317, r'''                com.marketdata.historical.dhan.CheckpointFetch.run(sessions,cfg,resolver,START,repo,f.db);
'''),
        (320, 321, r'''                System.out.println("PASS HIST-07 archive=1 exact canonical");
'''),
    ])

    change("DhanHistoricalClientTest", "ChartFetch",
           "a8dfe6774e91583f733d870edb185fbce83cd683320e08501e83f0ce22cc80c0", [
        (49, 612, r'''public class ChartFetch {
    public static com.marketdata.historical.model.HistoricalCandleRecord run(PackagedSessions sessions, ApplicationProperties config,
                      DhanInstrumentMappingResolver resolver,Instant from) throws Exception {
        var errors=new java.util.concurrent.atomic.AtomicInteger();
        var hits=new java.util.concurrent.atomic.AtomicInteger();
        var server=com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1",0),0);
        var json=new ObjectMapper().findAndRegisterModules();
        server.createContext("/v2/charts/intraday",ex->{
           int n=hits.incrementAndGet();
           var payload=json.readTree(ex.getRequestBody());
           if(!payload.path("oi").asBoolean() || !"NSE_FNO".equals(payload.path("exchangeSegment").textValue())
                || !"111".equals(payload.path("securityId").asText()) || !"OPTIDX".equals(payload.path("instrument").asText())
                || !("synthetic_market_"+n).equals(ex.getRequestHeaders().getFirst("access-token"))) errors.incrementAndGet();
           byte[] data=json.writeValueAsBytes(Map.of("timestamp",List.of(from.getEpochSecond()),"open",List.of(10),"high",List.of(12),
                "low",List.of(9),"close",List.of(11),"volume",List.of(100),"open_interest",List.of(123)));
           ex.getResponseHeaders().add("Content-Type","application/json");
           ex.sendResponseHeaders(200,data.length);
           try(ex){ex.getResponseBody().write(data);}
        });
        server.start();
        try (var app=new org.springframework.context.annotation.AnnotationConfigApplicationContext()) {
'''),
        (615, 617, r'''            app.getBeanFactory().registerSingleton("mapper",json);
            app.register(DhanAuthServiceImpl.class);
'''),
        (619, 621, ""),
        (622, 644, r'''            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(10)).until(()->{
                auth.poll();
                return auth.current().isPresent();
'''),
        (645, 685, r'''            var http=new RestClientDhanHistoricalHttpTransport(RestClient.builder().baseUrl(
                         "http://127.0.0.1:"+server.getAddress().getPort()).build());
            var fixed=new DhanHistoricalClient(config,http,resolver,new DhanRequestRateLimiter(config),new SimpleMeterRegistry(),auth);
            var bars=fixed.fetchCandles(50001,from,from.plusSeconds(60),HistoricalInterval.MINUTE,false,true);
            assertEquals(1,bars.size());
            assertThrows(HistoricalClientException.class, () ->
                    fixed.fetchCandles(50001,from,from.plusSeconds(180),HistoricalInterval.MINUTE,false,true));
            assertEquals(1,hits.get());
            assertEquals(0,errors.get());
            System.out.println("HIST-03 delivered G1 authorized security 111, one hit, no request for crossing window");
            return bars.getFirst();
        } finally {server.stop(0);}
'''),
    ])

    change("ChartFetch", "GridFetch",
           "84e85800ffab7d4e253548942d3749232d19a95cce088451cc5deb355f8acfda", [
        (61, 64, r'''                || !("synthetic_market_1").equals(ex.getRequestHeaders().getFirst("access-token"))) errors.incrementAndGet();
           int size=n==3?105:375;
           var timeline=new java.util.ArrayList<Long>();
           for(int i=0;i<size;i++) timeline.add(from.getEpochSecond()+(n==1 && i==175?174:i)*60L);
           if(n==1) {
                assertEquals(375,timeline.size());assertEquals(374,timeline.stream().distinct().count());
                assertEquals(2,java.util.Collections.frequency(timeline,from.getEpochSecond()+174*60L));
                assertFalse(timeline.contains(from.getEpochSecond()+175*60L));
           }
           var data=json.writeValueAsBytes(Map.of("timestamp",timeline,"open",java.util.Collections.nCopies(size,10),
                 "high",java.util.Collections.nCopies(size,12),"low",java.util.Collections.nCopies(size,9),
                 "close",java.util.Collections.nCopies(size,11),"volume",java.util.Collections.nCopies(size,100),
                 "open_interest",java.util.Collections.nCopies(size,123)));
'''),
        (85, 90, r'''            var wrong=assertThrows(HistoricalClientException.class,()->fixed.fetchCandles(50001,from,
                    from.plusSeconds(22500),HistoricalInterval.MINUTE,false,true));
            assertTrue(wrong.getMessage().contains("duplicated or out of order"));
            auth.poll(); var bars=fixed.fetchCandles(50001,from,from.plusSeconds(22500),HistoricalInterval.MINUTE,false,true);
            assertEquals(375,bars.size());
            auth.poll(); var shortened=fixed.fetchCandles(50001,from,from.plusSeconds(6300),HistoricalInterval.MINUTE,false,true);
            assertEquals(105,shortened.size());
            for(var set:List.of(bars,shortened)) for(int i=0;i<set.size();i++){
                var slot=set.get(i);
                assertEquals(50001L,slot.instrumentToken());
                assertEquals(from.plusSeconds(60L*i),slot.bucketStartTime());
                assertEquals(slot.bucketStartTime().plusSeconds(60),slot.bucketEndTime());
                assertEquals(0,slot.close().compareTo(new BigDecimal("11")));
                assertEquals(123L,slot.openInterest());
            }
            assertEquals(3,hits.get());
'''),
        (91, 92, r'''            System.out.println("HIST-09 approved 111 CE rejected 375/374 duplicate=174 missing=175. After repair 375/375 unique. HIST-10 shortened=105/105");
'''),
    ])

    change("ChartFetch", "CheckpointFetch",
           "588d2d56454d3bc7c56e40a343c734097eed16ca62e52ad2dea65c16aa0e8ce0", [
        (6, 7, r'''import com.marketdata.dhan.LeaseSessions;
'''),
        (50, 52, r'''    public static void run(LeaseSessions sessions, ApplicationProperties config,
                      DhanInstrumentMappingResolver resolver,Instant from,com.marketdata.historical.repository.JdbcHistoricalBackfillRepository repo,org.springframework.jdbc.core.JdbcTemplate db) throws Exception {
'''),
        (56, 56, r'''        var secretStop=new java.util.concurrent.CountDownLatch(1);
        var reply=new java.util.concurrent.CountDownLatch(1);
'''),
        (62, 62, r'''           if(n==1) {
               sessions.unknown=true;
               secretStop.countDown();
               try {if(!reply.await(30,java.util.concurrent.TimeUnit.SECONDS)) errors.incrementAndGet();}
               catch(InterruptedException e){errors.incrementAndGet();}
           }
'''),
        (85, 93, r'''            var job=new com.marketdata.historical.model.BackfillJobProgress(java.util.UUID.randomUUID(),
                 50001L,"NIFTY",true,HistoricalInterval.MINUTE,from,from.plusSeconds(60),1,0,0L,
                 com.marketdata.historical.model.BackfillJobState.SUBMITTED,null,from,from,"DHAN");
            repo.createJob(job);
            var chunks=List.of(new com.marketdata.historical.model.HistoricalChunkWindow(java.util.UUID.randomUUID(),0,from,from.plusSeconds(60)));
            try(var exec=java.util.concurrent.Executors.newSingleThreadExecutor()) {
                var pending=exec.submit(new com.marketdata.historical.backfill.BackfillWorker(job,chunks,fixed,repo,true,0));
                try {
                    assertTrue(secretStop.await(10,java.util.concurrent.TimeUnit.SECONDS));
                    boolean seen=false;
                    for(int i=0;i<90;i++){
                        var state=sessions.owner("status",null);
                        auth.poll();
                        if("DEGRADED".equals(state.path("state").asText())) seen=true;
                        if(!state.path("usable").asBoolean() && auth.current().isEmpty())break;
                        Thread.sleep(150);
                    }
                    assertTrue(seen);
                    assertFalse(sessions.owner("status",null).path("usable").asBoolean());
                    assertTrue(auth.current().isEmpty());
                } finally {reply.countDown();}
                pending.get();
            }
            assertTrue(repo.findSuccessfulChunks(job.jobId()).isEmpty());
            assertEquals(1,repo.findFailedChunks(job.jobId()).size());
            assertEquals(0,db.queryForObject("select count(*) from historical_archive_outbox",Integer.class));
            assertEquals(0,db.queryForObject("select count(*) from market_candles_1m",Integer.class));
            System.out.println("HIST-07 profile connection dropped, stale reply withheld by worker, failed=1 successful=0 candles=0 archive=0");
            sessions.unknown=false; sessions.issue(2);
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(10)).until(()->{
                auth.poll();return auth.current().filter(x->x.generation()==2).isPresent();
            });
            for(int attempt=0;attempt<2;attempt++) {
                new com.marketdata.historical.backfill.BackfillWorker(job,chunks,fixed,repo,true,0).run();
                assertEquals(1,repo.findSuccessfulChunks(job.jobId()).size());
                assertEquals(1,db.queryForObject("select count(*) from market_candles_1m where instrument_token=50001 and close_price=11 and open_interest=123 and source_provider='DHAN'",Integer.class));
            }
            assertEquals(2,hits.get());assertEquals(0,errors.get());
            System.out.println("HIST-07 restored G2 same interval, 2 runs with 1 re-fetch, one close=11 OI=123");
'''),
    ])

    change("PairRig", "ManagedRig",
           "822b113619ced64260eac7d275ad8240ef496cc8436505c5077c4e60d36aa0b8", [
        (5, 5, r'''import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
'''),
        (22, 22, r'''import com.marketdata.fixture.LoopbackWs;
import com.marketdata.connectivity.websocket.DhanWebSocketFrameListener;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionIdentifier;
'''),
        (28, 28, r'''import java.util.concurrent.atomic.AtomicLong;
'''),
        (32, 34, r'''/** A static synthetic grant and a real Dhan gateway. Only configuration, the
 * CSV download, socket allocation and heartbeat monitor are fixture boundaries. */
'''),
        (50, 51, r'''    ManagedRig(EmbeddedPostgres pg, Path receipts, EmbeddedKafkaKraftBroker broker, ColdSessions sessions) throws Exception {
'''),
        (69, 69, r'''        var entries=new ArrayList<DhanScripMasterParser.Entry>();
'''),
        (99, 109, ""),
    ])

    change("ManagedRig", "CeilingRig",
           "1d284266515613eb3317e19c5e9b46040994144588195379cc8b256ccb895eb9", [
        (77, 77, r'''        for(int i=0;i<50;i++){
            String row=CSV.substring(0,CSV.indexOf('\n')+1)+"NSE,E,"+(100+i)+",EQUITY,EQ"+i+",1,,,,5,\n";
            DhanScripMasterParser.parse(new ByteArrayInputStream(row.getBytes(UTF_8)),entries::add);
        }
'''),
        (80, 83, r'''        var settings=Ceiling.selection(50);
'''),
    ])

    return {k: text for k, text in sources.items() if k not in {
        "ArchiveVintageTest", "DhanHistoricalClientTest", "PackagedSessions", "PairRig"
    }}
