package com.marketdata.connectivity.ownership;

import com.marketdata.candle.aggregator.CandleAggregator;
import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.common.time.HighResolutionNanoClock;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.*;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.ingestion.service.MarketDataIngestionServiceImpl;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.model.*;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.normalization.service.MarketDataNormalizationServiceImpl;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.observation.Delivery;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.writer.*;
import com.marketdata.publishing.service.MarketDataPublishingService;
import com.marketdata.quality.validator.MarketDataQualityValidatorImpl;
import com.marketdata.subscription.strategy.DynamicAtmOptionStrategy;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.GenericContainer;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class QuoteOrderingTest {
    static final UUID MASTER = new UUID(70, 1), SOURCE = new UUID(40, 3);
    static final Instant BASE = Instant.parse("2025-06-12T04:30:00Z"); // 10:00 IST
    static final List<String> ORDERS = List.of("123", "132", "213", "231", "312", "321");

    static Instrument instrument(int token) {
        return new Instrument(token, MASTER, token / 256, "SYN" + token, "SYN", BigDecimal.ZERO,
                new BigDecimal("0.05"), 50, InstrumentType.CE, "NFO-OPT", "NFO", true);
    }
    static String canonical(long token) { return new UUID(17, token).toString(); }
    static BigDecimal px(int value) { return BigDecimal.valueOf(value).setScale(2); }
    static Instant receipt(int n) { return BASE.plusSeconds(n).plusNanos(n); }
    // Independent input oracle. No call to production comparison, selection or advance.
    static QuoteSnapshot expected(int token, int n, int bytes) {
        boolean full = bytes == 184, daily = bytes != 8;
        Instant exchange = full ? BASE.plusSeconds(n == 4 ? 1 : n) : null;
        var e = new QuoteSnapshot.Evidence(MASTER, exchange, full ? TimestampSource.EXCHANGE_WIRE
                : TimestampSource.MISSING, new Delivery("KITE", SOURCE, n, 0, 0), null, exchange,
                false, "NFO", "NFO-OPT");
        return new QuoteSnapshot(token, px(n == 4 ? 99 : 100 + n), null,
                daily ? n * 100L : null, full ? n * 500L : null,
                daily ? px(104 + n) : null, daily ? px(94 - n) : null, daily ? px(99 + n) : null,
                daily ? px(98 + n) : null, receipt(n), canonical(token), e, null);
    }
    static byte[] frame(int token, int n, int bytes) {
        var b = ByteBuffer.allocate(4 + bytes).putShort((short)1).putShort((short)bytes);
        int value = (n == 4 ? 99 : 100 + n) * 100;
        b.putInt(token).putInt(value);
        if (bytes > 8) b.putInt(1).putInt(value).putInt(100*n).putInt(400).putInt(300)
                .putInt((99+n)*100).putInt((104+n)*100).putInt((94-n)*100).putInt((98+n)*100);
        if (bytes == 184) {
            int time = (int)BASE.getEpochSecond() + (n == 4 ? 1 : n);
            b.putInt(time).putInt(n*500).putInt(n*500+100).putInt(n*500-100).putInt(time);
            for (int i=0;i<10;i++) b.putInt(50).putInt(value+(i<5 ? -5*(i+1) : 5*(i-4)))
                    .putShort((short)1).putShort((short)0);
        }
        return b.array();
    }
    static class Dispatch implements Executor, AutoCloseable {
        final List<Runnable> tasks = new ArrayList<>();
        final ExecutorService actual = (ExecutorService)new com.marketdata.config.application.AsyncConfig().virtualThreadExecutor();
        public void execute(Runnable task) { tasks.add(task); }
        int release(String order) throws Exception {
            var pending = List.copyOf(tasks);
            tasks.clear();
            for (char c : order.toCharArray()) {
                int index = c-'1';
                if (index < pending.size()) actual.submit(pending.get(index)).get(10,TimeUnit.SECONDS);
            }
            while (!tasks.isEmpty()) actual.submit(tasks.removeFirst()).get(10,TimeUnit.SECONDS);
            return pending.size();
        }
        public void close() { actual.close(); }
    }
    static class Fixture implements AutoCloseable {
        final GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
        final EmbeddedPostgres pg = EmbeddedPostgres.builder().setServerConfig("fsync","on").start();
        final JdbcTemplate db = new JdbcTemplate(pg.getPostgresDatabase());
        final LiveGatewayOwnership owner;
        final LettuceConnectionFactory factory;
        final RedisTemplate<String,Object> template;
        final Dispatch dispatch = new Dispatch();
        final AnnotationConfigApplicationContext app = new AnnotationConfigApplicationContext();
        final RedisQuoteCacheWriter writer;
        final InMemoryInstrumentResolver resolver = new InMemoryInstrumentResolver();
        final MarketDataNormalizationServiceImpl service;
        final List<RawPacketEnvelope> buffer = new ArrayList<>();
        final MarketDataIngestionServiceImpl ingress;
        final DefaultTickNormalizationMapper mapper;
        final MarketDataPersistenceWriter custody = mock(MarketDataPersistenceWriter.class);
        Fixture() throws Exception {
            redis.start();
            QuoteAuthorityTest.migrate(db);
            owner = GatewayGenerationTest.gateway(db);
            owner.initialize();
            factory = new LettuceConnectionFactory(redis.getHost(), redis.getMappedPort(6379));
            factory.afterPropertiesSet();
            template = new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,new JacksonConfig().objectMapper());
            var metrics = mock(MarketDataMetricsFacade.class);
            var bindings = mock(CanonicalInstrumentIdResolver.class);
            when(bindings.resolve(any(),anyLong())).thenAnswer(i -> Optional.of(canonical(i.getArgument(1))));
            var ring = mock(IngestionRingBuffer.class);
            when(ring.offer(any())).thenAnswer(i -> buffer.add(i.getArgument(0)));
            ingress = new MarketDataIngestionServiceImpl(ring, mock(IngestionMetricsRecorder.class), owner);
            var unit = new SegmentPriceUnitConverter();
            mapper = new DefaultTickNormalizationMapper(unit,new VolumeAndOiNormalizer(),
                    new ExchangeTimestampNormalizer(),new DepthNormalizationMapper(unit));
            var publisher = mock(MarketDataPublishingService.class);
            when(publisher.publishNormalizedTick(any(),anyString())).thenReturn(CompletableFuture.completedFuture(null));
            var ids = mock(NumericTraceIdAllocator.class);
            when(ids.nextId()).thenReturn("1234567890");
            var validator = new MarketDataQualityValidatorImpl(List.of(),
                    mock(com.marketdata.quality.anomaly.AnomalyDetector.class),
                    mock(com.marketdata.quality.deduplication.TickDeduplicator.class),
                    mock(com.marketdata.quality.quarantine.QuarantineHandler.class),
                    mock(com.marketdata.quality.metrics.QualityMetricsRecorder.class));
            var beans = app.getBeanFactory();
            beans.registerSingleton("liveGatewayOwnership",owner);
            beans.registerSingleton("redisTemplate",template);
            beans.registerSingleton("virtualThreadExecutor",dispatch);
            beans.registerSingleton("metrics",metrics);
            beans.registerSingleton("bindings",bindings);
            beans.registerSingleton("custody",custody);
            app.register(RedisQuoteCacheWriter.class,DefaultPersistenceEntityMapper.class,
                    PersistenceEventListener.class,LiveMarketDataProvider.class);
            app.refresh();
            writer = app.getBean(RedisQuoteCacheWriter.class);
            service = new MarketDataNormalizationServiceImpl(resolver,mapper,validator,mock(CandleAggregator.class),
                    publisher,metrics,mock(HighResolutionNanoClock.class),app,mock(DynamicAtmOptionStrategy.class),ids);
        }
        boolean submit(int token,int n,int bytes,boolean route) {
            byte[] data=frame(token,n,bytes);
            ingress.handleCapturedFrame(data,"socket-"+(n%2),1,receipt(n),new Delivery.Capture(SOURCE,n));
            var packet=new KiteBinaryPacketDecoder().decode(buffer.removeFirst()).getFirst();
            if (route) return service.normalizeAndRoute(packet).isSuccess();
            var event=mapper.mapToNormalizedEvent(packet,instrument(token),receipt(n));
            writer.updateQuoteCache(new DefaultPersistenceEntityMapper().toQuoteSnapshot(event)
                    .withCanonicalInstrumentId(canonical(token)));
            return true;
        }
        QuoteSnapshot inspect(int token) throws Exception {
            var q=writer.getLatestQuote(token).orElseThrow();
            byte[] data=db.queryForObject("SELECT payload FROM gateway_quote_head WHERE instrument_token=?",byte[].class,token);
            assertEquals(q,new JacksonConfig().objectMapper().readValue(data,QuoteSnapshot.class));
            try(var redisConnection=factory.getConnection()){
                for (String k:List.of("token:"+token,canonical(token))) assertArrayEquals(data,
                        redisConnection.stringCommands().get(("mds:quote:"+k).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            }
            assertEquals(q,writer.getAllL1Quotes().get((long)token));
            assertEquals(q,QuoteAuthorityTest.cache(template,Runnable::run,owner).getLatestQuote(token).orElseThrow());
            return q;
        }
        public void close() throws Exception {
            app.close(); dispatch.close(); factory.destroy(); redis.close(); pg.close();
        }
    }
    static String state(QuoteSnapshot q) {
        var p=q.prior();
        return String.join("|",String.valueOf(q.lastPrice()),String.valueOf(q.evidence().delivery().frame()),
                q.lastUpdated().toString(),q.evidence().source().name(),String.valueOf(q.evidence().exchangeTime()),
                String.valueOf(q.evidence().exchangeFloor()),String.valueOf(q.openInterest()),String.valueOf(q.volume()),
                String.valueOf(q.openPrice()),p==null?"absent":String.join("|",String.valueOf(p.oi()),String.valueOf(p.volume()),
                        String.valueOf(p.open()),String.valueOf(p.high()),String.valueOf(p.low()),String.valueOf(p.close()),
                        String.valueOf(p.receipt()),String.valueOf(p.oiReceipt()),p.evidence().delivery().key(),
                        p.oiEvidence().delivery().key(),p.evidence().source().name(),String.valueOf(p.evidence().exchangeTime())));
    }
    @Test void allSchedulesAndBothRoutes() throws Exception {
        var failures=new ArrayList<String>();
        try (var f=new Fixture()) {
            int token=2;
            for (boolean route : List.of(false,true)) for(String order:ORDERS) {
                // The isolated owner has no scheduled registration check. Confirm the
                // real database fence between independent orderings on slow hosts.
                f.owner.checkRegistration();
                assertTrue(f.owner.acceptsLiveWork());
                token+=256;
                f.resolver.reloadCache(List.of(instrument(token)),List.of());
                assertTrue(f.submit(token,1,184,route));
                assertTrue(f.submit(token,2,184,route));
                assertTrue(f.submit(token,3,8,route));
                int tasks=f.dispatch.release(order);
                var actual=f.inspect(token);
                boolean accepted=f.submit(token,4,184,route);
                f.dispatch.release("1");
                var after=f.inspect(token);
                assertTrue(f.submit(token,5,184,route));
                f.dispatch.release("1");
                var recovered=f.inspect(token);
                String path=route?"validator":"managed";
                System.out.printf("ORDER %s,%s,%d,%s,%s,%s,%s%n",path,order,tasks,state(actual),
                        accepted,after.lastPrice(),recovered.lastPrice());
                var current=expected(token,3,8);
                var prior=expected(token,2,184);
                var floor=new QuoteSnapshot.Evidence(MASTER,null,TimestampSource.MISSING,current.evidence().delivery(),
                        null,BASE.plusSeconds(2),false,"NFO","NFO-OPT");
                var expectedPrior=new QuoteSnapshot.Prior(receipt(2),prior.evidence(),px(106),px(92),px(101),px(100),
                        200L,1000L,receipt(2),prior.evidence());
                var answer=new QuoteSnapshot(token,px(103),null,null,null,null,null,null,null,receipt(3),
                        canonical(token),floor,expectedPrior);
                if (!answer.equals(actual)
                        || actual.closePrice()!=null || actual.highPrice()!=null || actual.lowPrice()!=null
                        || !actual.equals(after) || accepted==route || recovered.lastPrice().compareTo(px(105))!=0)
                    failures.add(path+order);
            }
            verify(f.custody,times(24)).bufferTickForPersistence(any());
        }
        assertEquals(List.of(),failures);
    }

    // Keep independent daily and OI cells, using only wire inputs. Deliberately
    // do not use QuoteSnapshot.advance, withPrior, SQL or serialized output.
    static class Serial {
        QuoteSnapshot latest, daily, oi;
        Instant floor;
        void add(QuoteSnapshot input) {
            var e=input.evidence();
            if (latest!=null) {
                var d=e.delivery();
                var old=latest.evidence().delivery();
                if (d.frame()<old.frame() || d.frame()==old.frame() && d.packet()<=old.packet()
                        || input.lastUpdated().isBefore(latest.lastUpdated())) return;
            }
            if (e.exchangeTime()!=null) {
                if (floor!=null && e.exchangeTime().isBefore(floor)) return;
                floor=e.exchangeTime();
            }
            QuoteSnapshot.Prior history=null;
            if (daily!=null && (input.openPrice()==null || input.openInterest()==null && oi!=null))
                history=new QuoteSnapshot.Prior(daily.lastUpdated(),daily.evidence(),daily.highPrice(),
                        daily.lowPrice(),daily.openPrice(),daily.closePrice(),daily.volume(),
                        oi==null?null:oi.openInterest(),oi==null?null:oi.lastUpdated(),oi==null?null:oi.evidence());
            var evidence=new QuoteSnapshot.Evidence(e.masterVersion(),e.exchangeTime(),e.source(),e.delivery(),
                    null,floor,false,e.venue(),e.segment());
            latest=new QuoteSnapshot(input.instrumentToken(),input.lastPrice(),null,input.volume(),input.openInterest(),
                    input.highPrice(),input.lowPrice(),input.openPrice(),input.closePrice(),input.lastUpdated(),
                    input.canonicalInstrumentId(),evidence,history);
            if (input.openPrice()!=null) daily=latest;
            if (input.openInterest()!=null) oi=latest;
        }
    }
    static QuoteSnapshot variant(QuoteSnapshot q, Delivery d, Instant receipt, UUID master, String canonical,
                                 String venue, String segment, Long volume, Long oi) {
        var e=q.evidence();
        return new QuoteSnapshot(q.instrumentToken(),px(101),null,volume,oi,q.highPrice(),q.lowPrice(),q.openPrice(),
                q.closePrice(),receipt,canonical,new QuoteSnapshot.Evidence(master,e.exchangeTime(),e.source(),d,
                null,null,false,venue,segment),null);
    }

    @Test void mixedBatchWithIndependentOracleAndFailures() throws Exception {
        try (var f=new Fixture()) {
            int t=258;
            var serial=new Serial();
            var items=new ArrayList<QuoteSnapshot>();
            var random=new Random(21401);
            for(int n=1;n<=48;n++) {
                int size=n==1?184:n==2?44:n<=5?8:new int[]{8,44,184}[random.nextInt(3)];
                var v=expected(t,n,size);
                items.add(variant(v,new Delivery("KITE",SOURCE,n*7L,0,0),v.lastUpdated(),MASTER,
                        canonical(t),"NFO","NFO-OPT",v.volume(),v.openInterest()));
            }
            var tail=expected(t,49,184);
            items.add(variant(tail,new Delivery("KITE",SOURCE,500,0,0),tail.lastUpdated(),MASTER,
                    canonical(t),"NFO","NFO-OPT",0L,0L));
            items.add(variant(expected(t,50,8),new Delivery("KITE",SOURCE,500,1,0),tail.lastUpdated(),MASTER,
                    canonical(t),"NFO","NFO-OPT",null,null));
            for(var input:items) {
                // This isolated context has no production scheduling of authority checks.
                f.owner.checkRegistration();
                f.writer.updateQuoteCacheBatch(List.of(input,input,items.getFirst()));
                assertEquals(1,f.dispatch.release("321"));
                serial.add(input);
                assertEquals(serial.latest,f.inspect(t));
            }
            assertEquals(0L,serial.latest.prior().oi());
            assertEquals(0L,serial.latest.prior().volume());
            assertEquals(50L,f.db.queryForObject("select revision from gateway_quote_head",Long.class));
            System.out.println("MIXED accepted=50 repeatedOrOld=100 discrepancies=0 sequence=21401");
            f.owner.checkRegistration();
            int x=514;
            f.writer.updateQuoteCache(expected(x,1,184));
            f.dispatch.release("1");
            // SQL abort occurs after the real Lua mutation, with a dependent LTP waiting.
            f.db.execute("ALTER TABLE gateway_quote_head ADD CONSTRAINT fail_head CHECK(instrument_token<>514) NOT VALID");
            f.writer.updateQuoteCacheBatch(List.of(expected(x,2,184),expected(x,3,8)));
            assertEquals(1,f.dispatch.release("21"));
            assertEquals(QuoteOrder.State.UNCERTAIN,f.writer.publicationState(x));
            assertTrue(QuoteAuthorityTest.cache(f.template,Runnable::run,f.owner).getLatestQuote(x).isEmpty());
            assertFalse(f.writer.getAllL1Quotes().containsKey((long)x));
            f.db.execute("ALTER TABLE gateway_quote_head DROP CONSTRAINT fail_head");
            f.writer.updateQuoteCache(expected(x,4,184));
            f.dispatch.release("1");
            assertTrue(f.writer.getLatestQuote(x).isEmpty());
            f.writer.updateQuoteCache(expected(x,5,184));
            f.dispatch.release("1");
            assertEquals(expected(x,5,184),f.inspect(x));
            System.out.println("ROLLBACK failed=2 dependent=withheld regressive=withheld recovery=5");
            var intercept=new QuoteAuthorityTest.Intercept(f.template);
            var outage=QuoteAuthorityTest.cache(intercept,f.dispatch,f.owner);
            for(int token:List.of(770,1026)) {
                outage.updateQuoteCache(expected(token,1,184));
                f.dispatch.release("1");
                intercept.lose=token==770;
                intercept.offline=!intercept.lose;
                outage.updateQuoteCacheBatch(List.of(expected(token,2,184),expected(token,3,8)));
                f.dispatch.release("1");
                intercept.lose=false;
                intercept.offline=false;
                assertTrue(f.writer.getLatestQuote(token).isEmpty());
                assertEquals(QuoteOrder.State.UNCERTAIN,outage.publicationState(token));
                outage.updateQuoteCache(expected(token,5,184));
                f.dispatch.release("1");
                assertEquals(expected(token,5,184),f.inspect(token));
            }
            System.out.println("REDIS lost=withheld offline=withheld dependent=withheld recovery=5");
            var refuse=QuoteAuthorityTest.cache(f.template,task->{throw new RejectedExecutionException();},f.owner);
            refuse.updateQuoteCache(expected(1282,2,184));
            f.writer.updateQuoteCache(expected(1282,3,8));
            f.dispatch.release("1");
            assertTrue(f.writer.getLatestQuote(1282).isEmpty());
            assertEquals(QuoteOrder.State.UNCERTAIN,f.writer.publicationState(1282));
            f.writer.updateQuoteCache(expected(1538,1,184));
            f.owner.stopAdmitting();
            f.dispatch.release("1");
            assertEquals(QuoteOrder.State.STOPPED,f.writer.publicationState(1538));
            assertEquals(0,f.owner.quoteOrder().outstanding());
            assertEquals(0,f.db.queryForObject("select count(*) from gateway_quote_head where instrument_token in (1282,1538)",Integer.class));
        }
    }

    @Test void unrelatedTokenProgressAndBoundedConcurrentAdmission() throws Exception {
        assertThrows(IllegalArgumentException.class,()->new QuoteOrder(0));
        var order=new QuoteOrder(3);
        var entered=new CountDownLatch(1);
        var release=new CountDownLatch(1);
        var other=new CountDownLatch(1);
        var finished=new CountDownLatch(2);
        var rejected=new java.util.concurrent.atomic.AtomicInteger();
        var seen=new CopyOnWriteArrayList<Long>();
        try(var pool=Executors.newVirtualThreadPerTaskExecutor()) {
            java.util.function.Predicate<QuoteSnapshot> action=q->{
                if (q.instrumentToken()==2) { other.countDown(); return true; }
                if (q.evidence().delivery().frame()==1) {
                    entered.countDown();
                    try { assertTrue(release.await(10,TimeUnit.SECONDS)); }
                    catch (InterruptedException e) { throw new AssertionError(e); }
                }
                seen.add(q.evidence().delivery().frame());
                finished.countDown();
                return true;
            };
            java.util.function.Consumer<RuntimeException> fail=e->rejected.incrementAndGet();
            order.submit(expected(1,1,184),pool,action,fail);
            assertTrue(entered.await(10,TimeUnit.SECONDS));
            order.submit(expected(1,2,184),pool,action,fail);
            order.submit(expected(2,1,184),pool,action,fail);
            assertTrue(other.await(10,TimeUnit.SECONDS));
            org.awaitility.Awaitility.await().until(()->order.outstanding()==2);
            order.submit(expected(1,3,8),pool,action,fail);
            assertEquals(3,order.outstanding());
            order.submit(expected(3,1,184),pool,action,fail);
            assertEquals(1,rejected.get());
            assertEquals(QuoteOrder.State.UNCERTAIN,order.state(3));
            release.countDown();
            assertTrue(finished.await(10,TimeUnit.SECONDS));
        }
        assertEquals(List.of(1L,2L,3L),seen);
        assertEquals(0,order.outstanding());
    }

    @Test void interruptedTaskAndShutdownCannotBypassPredecessor() throws Exception {
        var order=new QuoteOrder(2);
        var tasks=new ArrayDeque<Runnable>();
        var rejected=new java.util.concurrent.atomic.AtomicInteger();
        order.submit(expected(1,1,184),tasks::add,q->fail("interrupted"),e->rejected.incrementAndGet());
        order.submit(expected(1,2,8),tasks::add,q->fail("dependency"),e->rejected.incrementAndGet());
        var worker=Thread.ofVirtual().start(()->{Thread.currentThread().interrupt();tasks.remove().run();});
        worker.join();
        assertEquals(2,rejected.get());
        assertFalse(order.readable(1));
        order.submit(expected(2,1,184),tasks::add,q->fail("shutdown"),e->fail());
        order.close();
        tasks.remove().run();
        assertEquals(0,order.outstanding());
        assertTrue(order.stopped());
    }

    @Test void noPriorFromUnrelatedIdentityOrMissingOi() {
        var q=expected(258,1,44);
        var ltp=expected(258,2,8);
        var p=ltp.advance(q).prior();
        assertEquals(100L,p.volume());
        assertNull(p.oi());
        assertNull(p.oiReceipt());
        assertNull(p.oiEvidence());
        for(int i=0;i<8;i++) {
            var d=new Delivery(i==0?"DHAN":"KITE",i==1?MASTER:SOURCE,2,0,0);
            var next=variant(expected(i==2?514:258,2,8),d,i==3?receipt(2).plusSeconds(86400):receipt(2),
                    i==4?SOURCE:MASTER,i==5?canonical(514):canonical(258),i==6?"BSE":"NFO",
                    i==7?"OTHER":"NFO-OPT",null,null);
            assertNull(next.advance(expected(258,1,184)).prior(),"identity dimension "+i);
        }
    }

    @Test void simultaneousCallersCannotOvertakeAClaimedQueue() throws Exception {
        var order=new QuoteOrder(64);
        var submitted=new java.util.concurrent.atomic.AtomicInteger();
        var queue=new ConcurrentLinkedQueue<Runnable>();
        var seen=new CopyOnWriteArrayList<Long>();
        var all=new CountDownLatch(20);
        try (var pool=Executors.newVirtualThreadPerTaskExecutor()) {
            var start=new CyclicBarrier(20);
            var callers=new ArrayList<Future<?>>();
            for (int i=1;i<=20;i++) {
                int index=i;
                callers.add(pool.submit(()->{
                    start.await(10,TimeUnit.SECONDS);
                    order.submit(expected(1,index,184),task->{submitted.incrementAndGet(); queue.add(task);},
                            q->{seen.add(q.evidence().delivery().frame()); all.countDown(); return true;},e->fail(e));
                    return null;
                }));
            }
            for (var caller:callers) caller.get(15,TimeUnit.SECONDS);
            assertEquals(1,submitted.get());
            assertEquals(20,order.outstanding());
            queue.remove().run();
            assertEquals(0,all.getCount());
            assertEquals(20,new HashSet<>(seen).size());
            assertEquals(0,order.outstanding());
        }
    }

    @Test void capacityRefusalCannotCancelEarlierSubmissions() {
        var order=new QuoteOrder(2);
        var tasks=new ArrayDeque<Runnable>();
        var done=new ArrayList<Long>();
        var failures=new ArrayList<RuntimeException>();
        for(int n=1;n<=3;n++) order.submit(expected(1,n,184),tasks::add,
                q->done.add(q.evidence().delivery().frame()),failures::add);
        tasks.remove().run();
        assertEquals(List.of(1L,2L),done);
        assertEquals(1,failures.size());
        assertFalse(order.readable(1));
        order.submit(expected(1,5,184),Runnable::run,q->true,failures::add);
        assertTrue(order.readable(1));
        assertEquals(0,order.outstanding());
    }
}
