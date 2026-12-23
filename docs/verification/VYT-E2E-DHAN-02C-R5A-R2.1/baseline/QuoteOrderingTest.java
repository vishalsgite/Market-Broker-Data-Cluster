package com.marketdata.connectivity.ownership;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.observation.Delivery;
import com.marketdata.observation.MarketObservation;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.testcontainers.containers.GenericContainer;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.Executor;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

import com.marketdata.ingestion.model.*;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.model.*;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.quality.deduplication.MemoryBoundedTickDeduplicator;
import com.marketdata.subscription.selection.InMemoryMarketObservationProvider;
import com.marketdata.ingestion.service.MarketDataIngestionServiceImpl;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.common.time.HighResolutionNanoClock;
import com.marketdata.normalization.service.MarketDataNormalizationServiceImpl;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.quality.validator.MarketDataQualityValidator;
import com.marketdata.quality.model.QualityCheckResult;
import com.marketdata.publishing.service.MarketDataPublishingService;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.subscription.strategy.DynamicAtmOptionStrategy;
import com.marketdata.candle.aggregator.CandleAggregator;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.instrument.canonical.*;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.writer.*;
import com.marketdata.quality.validator.MarketDataQualityValidatorImpl;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import java.util.concurrent.*;
import java.nio.ByteBuffer;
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
}
