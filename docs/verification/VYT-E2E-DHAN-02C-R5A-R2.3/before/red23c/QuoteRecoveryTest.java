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

import com.marketdata.instrument.service.MasterOverlapTest;
import com.marketdata.instrument.kite.KiteMappingAuthority;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.publishing.service.MarketDataPublishingServiceImpl;
import com.marketdata.publishing.kafka.KafkaTickEventPublisher;
import com.marketdata.publishing.model.*;
import com.marketdata.common.models.NormalizedTick;
import org.springframework.test.util.ReflectionTestUtils;
import static com.marketdata.connectivity.ownership.QuoteOrderingTest.*;

class QuoteRecoveryTest {
    static final int TOKEN=50001;
    static QuoteSnapshot sample(int i, String mode) {
        boolean change=i>1;
        boolean index=mode.equals("index");
        var source=change && mode.equals("generation")?new UUID(2,8):SOURCE;
        var master=change && (mode.equals("new") || mode.equals("master"))?new UUID(75,7):MASTER;
        return new QuoteSnapshot(TOKEN,px(101),null,index?null:100L,index?null:500L,
                px(105),px(93),px(100),px(99),receipt(i),canonical(mode.equals("new")&&change?2:1),
                new QuoteSnapshot.Evidence(master,BASE.plusSeconds(i),TimestampSource.EXCHANGE_WIRE,
                        new Delivery("KITE",source,i,0,0),null,null,false,
                        index?"NSE":"NFO",index?"INDICES":"NFO-OPT"),null);
    }
    @Test void originalHundredCallbacks() {
        var counts=new ArrayList<Integer>();
        for(String mode:List.of("stable","index","master","new","generation")) {
            var order=new QuoteOrder(10);
            order.submit(sample(1,mode),Runnable::run,q->{throw new IllegalStateException();},e->{});
            var seen=new ArrayList<QuoteSnapshot>();
            for(int n=2;n<=101;n++) order.submit(sample(n,mode),Runnable::run,seen::add,e->{});
            System.out.printf("R23 CALLBACK %s,%d,%s,%s%n",mode,seen.size(),order.state(TOKEN),order.readable(TOKEN));
            counts.add(seen.size());
        }
        // A standalone callback has no independent authority for replacement identities.
        assertEquals(List.of(100,100,0,0,0),counts);
    }

    static final class Lab implements AutoCloseable {
        final GenericContainer<?> redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
        final EmbeddedPostgres pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").start();
        final MasterOverlapTest.Run m;
        final JdbcTemplate db;
        final LiveGatewayOwnership owner;
        final LettuceConnectionFactory factory;
        final QuoteAuthorityTest.Intercept template;
        final Dispatch dispatch=new Dispatch();
        final AnnotationConfigApplicationContext app=new AnnotationConfigApplicationContext();
        final RedisQuoteCacheWriter writer;
        final InMemoryInstrumentResolver resolver=new InMemoryInstrumentResolver();
        final List<RawPacketEnvelope> buffer=new ArrayList<>();
        final MarketDataIngestionServiceImpl ingress;
        final MarketDataNormalizationServiceImpl service;
        final List<TickEntity> ticks=new ArrayList<>();
        final List<MarketEventEnvelope<NormalizedTick>> sent=new ArrayList<>();
        final CandleAggregator candles=mock(CandleAggregator.class);
        Runnable afterSend=()->{};
        boolean dated;
        Lab() throws Exception {
            redis.start();
            MasterOverlapTest.migrate(new JdbcTemplate(pg.getPostgresDatabase()));
            m=new MasterOverlapTest.Run(pg.getPostgresDatabase());
            db=m.db;
            m.activate(1);
            m.run(1);
            resolver.reloadCache(MasterOverlapTest.roster(1).instruments(),MasterOverlapTest.roster(1).derivatives());
            owner=GatewayGenerationTest.gateway(db);
            owner.initialize();
            factory=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));
            factory.afterPropertiesSet();
            template=new QuoteAuthorityTest.Intercept(new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,new JacksonConfig().objectMapper()));
            var metrics=mock(MarketDataMetricsFacade.class);
            var ring=mock(IngestionRingBuffer.class);
            when(ring.offer(any())).thenAnswer(i->buffer.add(i.getArgument(0)));
            ingress=new MarketDataIngestionServiceImpl(ring,mock(IngestionMetricsRecorder.class),owner);
            var unit=new SegmentPriceUnitConverter();
            var mapper=new DefaultTickNormalizationMapper(unit,new VolumeAndOiNormalizer(),
                    new ExchangeTimestampNormalizer(),new DepthNormalizationMapper(unit));
            var ids=mock(NumericTraceIdAllocator.class);
            when(ids.nextId()).thenReturn("1234567890");
            var validator=new MarketDataQualityValidatorImpl(List.of(),
                    mock(com.marketdata.quality.anomaly.AnomalyDetector.class),
                    mock(com.marketdata.quality.deduplication.TickDeduplicator.class),
                    mock(com.marketdata.quality.quarantine.QuarantineHandler.class),
                    mock(com.marketdata.quality.metrics.QualityMetricsRecorder.class));
            var beans=app.getBeanFactory();
            beans.registerSingleton("liveGatewayOwnership",owner);
            beans.registerSingleton("redisTemplate",template);
            beans.registerSingleton("virtualThreadExecutor",dispatch);
            beans.registerSingleton("metrics",metrics);
            beans.registerSingleton("mappingAuthority",m.authority);
            beans.registerSingleton("mappings",m.delegate);
            var sink=mock(MarketDataPersistenceWriter.class);
            doAnswer(i->{ticks.add(i.getArgument(0));return null;}).when(sink).bufferTickForPersistence(any());
            beans.registerSingleton("custody",sink);
            app.register(RedisQuoteCacheWriter.class,DefaultPersistenceEntityMapper.class,
                    PersistenceEventListener.class,LiveMarketDataProvider.class,CanonicalInstrumentIdResolver.class);
            app.refresh();
            writer=app.getBean(RedisQuoteCacheWriter.class);
            var kafka=mock(KafkaTickEventPublisher.class);
            when(kafka.publish(any())).thenAnswer(i->{
                sent.add(i.getArgument(0));
                afterSend.run();
                return CompletableFuture.completedFuture(mock(PublishReceipt.class));
            });
            var pub=new MarketDataPublishingServiceImpl(kafka,null,
                    mock(com.marketdata.publishing.schema.MarketEventSchemaRegistry.class),null,
                    app.getBean(CanonicalInstrumentIdResolver.class),app.getBean(LiveMarketDataProvider.class),
                    "fixture",ids,null,mock(com.marketdata.config.kafka.KafkaTopicProperties.class),null);
            service=new MarketDataNormalizationServiceImpl(resolver,mapper,validator,candles,pub,metrics,
                    mock(HighResolutionNanoClock.class),app,mock(DynamicAtmOptionStrategy.class),ids);
            ReflectionTestUtils.setField(service,"mapping",m.authority);
        }
        Instant now() { return db.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class).toInstant(); }
        boolean send(int n) {
            ingress.handleCapturedFrame(frame(TOKEN,n,n==3?8:184),"loopback",1,receipt(n),new Delivery.Capture(SOURCE,n));
            var packet=new KiteBinaryPacketDecoder().decode(buffer.removeFirst()).getFirst();
            return service.normalizeAndRoute(packet).isSuccess();
        }
        QuoteSnapshot at(int id,int n,int bytes) {
            var q=expected(TOKEN,n,bytes);
            var e=q.evidence();
            return new QuoteSnapshot(TOKEN,q.lastPrice(),null,q.volume(),q.openInterest(),q.highPrice(),q.lowPrice(),
                    q.openPrice(),q.closePrice(),dated?receipt(n):now(),MasterOverlapTest.expected(id).toString(),
                    new QuoteSnapshot.Evidence(MasterOverlapTest.roster(id).versionId(),e.exchangeTime(),e.source(),
                            e.delivery(),null,null,false,"NFO","NFO-OPT"),null);
        }
        void write(QuoteSnapshot q) throws Exception {writer.updateQuoteCache(q);dispatch.release("1");}
        QuoteSnapshot get() {return writer.getLatestQuote(TOKEN).orElse(null);}
        public void close() throws Exception {
            app.close();dispatch.close();factory.destroy();m.close();redis.close();pg.close();
        }
    }
    @Test void interruptedSecondLookupAfterValidation() throws Exception {
        try(var f=new Lab()) {
            // Use an explicitly dated synthetic decision for the nanosecond receipt vector.
            f.db.execute("UPDATE kite_master_activation SET requested_at='2025-06-12 04:23Z', mapped_at='2025-06-12 04:24Z', applied_at='2025-06-12 04:25Z'");
            f.dated=true;
            assertTrue(f.send(1));
            f.dispatch.release("1");
            assertNotNull(f.get());
            f.afterSend=()->f.db.execute("ALTER TABLE kite_activation_binding RENAME TO hidden_binding");
            assertTrue(f.send(2));
            f.afterSend=()->{};
            f.db.execute("ALTER TABLE hidden_binding RENAME TO kite_activation_binding");
            f.dispatch.release("1");
            assertTrue(f.send(3));
            f.dispatch.release("1");
            var q=f.get();
            var prior=q==null?null:q.prior();
            var k=f.sent.get(1).metadata().canonicalInstrumentId();
            var sql=f.ticks.get(1).canonicalInstrumentId();
            System.out.printf("R23 MAP %s,%s,%s,%s,%s,%s,%s,%s%n",k,sql,
                    q==null?null:q.lastPrice(),prior==null?null:prior.oi(),prior==null?null:prior.volume(),
                    q==null?null:q.evidence().exchangeFloor(),f.writer.publicationState(TOKEN),f.owner.quoteOrder().failures());
            f.write(f.at(1,4,184));
            var next=f.get();
            f.write(f.at(1,5,184));
            System.out.printf("R23 PRICES %s,%s%n",next==null?null:next.lastPrice(),f.get().lastPrice());
            assertEquals(MasterOverlapTest.expected(1).toString(),k);
            assertEquals(k,sql);
            assertNotNull(prior);
            assertEquals(1000L,prior.oi());
            assertEquals(200L,prior.volume());
            assertEquals(BASE.plusSeconds(2),q.evidence().exchangeFloor());
            assertEquals(px(103),next.lastPrice());
            assertEquals(px(105),f.get().lastPrice());
            verify(f.candles,times(3)).processTick(any());
            assertEquals(3,f.sent.size());
            assertEquals(3,f.ticks.size());
        }
    }
    @Test void qualifiedReassignmentRepairsOnlyNewContract() throws Exception {
        try(var f=new Lab()) {
            f.write(f.at(1,1,184));
            f.template.offline=true;
            f.write(f.at(1,2,184));
            f.template.offline=false;
            assertNull(f.get());
            f.m.activate(2);
            f.m.run(2);
            var b=f.at(2,5,184);
            f.write(b);
            System.out.printf("R23 SUCCESSOR %s,%s%n",f.writer.publicationState(TOKEN),b.equals(f.get()));
            assertEquals(b,f.get());
        }
    }
    @Test void instrumentFamiliesThroughManagedCache() throws Exception {
        try(var f=new Lab()) {
            var v=new UUID(111,222);
            var repo=(com.marketdata.instrument.repository.InstrumentRepository)ReflectionTestUtils.getField(f.m,"repo");
            var rows=new ArrayList<Instrument>();
            for(int i=1;i<=3;i++) {
                String sym=i==1?"NIFTY 50":i==2?"INDIA VIX":"EQUITY";
                rows.add(new Instrument(60000+i,v,i,sym,sym,BigDecimal.ZERO,i<3?BigDecimal.ZERO:px(1),
                        i<3?0:1,i<3?InstrumentType.INDEX:InstrumentType.EQ,i<3?"INDICES":"NSE","NSE",true));
            }
            repo.createMasterVersion(com.marketdata.instrument.model.MasterVersionRecord.createInitial(v,"fixture://indices"));
            repo.persistAndActivate(v,rows,List.of());
            f.m.run(1);
            var outcomes=new ArrayList<Boolean>();
            for(var row:rows) {
                long token=row.instrumentToken();
                var id=f.m.authority.live(token,false).orElseThrow().canonical();
                for(int j=1;j<=2;j++) {
                    f.template.offline=j==1;
                    f.write(new QuoteSnapshot(token,px(100+j),null,row.instrumentType()==InstrumentType.EQ?0L:null,null,
                            px(106),px(92),px(99),px(98),f.now(),id.toString(),
                            new QuoteSnapshot.Evidence(v,BASE.plusSeconds(j),TimestampSource.EXCHANGE_WIRE,
                                    new Delivery("KITE",SOURCE,j,0,0),null,null,false,"NSE",row.segment()),null));
                }
                var got=f.writer.getLatestQuote(token);
                outcomes.add(got.isPresent());
                System.out.printf("R23 FAMILY %d,%s,%s%n",token,f.writer.publicationState(token),got.isPresent());
                got.ifPresent(q->{assertNull(q.openInterest());assertEquals(px(102),q.lastPrice());});
            }
            assertEquals(List.of(true,true,true),outcomes);
        }
    }
}
