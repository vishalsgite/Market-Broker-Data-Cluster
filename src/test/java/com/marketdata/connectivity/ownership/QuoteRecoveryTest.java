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
    @org.junit.jupiter.api.io.TempDir java.nio.file.Path archive;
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
            assertEquals(List.of(px(101),px(106),px(92),px(100)),
                    List.of(prior.open(),prior.high(),prior.low(),prior.close()));
            assertEquals(receipt(2),prior.receipt());
            assertEquals(receipt(2),prior.oiReceipt());
            assertEquals(prior.evidence().delivery(),prior.oiEvidence().delivery());
            assertEquals(2L,prior.evidence().delivery().frame());
            assertEquals(3L,q.evidence().delivery().frame());
            assertEquals(receipt(3),q.lastUpdated());
            assertNull(q.volume());
            assertNull(q.openInterest());
            assertNull(q.openPrice());
            var tick=f.ticks.get(1);
            assertEquals(receipt(2),tick.systemIngressTimestamp());
            assertEquals(BASE.plusSeconds(2),tick.exchangeTimestamp());
            assertEquals(1000L,tick.openInterest());
            assertEquals(200L,tick.volumeTraded());
            assertEquals(BASE.plusSeconds(2),q.evidence().exchangeFloor());
            assertEquals(px(103),next.lastPrice());
            assertEquals(px(105),f.get().lastPrice());
            verify(f.candles,times(3)).processTick(any());
            assertEquals(3,f.sent.size());
            assertEquals(3,f.ticks.size());
            if (Boolean.getBoolean("mbdc.recovery.kafka-test")) {
                CommittedTickPersistenceTest.reconcile(f.sent,f.ticks,f.db,f.owner,archive);
            }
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
    @Test void failedFullCannotBeRepairedByPriceOrQuote() throws Exception {
        try(var f=new Lab()) {
            var counters=f.owner.quoteOrder();
            f.write(f.at(1,1,184));
            var failed=f.at(1,2,184);
            f.template.lose=true;
            f.write(failed);
            f.template.lose=false;
            assertNull(f.get());
            for(int i=3;i<=6;i++) {
                f.write(f.at(1,i,i==5?44:i==4?184:8));
                assertNull(f.get());
                assertEquals(QuoteOrder.State.UNCERTAIN,counters.state(TOKEN));
            }
            assertEquals(1,f.db.queryForObject("SELECT count(*) FROM kite_quote_recovery WHERE repaired_at IS NULL",Integer.class));
            var good=f.at(1,7,184);
            var zero=variant(good,good.evidence().delivery(),good.lastUpdated(),good.evidence().masterVersion(),
                    good.canonicalInstrumentId(),"NFO","NFO-OPT",0L,0L);
            f.write(zero);
            assertEquals(zero,f.get());
            assertNull(f.get().prior());
            f.write(zero);
            f.write(failed);
            assertEquals(zero,f.get());
            assertEquals(1L,counters.outcomes().get(QuoteOrder.Outcome.DUPLICATE));
            assertEquals(1L,counters.outcomes().get(QuoteOrder.Outcome.STALE));
            assertEquals(1,f.db.queryForObject("SELECT count(*) FROM kite_quote_recovery WHERE repaired_at IS NOT NULL",Integer.class));
            // Identical coordinate, different financial payload.
            f.write(good);
            assertNull(f.get());
            assertEquals(1L,counters.outcomes().get(QuoteOrder.Outcome.IDENTITY_CONFLICT));
            f.write(f.at(1,8,184));
            assertEquals(px(108),f.get().lastPrice());
            System.out.println("R23 CONFLICT ZERO,LOST_REPLY,PARTIAL_WITHHELD,DUPLICATE,STALE,REPAIRED");
        }
    }

    @Test void pendingSurvivesGatewayAndContextReplacement() throws Exception {
        try(var f=new Lab()) {
            f.write(f.at(1,1,184));
            f.template.offline=true;
            f.write(f.at(1,2,184));
            f.template.offline=false;
            f.write(f.at(1,3,8));
            assertNull(f.get());
            QuoteAuthorityTest.revoke(f.db,f.owner);
            try (var restart=new MasterOverlapTest.Run(f.pg.getPostgresDatabase())) {
                restart.restart();
                var successor=GatewayGenerationTest.gateway(restart.db);
                successor.initialize();
                var w=QuoteAuthorityTest.cache(f.template,Runnable::run,successor);
                ReflectionTestUtils.setField(w,"mapping",restart.authority);
                assertTrue(w.getLatestQuote(TOKEN).isEmpty());
                w.updateQuoteCache(f.at(1,4,184));
                w.updateQuoteCache(f.at(1,5,8));
                assertTrue(w.getLatestQuote(TOKEN).isEmpty());
                var repaired=f.at(1,6,184);
                w.updateQuoteCache(repaired);
                assertEquals(repaired,w.getLatestQuote(TOKEN).orElseThrow());
                f.write(f.at(1,7,184));
                assertEquals(repaired,w.getLatestQuote(TOKEN).orElseThrow());
                System.out.println("R23 RESTART PENDING,OLD_FENCED,REGRESSION_WITHHELD,REPAIRED");
            }
        }
    }

    @Test void masterRollbackAndTrustedSourceReplacement() throws Exception {
        try(var f=new Lab()) {
            f.write(f.at(1,1,184));
            f.template.offline=true;
            f.write(f.at(1,2,184));
            f.template.offline=false;
            var delayed=f.at(1,6,184);
            f.m.activate(2);
            f.m.run(2);
            f.write(f.at(2,7,184));
            assertNull(f.get().prior());
            f.m.activate(1);
            f.m.run(1);
            var alias="mds:quote:"+MasterOverlapTest.expected(1);
            f.template.delete(List.of(alias,alias+":ts",alias+":authority"));
            f.write(delayed);
            f.write(f.at(1,4,184));
            assertNull(f.get());
            var back=f.at(1,8,184);
            f.write(back);
            assertEquals(back,f.get());
            f.template.offline=true;
            f.write(f.at(1,9,184));
            f.template.offline=false;
            var q=f.at(1,10,184);
            var d=new Delivery("KITE",Delivery.generationInProcess(),1,0,0);
            var next=variant(q,d,q.lastUpdated(),q.evidence().masterVersion(),q.canonicalInstrumentId(),
                    "NFO","NFO-OPT",0L,0L);
            f.write(next);
            assertEquals(next,f.get());
            f.write(back);
            assertEquals(next,f.get());
            assertEquals(1L,f.owner.quoteOrder().outcomes().get(QuoteOrder.Outcome.SOURCE_RECOVERY));
            System.out.println("R23 ABA REBOUND,PRIOR_ABSENT,OLD_WITHHELD,PROCESS_SOURCE,DELAYED_REJECTED");
        }
    }
    static void install(Lab f,UUID master,int token,int lot,boolean future) throws Exception {
        var repo=(com.marketdata.instrument.repository.InstrumentRepository)ReflectionTestUtils.getField(f.m,"repo");
        var a=MasterOverlapTest.roster(1).derivatives().getFirst();
        var sym=future?"NIFTY20270105FUT":a.tradingSymbol();
        var instrument=new Instrument(token,master,301,sym,"NIFTY",BigDecimal.ZERO,a.tickSize(),lot,
                future?InstrumentType.FUT:InstrumentType.CE,future?"NFO-FUT":"NFO-OPT","NFO",true);
        var derivative=new com.marketdata.instrument.model.DerivativeContract(token,master,a.underlying(),
                a.expiryDate(),future?null:a.strikePrice(),future?null:a.optionType(),lot,a.tickSize(),
                future?"FUTURES":a.contractType(),sym,a.exchange());
        repo.createMasterVersion(com.marketdata.instrument.model.MasterVersionRecord.createInitial(master,"fixture://new"));
        repo.persistAndActivate(master,List.of(instrument),List.of(derivative));
        f.m.run(1);
        assertTrue(f.m.authority.ready(master));
    }

    static QuoteSnapshot derivative(Lab f,int token,int n,boolean full,Long oi) {
        var q=expected(token,n,full?184:8);
        var b=f.m.authority.live(token,false).orElseThrow();
        return variant(q,q.evidence().delivery(),f.now(),b.master(),b.canonical().toString(),
                b.venue(),b.segment(),q.volume(),oi);
    }

    @Test void requalificationAndNewTokenKeepOriginalBounds() throws Exception {
        try(var f=new Lab()) {
            var id=MasterOverlapTest.expected(1);
            f.write(f.at(1,1,184));
            f.template.offline=true;
            f.write(f.at(1,2,184));
            f.template.offline=false;
            install(f,new UUID(8,1),TOKEN,70,false);
            var next=derivative(f,TOKEN,5,true,0L);
            assertEquals(id.toString(),next.canonicalInstrumentId());
            f.write(next);
            assertEquals(next,f.get());
            f.template.offline=true;
            f.write(derivative(f,TOKEN,6,true,300L));
            f.template.offline=false;
            install(f,new UUID(8,2),TOKEN+1,75,false);
            assertNull(f.get());
            f.write(derivative(f,TOKEN+1,4,true,200L));
            assertTrue(f.writer.getLatestQuote(TOKEN+1).isEmpty());
            var moved=derivative(f,TOKEN+1,7,true,600L);
            assertEquals(id.toString(),moved.canonicalInstrumentId());
            f.write(moved);
            assertEquals(moved,f.writer.getLatestQuote(TOKEN+1).orElseThrow());
            assertNull(f.get());
            install(f,new UUID(8,3),TOKEN+1,75,true);
            f.template.offline=true;
            f.write(derivative(f,TOKEN+1,8,true,400L));
            f.template.offline=false;
            f.write(derivative(f,TOKEN+1,9,false,null));
            assertTrue(f.writer.getLatestQuote(TOKEN+1).isEmpty());
            f.write(derivative(f,TOKEN+1,10,true,null));
            assertTrue(f.writer.getLatestQuote(TOKEN+1).isEmpty());
            var future=derivative(f,TOKEN+1,11,true,0L);
            f.write(future);
            assertEquals(future,f.writer.getLatestQuote(TOKEN+1).orElseThrow());
            System.out.println("R23 TOKEN SAME_MASTER_CONTENT,MOVED,SPEC_CHANGE,FUTURE_OI_ZERO,NO_HISTORY");
        }
    }

    @Test void dependencyFailuresAtTheMappingPin() throws Exception {
        try(var f=new Lab()) {
            var lookup=spy(f.m.authority);
            ReflectionTestUtils.setField(f.writer,"mapping",lookup);
            int n=5;
            for (var fault : List.of(new org.springframework.jdbc.CannotGetJdbcConnectionException("fixture"),
                    new org.springframework.dao.QueryTimeoutException("fixture"),
                    new org.springframework.dao.TransientDataAccessResourceException("fixture"))) {
                doThrow(fault).doCallRealMethod().when(lookup).live(TOKEN,true);
                f.write(f.at(1,n++,184));
                assertNull(f.get());
                assertEquals(1,f.db.queryForObject("SELECT count(*) FROM kite_quote_recovery WHERE repaired_at IS NULL",Integer.class));
                f.write(f.at(1,n++,8));
                assertNull(f.get());
                var full=f.at(1,n++,184);
                f.write(full);
                assertEquals(full,f.get());
                System.out.println("R23 DEPENDENCY "+fault.getClass().getSimpleName()+",WITHHELD,REPAIRED");
            }
            assertEquals(3L,f.owner.quoteOrder().outcomes().get(QuoteOrder.Outcome.MAPPING_UNAVAILABLE));
        }
    }

    @Test void missingIdentityAndTemporaryMappingFault() throws Exception {
        try(var f=new Lab()) {
            f.write(f.at(1,1,184));
            var missing=f.at(1,2,184).withCanonicalInstrumentId(null);
            f.write(missing);
            f.write(f.at(1,3,8));
            f.write(f.at(1,4,184));
            assertNull(f.get());
            f.write(f.at(1,5,184));
            assertEquals(px(105),f.get().lastPrice());
            var next=f.at(1,6,184);
            f.db.execute("ALTER TABLE kite_activation_binding RENAME TO hidden_binding");
            try {f.write(next);} finally {
                f.db.execute("ALTER TABLE hidden_binding RENAME TO kite_activation_binding");
            }
            f.write(f.at(1,7,8));
            assertNull(f.get());
            f.write(f.at(1,8,184));
            assertEquals(px(108),f.get().lastPrice());
            var conflict=f.at(1,9,184).withCanonicalInstrumentId(MasterOverlapTest.expected(2).toString());
            f.write(conflict);
            assertNull(f.get());
            f.write(f.at(1,10,184));
            assertEquals(px(110),f.get().lastPrice());
            var results=f.owner.quoteOrder().outcomes();
            assertTrue(results.containsKey(QuoteOrder.Outcome.MAPPING_ABSENT));
            assertTrue(results.containsKey(QuoteOrder.Outcome.MAPPING_UNAVAILABLE));
            assertTrue(results.containsKey(QuoteOrder.Outcome.IDENTITY_CONFLICT));
            assertEquals(3L,results.get(QuoteOrder.Outcome.RECOVERED));
            System.out.println("R23 BARRIER MISSING,UNAVAILABLE,CONFLICT,RECOVERED_3");
        }
    }

    private static QuoteSnapshot currentSource(int n) {
        var q=expected(TOKEN,n,n==3?8:184);
        var e=q.evidence();
        return new QuoteSnapshot(TOKEN,q.lastPrice(),null,q.volume(),q.openInterest(),q.highPrice(),q.lowPrice(),
                q.openPrice(),q.closePrice(),receipt(n),MasterOverlapTest.expected(1).toString(),
                new QuoteSnapshot.Evidence(MasterOverlapTest.roster(1).versionId(),e.exchangeTime(),e.source(),
                        new Delivery("KITE",Delivery.generationInProcess(),n,0,0),null,null,false,"NFO","NFO-OPT"),null);
    }

    public static class InterruptedOwner {
        public static void main(String[] args) throws Exception {
            var ds=new org.springframework.jdbc.datasource.DriverManagerDataSource(
                    "jdbc:postgresql://127.0.0.1:"+Integer.parseInt(args[0])+"/postgres","postgres","");
            var m=new MasterOverlapTest.Run(ds);
            var factory=new LettuceConnectionFactory("127.0.0.1",Integer.parseInt(args[1]));
            factory.afterPropertiesSet();
            // Establish the disposable peer before starting this unscheduled owner's
            // registration window. Only the second observation is a crash injection.
            try (var connection=factory.getConnection()) {
                assertEquals("PONG",connection.ping());
            }
            var owner=GatewayGenerationTest.gateway(m.db);
            owner.initialize();
            var template=new QuoteAuthorityTest.Intercept(new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,new JacksonConfig().objectMapper()));
            var jobs=new ArrayDeque<Runnable>();
            var writer=QuoteAuthorityTest.cache(template,jobs::add,owner);
            ReflectionTestUtils.setField(writer,"mapping",m.authority);
            assertTrue(owner.acceptsLiveWork());
            writer.updateQuoteCache(currentSource(1));
            assertEquals(1,jobs.size());
            jobs.remove().run();
            var initial=writer.getLatestQuote(TOKEN);
            assertTrue(initial.isPresent(), () -> "Initial quote missing before " + args[2]
                    + ", active=" + owner.acceptsLiveWork() + ", outcomes=" + owner.quoteOrder().outcomes());
            assertEquals(500L,initial.orElseThrow().openInterest());
            writer.updateQuoteCache(currentSource(2));
            assertEquals(1,jobs.size());
            if ("mutated".equals(args[2])) {
                template.afterMutation=()->Runtime.getRuntime().halt(87);
                jobs.remove().run();
                fail("Expected termination after Redis command");
            }
            if ("mapping".equals(args[2])) {
                m.db.execute("ALTER TABLE kite_activation_binding RENAME TO hidden_binding");
                jobs.remove().run();
                assertEquals(1L,owner.quoteOrder().outcomes().get(QuoteOrder.Outcome.UNRECORDED));
                assertTrue(writer.getLatestQuote(TOKEN).isEmpty());
            }
            Runtime.getRuntime().halt(87);
        }
    }

    @Test void abruptOwnerLossCannotAuthorizePartialAfterExpiry(@org.junit.jupiter.api.io.TempDir java.nio.file.Path temp) throws Exception {
        var exposed=new ArrayList<String>();
        for (var point:List.of("mapping","queued","mutated")) try(var f=new Lab()) {
            f.db.execute("UPDATE kite_master_activation SET requested_at='2025-06-12 04:23Z', mapped_at='2025-06-12 04:24Z', applied_at='2025-06-12 04:25Z'");
            QuoteAuthorityTest.revoke(f.db,f.owner);
            var cp=temp.resolve("cp");
            java.nio.file.Files.writeString(cp,"-classpath \""+System.getProperty("java.class.path").replace((char)92,'/')+"\"");
            var out=temp.resolve("child-"+point);
            var child=new ProcessBuilder(java.nio.file.Path.of(System.getProperty("java.home"),"bin","java").toString(),
                    "@"+cp,InterruptedOwner.class.getName(),""+f.pg.getPort(),""+f.redis.getMappedPort(6379),point)
                    .redirectErrorStream(true).redirectOutput(out.toFile()).start();
            try {
                assertTrue(child.waitFor(75,TimeUnit.SECONDS));
                if (child.exitValue()!=87) System.err.println(java.nio.file.Files.readString(out).lines()
                        .filter(l->l.startsWith("Exception") || l.startsWith("Caused by:")
                                || l.contains("QuoteRecoveryTest.java:") || l.contains("Quote transaction failed")
                                || l.contains("Quote cache authority unavailable")).toList());
                assertEquals(87,child.exitValue());
            } finally { if (child.isAlive()) child.destroyForcibly(); }
            if ("mapping".equals(point)) f.db.execute("ALTER TABLE hidden_binding RENAME TO kite_activation_binding");
            assertEquals(0,f.db.queryForObject("SELECT count(*) FROM kite_quote_recovery",Integer.class));
            for(boolean expire:List.of(false,true)) {
                if (expire) {
                    f.db.execute("UPDATE gateway_quote_head SET valid_until=clock_timestamp()-interval '1 s'");
                    f.db.execute("UPDATE kite_quote_clock SET valid_until=clock_timestamp()-interval '1 s'");
                    for (String key:List.of("mds:quote:token:"+TOKEN,"mds:quote:"+MasterOverlapTest.expected(1)))
                        f.template.delete(List.of(key,key+":ts",key+":authority"));
                }
                var id=f.db.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
                assertEquals(1,GatewayGenerationTest.fence(f.db,id,expire?3:2));
                var owner=GatewayGenerationTest.gateway(f.db);
                owner.initialize();
                var cache=QuoteAuthorityTest.cache(f.template,Runnable::run,owner);
                ReflectionTestUtils.setField(cache,"mapping",f.m.authority);
                assertTrue(cache.getLatestQuote(TOKEN).isEmpty());
                cache.updateQuoteCache(currentSource(3));
                var scope=new com.marketdata.observation.MarketObservation.Scope("KITE",Delivery.generationInProcess(),
                        "NFO","NFO-OPT",TOKEN,MasterOverlapTest.expected(1),MasterOverlapTest.roster(1).versionId(),
                        LocalDate.of(2025,6,12),com.marketdata.observation.MarketObservation.Role.LIVE);
                var cold=QuoteAuthorityTest.cache(f.template,Runnable::run,owner);
                ReflectionTestUtils.setField(cold,"mapping",f.m.authority);
                var visible=cache.getLatestQuote(TOKEN);
                var reads=List.of(visible.isPresent(),cache.getBoundQuote(scope).isPresent(),
                        cache.getAllL1Quotes().containsKey((long)TOKEN),cold.getLatestQuote(TOKEN).isPresent());
                System.out.printf("D2 HALT %s expired=%s exit=87 v57=0 reads=%s price=%s prior=%s%n",point,expire,reads,
                        visible.map(QuoteSnapshot::lastPrice).orElse(null),visible.map(QuoteSnapshot::prior).orElse(null));
                if (reads.contains(true)) exposed.add(point+":"+expire);
                if (expire) {
                    cache.updateQuoteCache(currentSource(5));
                    var recovery=cache.getLatestQuote(TOKEN).orElseThrow();
                    assertEquals(px(105),recovery.lastPrice());
                    assertEquals(2500L,recovery.openInterest());
                    assertNull(recovery.prior());
                }
            }
        }
        assertTrue(exposed.isEmpty(),exposed.toString());
    }

    private static boolean failure(Lab f,QuoteSnapshot q) throws Exception {
        var type=Class.forName("com.marketdata.persistence.writer.QuoteRecovery");
        return f.owner.withQuotePin(j->ReflectionTestUtils.<Boolean>invokeMethod(type,"record",j,f.m.authority,
                q,f.owner.generation(),QuoteOrder.Outcome.RETRYABLE));
    }

    @Test void delayedFailureCannotMoveTheRecoveryFrontierBack() throws Exception {
        try(var f=new Lab();var pool=Executors.newVirtualThreadPerTaskExecutor()) {
            f.db.execute("UPDATE kite_master_activation SET requested_at='2025-06-12 04:23Z', mapped_at='2025-06-12 04:24Z', applied_at='2025-06-12 04:25Z'");
            var first=currentSource(1);
            var second=currentSource(2);
            var ready=new CountDownLatch(1);
            var late=pool.submit(()->{assertTrue(ready.await(10,TimeUnit.SECONDS));return failure(f,first);});
            assertTrue(failure(f,second));
            ready.countDown();
            boolean older=late.get(10,TimeUnit.SECONDS);
            boolean retry=failure(f,second);
            boolean equal=failure(f,variant(first,first.evidence().delivery(),receipt(2),first.evidence().masterVersion(),
                    first.canonicalInstrumentId(),"NFO","NFO-OPT",100L,500L));
            var state=f.db.queryForMap("SELECT frame,incidents FROM kite_quote_recovery");
            System.out.printf("D2 V57 older=%s retry=%s lower=%s %s%n",older,retry,equal,state);
            assertAll(()->assertFalse(older),()->assertFalse(retry),()->assertFalse(equal),
                    ()->assertEquals(2L,state.get("frame")),()->assertEquals(1L,state.get("incidents")));
        }
    }

    @Test void independentBoundsAndStaleRepairRace() throws Exception {
        try(var f=new Lab();var pool=Executors.newVirtualThreadPerTaskExecutor()) {
            f.db.execute("UPDATE kite_master_activation SET requested_at='2025-06-12 04:23Z', mapped_at='2025-06-12 04:24Z', applied_at='2025-06-12 04:25Z'");
            var type=Class.forName("com.marketdata.persistence.writer.QuoteRecovery");
            var id=MasterOverlapTest.expected(1);
            var second=currentSource(2);
            assertTrue(failure(f,second));
            Object old=f.owner.withQuotePin(db->ReflectionTestUtils.invokeMethod(type,"pending",db,id));
            assertNotNull(old);
            // An older delivery has a stronger exchange floor. An independent later
            // component advances position, without authorizing a weaker time bound.
            var d=second.evidence().delivery();
            var raised=variant(currentSource(5),currentSource(1).evidence().delivery(),receipt(1),
                    second.evidence().masterVersion(),id.toString(),"NFO","NFO-OPT",100L,500L);
            var later=variant(second,new Delivery("KITE",d.generation(),2,1,2),receipt(2),
                    second.evidence().masterVersion(),id.toString(),"NFO","NFO-OPT",200L,1000L);
            var gate=new CyclicBarrier(2);
            var a=pool.submit(()->{gate.await(10,TimeUnit.SECONDS);return failure(f,raised);});
            var b=pool.submit(()->{gate.await(10,TimeUnit.SECONDS);return failure(f,later);});
            assertTrue(a.get(15,TimeUnit.SECONDS));
            assertTrue(b.get(15,TimeUnit.SECONDS));
            assertThrows(IllegalStateException.class,()->f.owner.withQuotePin(db->{
                ReflectionTestUtils.invokeMethod(type,"repaired",db,id,1L,old);
                return null;
            }));
            var row=f.db.queryForMap("SELECT * FROM kite_quote_recovery");
            assertEquals(2L,row.get("frame"));
            assertEquals(1,row.get("packet"));
            assertEquals(2,row.get("component"));
            assertEquals(3L,row.get("incidents"));
            assertNull(row.get("repaired_at"));
            assertEquals(BigDecimal.valueOf(BASE.plusSeconds(5).getEpochSecond()*1000000000L),row.get("exchange_floor_ns"));
            assertEquals(BigDecimal.valueOf(receipt(2).getEpochSecond()*1000000000L+2),row.get("receipt_ns"));
            f.write(currentSource(3));
            f.write(currentSource(4));
            assertNull(f.get());
            f.write(currentSource(6));
            assertEquals(px(106),f.get().lastPrice());
            assertEquals(1,f.db.queryForObject("SELECT count(*) FROM kite_quote_recovery q JOIN gateway_quote_head h ON q.repaired_revision=h.revision WHERE q.repaired_at IS NOT NULL",Integer.class));
            System.out.println("D2 BOUNDS receipt=2.000000002 floor=5 position=2/1/2 staleRepair=0 committed=106");
        }
    }
}
