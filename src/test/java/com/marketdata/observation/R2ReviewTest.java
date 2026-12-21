package com.marketdata.observation;

import com.marketdata.candle.aggregator.CandleAggregator;
import com.marketdata.candle.model.*;
import com.marketdata.common.models.*;
import com.marketdata.common.time.HighResolutionNanoClock;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.ingestion.model.*;
import com.marketdata.ingestion.parser.*;
import com.marketdata.instrument.model.*;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.model.*;
import com.marketdata.normalization.service.MarketDataNormalizationServiceImpl;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import com.marketdata.publishing.service.MarketDataPublishingService;
import com.marketdata.quality.anomaly.AnomalyDetector;
import com.marketdata.quality.deduplication.MemoryBoundedTickDeduplicator;
import com.marketdata.quality.metrics.QualityMetricsRecorder;
import com.marketdata.quality.quarantine.QuarantineHandler;
import com.marketdata.quality.rule.*;
import com.marketdata.quality.validator.MarketDataQualityValidatorImpl;
import com.marketdata.subscription.selection.InMemoryMarketObservationProvider;
import com.marketdata.subscription.strategy.DynamicAtmOptionStrategy;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.testcontainers.containers.GenericContainer;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.marketdata.publishing.kafka.*;
import com.marketdata.publishing.service.MarketDataPublishingServiceImpl;
import com.marketdata.publishing.circuitbreaker.*;
import com.marketdata.publishing.dlq.*;
import com.marketdata.publishing.schema.MarketEventSchemaRegistry;
import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.*;
import com.marketdata.instrument.canonical.*;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.candle.aggregator.InMemoryCandleAggregator;
import com.marketdata.candle.builder.*;
import com.marketdata.candle.correction.LateTickHandler;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;
import org.apache.kafka.clients.producer.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.nio.file.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static com.marketdata.observation.ReviewDeliveryTest.*;

@SuppressWarnings("unchecked")
public class R2ReviewTest {
    @TempDir Path dir;
    static final KafkaTopicProperties TOPICS = new KafkaTopicProperties("ticks","candle","dlq","events");

    static class Route {
        final KafkaTemplate<String,Object> kafka=mock(KafkaTemplate.class);
        final Clock clock=mock(Clock.class);
        final PublisherCircuitBreaker breaker=new PublisherCircuitBreaker(2,1000,clock);
        final AtomicInteger events=new AtomicInteger();
        final CandleAggregator candles=mock(CandleAggregator.class);
        final MarketDataNormalizationServiceImpl normalizer;
        final MarketDataPublishingServiceImpl publishing;
        final MarketDataQualityValidatorImpl quality=validator();
        final KafkaTickEventPublisher publisher;

        Route(FallbackDiskSpooler spool) {
            when(clock.instant()).thenReturn(BASE);
            var metrics=mock(PublishingMetricsRecorder.class);
            publisher=new KafkaTickEventPublisher(kafka,TOPICS,breaker,metrics,new PublishingDlqHandler(spool,metrics));
            var live=mock(LiveMarketDataProvider.class);
            when(live.current()).thenReturn(ProviderName.KITE);
            var resolver=new InMemoryInstrumentResolver();
            resolver.reloadCache(List.of(INSTRUMENT),List.of());
            var ids=mock(NumericTraceIdAllocator.class);
            when(ids.nextId()).thenReturn("1234567890");
            publishing=new MarketDataPublishingServiceImpl(publisher,mock(KafkaDurableEventPublisher.class),
                    new MarketEventSchemaRegistry(),mock(com.marketdata.candle.repository.CandleRepository.class),
                    mock(CanonicalInstrumentIdResolver.class),live,"fixture",ids,kafka,TOPICS,
                    mock(com.marketdata.historical.archive.HistoricalArchiveEventPublisher.class));
            normalizer=new MarketDataNormalizationServiceImpl(resolver,MAPPER,quality,candles,publishing,
                    mock(MarketDataMetricsFacade.class),mock(HighResolutionNanoClock.class),
                    e->events.incrementAndGet(),mock(DynamicAtmOptionStrategy.class),ids);
        }

        void fail(String mode) {
            switch(mode) {
                case "open" -> {breaker.recordFailure();breaker.recordFailure();}
                case "sync" -> doThrow(new IllegalStateException("sync")).when(kafka).send(any(ProducerRecord.class));
                case "async" -> doReturn(CompletableFuture.failedFuture(new IllegalStateException("async")))
                        .when(kafka).send(any(ProducerRecord.class));
                case "ack" -> ack();
                default -> throw new IllegalArgumentException(mode);
            }
        }
        void ack(){
            doReturn(CompletableFuture.completedFuture(receipt())).when(kafka).send(any(ProducerRecord.class));
        }
        static SendResult<String,Object> receipt(){
            var metadata=mock(RecordMetadata.class);
            when(metadata.offset()).thenReturn(7L);
            when(metadata.topic()).thenReturn("ticks");
            return new SendResult<>(new ProducerRecord<>("ticks","test"),metadata);
        }
        int sends(){
            return (int)mockingDetails(kafka).getInvocations().stream().filter(i->i.getMethod().getName().equals("send")).count();
        }
    }

    @ParameterizedTest
    @ValueSource(strings={"open","sync","async","ack"})
    void disposition(String mode)throws Exception{
        var spool=new FallbackDiskSpooler(dir.toString(),new JacksonConfig().objectMapper());
        var route=new Route(spool);
        route.fail(mode);
        var raw=pair().getFirst();
        String outcome;
        try {outcome=Boolean.toString(route.normalizer.normalizeAndRoute(raw).isSuccess());}
        catch(RuntimeException e){outcome=e.getClass().getSimpleName();}
        when(route.clock.instant()).thenReturn(BASE.plusSeconds(3));
        route.ack();
        boolean retry=route.normalizer.normalizeAndRoute(raw).isSuccess();
        System.out.printf("PROBE custody mode=%s result=%s sends=%d spool=%d local=%d retry=%s%n",
                mode,outcome,route.sends(),spool.totalSuccesses(),route.events.get(),retry);
        assertEquals(mode.equals("ack")?0:1,spool.totalSuccesses());
        assertEquals(mode.equals("open")?0:1,route.sends());
        assertFalse(retry);
        assertEquals(1,route.events.get());
        verify(route.candles).processTick(any());
    }

    static final Instant T=BASE.truncatedTo(java.time.temporal.ChronoUnit.MINUTES);

    public static List<NormalizedTick> frameAt(int second, int... volumes) {
        var time=T.plusSeconds(second);
        var frame=ByteBuffer.allocate(2+186*volumes.length).putShort((short)volumes.length);
        for(int v:volumes){
            var p=ByteBuffer.wrap(full(12000,12001,10));
            p.putInt(20,v).putInt(64,(int)time.getEpochSecond());
            frame.put(p.array(),2,186);
        }
        var packets=new KiteBinaryPacketDecoder().decode(new RawPacketEnvelope(frame.array(),0,frame.capacity(),
                0,time.plusMillis(25),"fixture"));
        return packets.stream().map(p->mapped(p).tick()).toList();
    }

    static InMemoryCandleAggregator aggregator(RollingCandleBuffer buffer,Clock clock){
        var agg=new InMemoryCandleAggregator(new TimeFrameBucketResolver(),buffer,mock(CandleIntegrityValidator.class),
                mock(LateTickHandler.class),mock(ApplicationEventPublisher.class),clock);
        ReflectionTestUtils.setField(agg,"exchangeBudgetMillis",10000L);
        return agg;
    }

    static MutableCandleBucket bucket(RollingCandleBuffer b,int minute){
        return b.getBucket(new CandleKey(257,T.plusSeconds(60L*minute),TimeFrame.ONE_MINUTE)).orElseThrow();
    }

    @ParameterizedTest
    @ValueSource(strings={"012","021","102","120","201","210","2102"})
    void volume(String order){
        var initial=frameAt(59,100,120,140);
        var next=frameAt(61,150).getFirst();
        var q=validator();
        for(var tick:initial)assertTrue(q.validate(tick,"fixture",INSTRUMENT).isValid());
        assertTrue(q.validate(next,"fixture",INSTRUMENT).isValid());
        var clock=mock(Clock.class);
        when(clock.instant()).thenReturn(T.plusSeconds(59).plusMillis(25));
        var buffer=new RollingCandleBuffer();
        var agg=aggregator(buffer,clock);
        for(char c:order.toCharArray())agg.processTick(initial.get(c-'0'));
        when(clock.instant()).thenReturn(T.plusSeconds(61).plusMillis(25));
        agg.processTick(next);
        long a=bucket(buffer,0).toImmutable(false).volume();
        long b=bucket(buffer,1).toImmutable(false).volume();
        System.out.printf("PROBE permutation=%s first=%d close=%d second=%d combined=%d%n",
                order,a,bucket(buffer,0).getLastDayVolume(),b,a+b);
        assertEquals(140,bucket(buffer,0).getLastDayVolume());
        assertEquals(40,a);
        assertEquals(10,b);
    }

    static MarketObservation.Scope scope(QuoteSnapshot q,String venue,String segment){
        return new MarketObservation.Scope("KITE",q.evidence().delivery().generation(),venue,segment,257,
                UUID.fromString(CANONICAL),MASTER,LocalDate.of(2025,6,15),MarketObservation.Role.LIVE);
    }

    @Test
    void bound(){
        var q=STORE.toQuoteSnapshot(mapped(pair().getFirst())).withCanonicalInstrumentId(CANONICAL);
        var cache=new RedisQuoteCacheWriter(mock(RedisTemplate.class),ignored->{},mock(MarketDataMetricsFacade.class));
        ((Map<Long,QuoteSnapshot>)ReflectionTestUtils.getField(cache,"l1QuoteCache")).put(257L,q);
        var results=new ArrayList<Boolean>();
        for(String venue:List.of("NFO","BSE"))for(String segment:List.of("NFO-OPT","INVALID"))
            results.add(cache.getBoundQuote(scope(q,venue,segment)).isPresent());
        System.out.println("PROBE cache="+results);
        assertEquals(List.of(true,false,false,false),results);
    }

    @Test
    void oldProjectionIsEvidenceOnly() {
        var q=STORE.toQuoteSnapshot(mapped(pair().getFirst())).withCanonicalInstrumentId(CANONICAL);
        var cache=new RedisQuoteCacheWriter(mock(RedisTemplate.class),ignored->{},mock(MarketDataMetricsFacade.class));
        var e=q.evidence();
        var unbound=new QuoteSnapshot.Evidence(e.masterVersion(),e.exchangeTime(),e.source(),e.delivery(),e.indexChangeRaw());
        var legacy=new QuoteSnapshot(257,q.lastPrice(),q.changePercent(),q.volume(),q.openInterest(),q.highPrice(),
                q.lowPrice(),q.openPrice(),q.closePrice(),q.lastUpdated(),CANONICAL,unbound,null);
        ((Map<Long,QuoteSnapshot>)ReflectionTestUtils.getField(cache,"l1QuoteCache")).put(257L,legacy);
        assertTrue(cache.getLatestQuote(257).isPresent());
        assertTrue(cache.getBoundQuote(scope(q,"NFO","NFO-OPT")).isEmpty());
        assertNull(q.withPrior(legacy).prior());
    }

    @Test
    void cutoff(){
        var m=ObservationStateTest.timeline().getFirst();
        var u=ObservationStateTest.assigned().apply(m);
        try {
            boolean allowed=u.contributesPrice(null,Duration.ofSeconds(1));
            System.out.println("PROBE nullCut="+allowed);
            assertFalse(allowed);
        }catch(RuntimeException e){
            System.out.println("PROBE nullCut="+e.getClass().getSimpleName());
            throw e;
        }
    }

    @Test void twoMinutesAllOrdersAndRedelivery() {
        var ticks=new java.util.ArrayList<>(frameAt(59,100,120,140));
        ticks.add(frameAt(61,150).getFirst());
        int schedules=0;
        for(int a=0;a<4;a++) for(int b=0;b<4;b++) for(int c=0;c<4;c++) for(int d=0;d<4;d++){
            var order=List.of(a,b,c,d);
            if(new java.util.HashSet<>(order).size()!=4)continue;
            var clock=mock(Clock.class);
            when(clock.instant()).thenReturn(T.plusSeconds(61).plusMillis(25));
            var buffer=new RollingCandleBuffer();
            var agg=aggregator(buffer,clock);
            for(int replay=0;replay<2;replay++){
                // Supply each original eligibility cutoff. No watermark has finalized either minute.
                for(int i:order){
                    when(clock.instant()).thenReturn(ticks.get(i).systemIngressTimestamp());
                    agg.processTick(ticks.get(i));
                }
                assertEquals(40,bucket(buffer,0).toImmutable(false).volume(),order.toString());
                assertEquals(10,bucket(buffer,1).toImmutable(false).volume(),order.toString());
            }
            schedules++;
        }
        assertEquals(24,schedules);
    }
}
