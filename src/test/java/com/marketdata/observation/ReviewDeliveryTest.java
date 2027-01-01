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

class ReviewDeliveryTest {
    static final Instant BASE=Instant.ofEpochSecond(1750000000);
    static final UUID MASTER=new UUID(1,22);
    static final String CANONICAL=new UUID(7,27).toString();
    static final Instrument INSTRUMENT=new Instrument(257,MASTER,55,"FIXTURE","NIFTY",
            BigDecimal.ZERO,new BigDecimal("0.05"),25,InstrumentType.CE,"NFO-OPT","NFO",true);
    static final SegmentPriceUnitConverter PRICE=new SegmentPriceUnitConverter();
    static final DefaultTickNormalizationMapper MAPPER=new DefaultTickNormalizationMapper(PRICE,
            new VolumeAndOiNormalizer(),new ExchangeTimestampNormalizer(),new DepthNormalizationMapper(PRICE));
    static final DefaultPersistenceEntityMapper STORE=new DefaultPersistenceEntityMapper();

    static MarketDataQualityValidatorImpl validator(){
        return new MarketDataQualityValidatorImpl(List.of(new MonotonicVolumeRule(),new MarketDepthIntegrityRule(),
                new OpenInterestSanityRule()),mock(AnomalyDetector.class),new MemoryBoundedTickDeduplicator(),
                mock(QuarantineHandler.class),mock(QualityMetricsRecorder.class));
    }

    static byte[] full(int bid,int price,int seconds){
        var buf=ByteBuffer.wrap(KiteObservationTest.frame(184));
        buf.putInt(8,price).putInt(64,(int)BASE.getEpochSecond()+seconds);
        for(int i=0;i<5;i++){
            buf.putInt(72+i*12,bid-i);
            buf.putInt(132+i*12,12700+i);
        }
        return buf.array();
    }

    @Test
    void offGridPremiumCannotEnterTheDeliveryWindow() {
        var quality = validator();
        var invalid = event(full(12000,12001,10),10).tick();
        assertEquals(new BigDecimal("120.01"), invalid.lastPrice());
        assertFalse(quality.validate(invalid,"fixture",INSTRUMENT).isValid());
        var valid = event(full(12000,12005,10),10).tick();
        assertTrue(quality.validate(valid,"fixture",INSTRUMENT).isValid());
    }

    // Vary the book independently of the on-grid trade price.
    static List<RawQuotePacket> pair(){
        var b=ByteBuffer.allocate(374).putShort((short)2);
        for(int i=0;i<2;i++) b.put(full(12000+i,12005,10),2,186);
        return new KiteBinaryPacketDecoder().decode(new RawPacketEnvelope(b.array(),0,b.capacity(),0,BASE.plusSeconds(10),"one"));
    }

    static EnrichedNormalizedEvent event(byte[] frame,int second) {
        var time=BASE.plusSeconds(second);
        var raw=new KiteBinaryPacketDecoder().decode(new RawPacketEnvelope(frame,0,frame.length,0,time,"one")).getFirst();
        return mapped(raw);
    }

    static EnrichedNormalizedEvent mapped(RawQuotePacket p){
        return MAPPER.mapToNormalizedEvent(p,INSTRUMENT,p.origin().receivedAt());
    }

    @Test
    void clampedEvidenceKeepsWireButNeverQualifiesExchangeBars() {
        var event=event(full(12000,12500,100),10);
        var wire=event.tick().wireObservation();
        var scope=new MarketObservation.Scope("KITE",wire.delivery().generation(),"NFO","NFO-OPT",257,
                UUID.fromString(CANONICAL),MASTER,LocalDate.of(2025,6,15),MarketObservation.Role.LIVE);
        var projected=event.observation(scope,BASE.plusSeconds(11));
        assertEquals(TimestampSource.CLAMPED_SKEW,event.tick().timestampSource());
        assertEquals(BASE.getEpochSecond()+100,wire.fields().exchangeSeconds());
        assertNull(projected.clocks().exchange());
        var state=new TemporalMarketState(1);
        state.assign(scope);
        assertFalse(state.apply(projected).contributesPrice(BASE.plusSeconds(11),Duration.ofSeconds(1)));
    }

    @Test
    void windowRetiresCoordinatesAndFencesOwners() {
        var recent=new DeliveryWindow<Integer>(3);
        var gen=new UUID(3,4);
        for(int i:new int[]{1,3,2,4,5}){
            var key=new Delivery("X",gen,i,0,0);
            assertEquals(DeliveryWindow.Status.NEW,recent.inspect(key,i,Objects::equals));
            recent.record(key,i);
        }
        assertEquals(3,recent.retained());
        assertEquals(DeliveryWindow.Status.EXPIRED,recent.inspect(new Delivery("X",gen,1,0,0),1,Objects::equals));
        assertEquals(DeliveryWindow.Status.REPEAT,recent.inspect(new Delivery("X",gen,3,0,0),3,Objects::equals));
        assertEquals(DeliveryWindow.Status.CONFLICT,recent.inspect(new Delivery("X",gen,3,0,0),33,Objects::equals));
        for(var key:Arrays.asList(null,new Delivery("Y",gen,6,0,0),new Delivery("X",MASTER,6,0,0)))
            assertEquals(DeliveryWindow.Status.FENCED,recent.inspect(key,6,Objects::equals));
        var v=validator();
        var packets=pair();
        var a=mapped(packets.getFirst()).tick();
        var b=mapped(packets.getLast()).tick();
        var c=event(full(12002,12005,10),10).tick();
        for(var tick:List.of(a,b,c))assertTrue(v.validate(tick,"fixture",INSTRUMENT).isValid());
        assertFalse(v.validate(a,"fixture",INSTRUMENT).isValid());
        var altered=new NormalizedTick(a.instrumentToken(),a.systemIngressTimestamp(),a.lastPrice(),
                a.lastTradedQuantity(),a.totalVolume(),a.averagePrice(),a.openInterest(),a.oiDayHigh(),a.oiDayLow(),
                a.exchangeTimestamp(),a.timestampSource(),b.marketDepth(),a.totalBuyQuantity(),a.totalSellQuantity(),
                a.lastTradedTimestamp(),a.wireObservation());
        assertFalse(v.validate(altered,"fixture",INSTRUMENT).isValid());
    }

    @Test
    void foreignProviderCannotAcquireLiveAlias() {
        var owner=mock(com.marketdata.instrument.canonical.LiveMarketDataProvider.class);
        when(owner.current()).thenReturn(com.marketdata.instrument.canonical.ProviderName.DHAN);
        var resolver=mock(com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver.class);
        var cache=mock(RedisQuoteCacheWriter.class);
        var custody=mock(com.marketdata.persistence.writer.MarketDataPersistenceWriter.class);
        var listener=new com.marketdata.persistence.writer.PersistenceEventListener(STORE,cache,custody,
                resolver,owner,mock(MarketDataMetricsFacade.class));
        listener.onNormalizedMarketEvent(mapped(pair().getFirst()));
        verifyNoInteractions(cache,resolver);
        verify(custody).bufferTickForPersistence(argThat(t->t.canonicalInstrumentId()==null));
    }

    @Test
    void nonAdjacentRetry() {
        var packets=pair();
        var feed=new InMemoryMarketObservationProvider();
        var ids=mock(NumericTraceIdAllocator.class);
        when(ids.nextId()).thenReturn("1234567890");
        var publisher=mock(MarketDataPublishingService.class);
        when(publisher.publishNormalizedTick(any(),anyString())).thenReturn(CompletableFuture.completedFuture(null));
        var resolver=new InMemoryInstrumentResolver();
        resolver.reloadCache(List.of(INSTRUMENT),List.of());
        var candles=mock(CandleAggregator.class);
        ApplicationEventPublisher events=e->feed.onAccepted((EnrichedNormalizedEvent)e);
        var service=new MarketDataNormalizationServiceImpl(resolver,MAPPER,validator(),candles,publisher,
                mock(MarketDataMetricsFacade.class),mock(HighResolutionNanoClock.class),events,
                mock(DynamicAtmOptionStrategy.class),ids);
        var direct=new InMemoryMarketObservationProvider();
        var bucket=new MutableCandleBucket(257,BASE,BASE.plusSeconds(60),TimeFrame.ONE_MINUTE);
        int accepted=0;
        for(int i:new int[]{0,1,0}){
            var p=packets.get(i);
            var t=mapped(p).tick();
            direct.onTick(t);
            if(service.normalizeAndRoute(p).isSuccess())accepted++;
            bucket.tryUpdateWithTick(t.lastPrice(),t.totalVolume(),t.openInterest(),t.exchangeTimestamp(),
                    t.systemIngressTimestamp(),t.wireObservation().delivery());
        }
        var bid=feed.latest(257).orElseThrow().bestBid();
        var isolated=direct.latest(257).orElseThrow().bestBid();
        System.out.println("PROBE R1-03 accepted="+accepted+" bid="+bid+" direct="+isolated+" count="+bucket.getTickCount());
        assertEquals(2,accepted);
        assertEquals(new BigDecimal("120.01"),bid);
        assertEquals(bid,isolated);
        assertEquals(2,bucket.getTickCount());
        verify(candles,times(2)).processTick(any());
        verify(publisher,times(2)).publishNormalizedTick(any(),anyString());
    }

    static RedisQuoteCacheWriter writer(RedisTemplate<String,Object> rt){
        return new RedisQuoteCacheWriter(rt,Runnable::run,mock(MarketDataMetricsFacade.class));
    }

    @Test
    void redisWatermarkAndPromotion(){
        try(var redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379)){
            redis.start();
            var factory=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));
            factory.afterPropertiesSet();
            try{
                var rt=new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,new JacksonConfig().objectMapper());
                var cache=writer(rt);
                var validate=validator();
                var last=KiteObservationTest.word(8,4,12600);
                var results=new ArrayList<Boolean>();
                for(var e:List.of(event(full(12000,12500,10),10),event(last,11),event(full(9700,9900,5),12))){
                    results.add(validate.validate(e.tick(),"fixture",INSTRUMENT).isValid());
                    cache.updateQuoteCache(STORE.toQuoteSnapshot(e));
                }
                var hot=cache.getLatestQuote(257).orElseThrow().lastPrice();
                var cold=writer(rt).getLatestQuote(257).orElseThrow().lastPrice();
                System.out.println("PROBE R1-01 normalized L1="+hot+" cold="+cold+" validator="+results);
                rt.delete(rt.keys("mds:quote:*"));
                var mapping=writer(rt);
                for(int j=0;j<=100;j++){
                    var q=STORE.toQuoteSnapshot(event(full(9600,10000+j,20+j),20+j));
                    mapping.updateQuoteCache(j==0?q:q.withCanonicalInstrumentId(CANONICAL));
                }
                var winner=mapping.getLatestQuote(257).orElseThrow();
                var restarted=writer(rt).getLatestQuote(257).orElseThrow();
                System.out.println("PROBE R1-05 winner="+winner.lastPrice()+" mapped="+(winner.canonicalInstrumentId()!=null)
                        +" cold="+restarted.lastPrice());
                assertAll(()->assertEquals(new BigDecimal("126.00"),hot),()->assertEquals(hot,cold),
                        ()->assertEquals(List.of(true,true,false),results),
                        ()->assertEquals(new BigDecimal("101.00"),winner.lastPrice()),
                        ()->assertEquals(CANONICAL,winner.canonicalInstrumentId()),
                        ()->assertEquals(winner.lastPrice(),restarted.lastPrice()));
                var generation=winner.evidence().delivery().generation();
                var session=BASE.atZone(com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID).toLocalDate();
                for(var version:List.of(MASTER,generation)){
                    for(var date:List.of(session,session.plusDays(1))){
                        var scope=new MarketObservation.Scope("KITE",generation,"NFO","NFO-OPT",257,
                                UUID.fromString(CANONICAL),version,date,MarketObservation.Role.LIVE);
                        assertEquals(version.equals(MASTER)&&session.equals(date),writer(rt).getBoundQuote(scope).isPresent());
                    }
                }
                var loss=STORE.toQuoteSnapshot(event(last,121));
                mapping.updateQuoteCache(loss);
                assertTrue(mapping.getLatestQuote(257).isEmpty());
                assertTrue(writer(rt).getLatestQuote(257).isEmpty());
                var different=STORE.toQuoteSnapshot(event(last,122)).withCanonicalInstrumentId(MASTER.toString());
                mapping.updateQuoteCache(different);
                assertTrue(mapping.getAllL1Quotes().isEmpty());
                var restored=STORE.toQuoteSnapshot(event(last,123)).withCanonicalInstrumentId(CANONICAL);
                mapping.updateQuoteCache(restored);
                assertNull(writer(rt).getLatestQuote(257).orElseThrow().prior());
                rt.delete(rt.keys("mds:quote:*"));
                var writes=new ArrayList<Runnable>();
                var async=new RedisQuoteCacheWriter(rt,writes::add,mock(MarketDataMetricsFacade.class));
                async.updateQuoteCache(loss);
                async.updateQuoteCache(restored);
                writes.reversed().forEach(Runnable::run);
                assertEquals(CANONICAL,writer(rt).getLatestQuote(257).orElseThrow().canonicalInstrumentId());
                System.out.println("PROBE canonical loss=hidden different=hidden restored=qualified reversed=qualified");
            }finally{factory.destroy();}
        }
    }
}
