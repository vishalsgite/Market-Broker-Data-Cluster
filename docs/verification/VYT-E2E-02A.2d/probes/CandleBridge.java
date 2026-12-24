package com.marketdata.persistence.writer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.correction.outbox.JdbcCandleCorrectionOutboxRepository;
import com.marketdata.candle.reconstruction.*;
import com.marketdata.candle.repository.JdbcCandleRepository;
import com.marketdata.candle.validator.DefaultCandleIntegrityValidator;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.connectivity.ownership.*;
import com.marketdata.historical.archive.*;
import com.marketdata.ingestion.parser.*;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.normalization.mapper.DefaultTickNormalizationMapper;
import com.marketdata.observation.Delivery;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import com.marketdata.publishing.model.*;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.util.ReflectionTestUtils;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Synthetic reference inputs. Real delivery registry, consumer, reducer and archive intent. */
public final class CandleBridge {
    static final Instant START=Instant.parse("2026-12-15T04:30:00Z");
    static final Instant FIRST=START.plusSeconds(960);
    static final UUID ID=new UUID(55,72);
    static final String TOPIC="custody-replay-fixture";
    static final int[] PRICE={99,100,102,105,103,104};
    static final ObjectMapper JSON=new ObjectMapper().findAndRegisterModules()
            .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    static String event(int index) throws Exception {
        var at=START.plusSeconds(index==0?59:69+index);
        int stamp=Math.toIntExact(at.getEpochSecond());
        var receipt=at.plusNanos(123456789);
        var bytes=ByteBuffer.wrap(KiteObservationTest.frame(184));
        bytes.putInt(4,258).putInt(8,PRICE[index]*100).putInt(20,100+2*index).putInt(48,stamp)
                .putInt(52,499+index).putInt(56,510).putInt(60,450).putInt(64,stamp);
        bytes.putInt(32,10000).putInt(36,10500).putInt(40,9900).putInt(44,9800);
        var raw=new RawPacketEnvelope(bytes.array(),0,bytes.capacity(),index,receipt,"local",
                new Delivery.Capture(new UUID(40,72),index+1));
        var mapper=(DefaultTickNormalizationMapper)ReflectionTestUtils.getField(KiteObservationTest.class,"MAPPER");
        var instrument=new Instrument(258,new UUID(11,12),1,"SYNFUT","NIFTY",BigDecimal.ZERO,
                new BigDecimal("0.05"),1,InstrumentType.FUT,"NFO-FUT","NFO",true);
        var tick=mapper.mapToNormalizedEvent(new KiteBinaryPacketDecoder().decode(raw).getFirst(),instrument,receipt).tick();
        assertEquals(receipt,tick.systemIngressTimestamp());
        assertEquals(PRICE[index],tick.lastPrice().intValueExact());
        var meta=EventMetadata.create(EventType.TICK_NORMALIZED,258,"1234567890",
                "isolated"+EventMetadata.livePersistenceSuffix(ProviderName.KITE),ID.toString());
        return JSON.writeValueAsString(new MarketEventEnvelope<>(meta,tick));
    }

    public static void main(String[] args) throws Exception {
        var fixture=Class.forName("com.marketdata.candle.reconstruction.CommittedCandleReconstructionPostgresTest");
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
        broker.afterPropertiesSet();
        ReflectionTestUtils.invokeMethod(fixture,"startPostgres");
        try {
            var constructor=fixture.getDeclaredConstructor();
            constructor.setAccessible(true);
            var f=constructor.newInstance();
            ReflectionTestUtils.invokeMethod(f,"resetDisposableFixture");
            var db=(JdbcTemplate)ReflectionTestUtils.getField(f,"jdbc");
            for(String version:List.of("V38","V45","V50","V52","V54","V58","V59")) {
                try(var files=Files.newDirectoryStream(Path.of("src/main/resources/db/migration"),version+"__*.sql")) {
                    db.execute(Files.readString(files.iterator().next()));
                }
            }
            var manager=(DataSourceTransactionManager)ReflectionTestUtils.getField(f,"manager");
            var store=(CommittedCandleStore)ReflectionTestUtils.getField(f,"store");
            var outbox=(JdbcCandleCorrectionOutboxRepository)ReflectionTestUtils.getField(f,"outbox");
            var ticks=(JdbcTimescaleTickRepository)ReflectionTestUtils.getField(f,"ticks");
            var named=new NamedParameterJdbcTemplate(db);
            var mappings=mock(CanonicalInstrumentMappingService.class);
            when(mappings.historicalCoverage(eq(ProviderName.KITE),eq(258L),any(Instant.class),any(Instant.class)))
                    .thenReturn(MappingCoverageResult.fullyResolved(ID));
            var instruments=mock(CanonicalInstrumentRepository.class);
            when(instruments.findById(ID)).thenReturn(Optional.of(new CanonicalInstrument(
                    ID,InstrumentClass.FUTURE,"NIFTY",LocalDate.of(2026,12,29),null,null,"NFO","NFO-FUT",
                    1,new BigDecimal("0.05"),"SYNFUT",CanonicalInstrumentStatus.ACTIVE,null,null,START,START)));
            var provider=new LiveMarketDataProvider();
            var archive=new HistoricalArchiveEventPublisher(mappings,instruments,provider,
                    new JdbcHistoricalArchiveOutboxRepository(named,JSON),null);
            var bootstrap=broker.getBrokersAsString();
            var properties=new KafkaProperties();
            properties.setBootstrapServers(List.of(bootstrap));
            var topics=new KafkaTopicProperties(TOPIC,"candles","quality","system");
            var partition=new org.apache.kafka.common.TopicPartition(TOPIC,0);
            try(var admin=Admin.create(Map.of("bootstrap.servers",bootstrap));
                var sender=new KafkaProducer<String,String>(Map.of("bootstrap.servers",bootstrap,
                        "acks","all"),new StringSerializer(),new StringSerializer())) {
                var topicId=admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10,TimeUnit.SECONDS).get(TOPIC).topicId();
                var events=new ArrayList<String>();
                for(int i=0;i<6;i++)events.add(event(i));
                var owner=GatewayGenerationTest.gateway(db);
                owner.initialize();
                owner.coverageLost();
                int physical=0;
                for (int stage=0;stage<2;stage++) {
                    for(int i:stage==0?List.of(0,1,2,4,5):List.of(3,3)) {
                        var record=new ProducerRecord<>(TOPIC,ID.toString(),events.get(i));
                        assertEquals(physical++,sender.send(record).get(15,TimeUnit.SECONDS).offset());
                    }
                    if (stage==1) {
                        var id=db.queryForObject("SELECT owner_id FROM live_gateway_ownership",UUID.class);
                        assertEquals(1,GatewayGenerationTest.fence(db,id,owner.generation()));
                        owner=GatewayGenerationTest.gateway(db);
                        owner.initialize();
                    }
                    owner.checkRegistration();
                    var listener=new CommittedTickPersistence().committedTickPersistenceListener(
                            properties,topics,admin,owner,provider,JSON,new DefaultPersistenceEntityMapper(),
                            ticks,manager,topicId.toString());
                    listener.start();
                    try {
                        long limit=System.nanoTime()+TimeUnit.SECONDS.toNanos(35);
                        for (;;) {
                            var ack=admin.listConsumerGroupOffsets(listener.getGroupId())
                                    .partitionsToOffsetAndMetadata().get(5,TimeUnit.SECONDS).get(partition);
                            if (ack!=null && ack.offset()==physical) break;
                            assertTrue(System.nanoTime()<limit,"consumer did not commit");
                            Thread.sleep(100);
                        }
                    } finally {listener.stop();}
                    assertEquals(5+stage,db.queryForObject("select count(*) from market_tick_deliveries",Integer.class));
                    owner.checkRegistration();
                    var rebuild=new CommittedCandleReconstruction(store,new JdbcCandleRepository(named,null,null,null),
                            outbox,archive,new DefaultCandleIntegrityValidator(),new TimeFrameBucketResolver(),
                            owner,Clock.fixed(FIRST.plusSeconds(60L*stage),ZoneOffset.UTC),manager,"5m,15m",64);
                    for (int i=0;i<2-stage;i++) assertTrue(ReflectionTestUtils.<Boolean>invokeMethod(rebuild,"rebuildNext"));
                    assertFalse(ReflectionTestUtils.<Boolean>invokeMethod(rebuild,"rebuildNext"));
                    var row=db.queryForMap("SELECT * FROM market_candles_1m WHERE bucket='2026-12-15 04:31Z' AND timeframe='1m'");
                    assertEquals(ID,row.get("canonical_instrument_id"));
                    assertEquals(4+stage,row.get("tick_count"));
                    assertEquals(10L,row.get("volume"));
                    assertEquals(504L,row.get("open_interest"));
                    assertEquals(stage,row.get("correction_sequence"));
                    for (var entry:Map.of("open",100,"high",104+stage,"low",100,"close",104).entrySet())
                        assertEquals(entry.getValue(),((BigDecimal)row.get(entry.getKey()+"_price")).intValueExact());
                    assertEquals("UNRESOLVED",owner.health().getDetails().get("marketCoverage"));
                    System.out.printf("D2 BRIDGE stage=%d physical=%d offset=%d sql=%d ticks=%s high=%s vol=10 oi=504 coverage=UNRESOLVED%n",
                            stage,physical,physical,5+stage,row.get("tick_count"),row.get("high_price"));
                }
                var query=new ArchiveRevisionHistory(db,JSON);
                for (long nanos:new long[]{-1,0,59999999999L,60000000000L}) {
                    var v=query.liveAt(ID,"KITE","ONE_MINUTE",START.plusSeconds(60),FIRST.plusNanos(nanos));
                    var high=v.value()==null?null:v.value().high().intValueExact();
                    assertEquals(nanos<0?null:Integer.valueOf(nanos<60000000000L?104:105),high);
                    System.out.printf("D2 VIEW nanoseconds=%d status=%s high=%s%n",nanos,v.status(),high);
                }
                assertEquals(1,db.queryForObject("SELECT count(*) FROM candle_corrections",Integer.class));
                assertEquals(3,db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
            }
        } finally {
            broker.destroy();
            ReflectionTestUtils.invokeMethod(fixture,"stopPostgres");
        }
    }
}
