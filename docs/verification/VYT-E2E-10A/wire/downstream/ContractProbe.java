package com.zerored.gmie.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.marketdata.candle.model.*;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaProducerConfig;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.instrument.model.*;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.publishing.model.*;
import com.qfae.ingestion.config.KafkaTopicSubscriptionConfig;
import com.qfae.ingestion.consumer.*;
import com.qfae.ingestion.deserializer.*;
import com.qfae.ingestion.handler.*;
import com.qfae.ingestion.idempotency.EventDeduplicationService;
import com.qfae.ingestion.model.*;
import com.qfae.observability.tracing.NumericTraceIdAllocator;
import com.zerored.sentinel.market.*;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Mockito.*;

/** Standalone contract check. No consumer service application, credentials, external grants or external network. */
public final class ContractProbe {
    private static final UUID CONTRACT=UUID.nameUUIDFromBytes("synthetic-FUT".getBytes(UTF_8));
    private static final int TOKEN=258;
    private static final Instant BASE=Instant.parse("2026-01-02T04:00:00Z");
    private static final Instant EXCHANGE=BASE.plusSeconds(20), RECEIPT=EXCHANGE.plusMillis(200);
    private static final ObjectMapper JSON=new ObjectMapper().findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    static void check(boolean value,String field) { if (!value) throw new AssertionError(field); }
    static BigDecimal price(String n) { return new BigDecimal(n); }

    private static byte[] frame(int token,boolean exchange) {
        var b=ByteBuffer.allocate(188).putShort((short)1).putShort((short)184);
        int at=(int)EXCHANGE.getEpochSecond();
        for(int v:new int[]{token,10025,5,9950,1000000,1801,2203,9800,10500,9750,9875,
                at-1,0,500,0,exchange?at:0}) b.putInt(v);
        for(int i=0;i<10;i++) b.putInt(801+i).putInt(i<5?10020-5*i:10030+5*(i-5))
                .putShort((short)(10+i)).putShort((short)0);
        return b.array();
    }

    private static NormalizedTick tick(boolean exchange) {
        byte[] bytes=frame(TOKEN,exchange);
        var packet=new KiteBinaryPacketDecoder().decode(new RawPacketEnvelope(bytes,0,bytes.length,123L,RECEIPT,"offline"));
        var converter=new SegmentPriceUnitConverter();
        var mapper=new DefaultTickNormalizationMapper(converter,new VolumeAndOiNormalizer(),
                new ExchangeTimestampNormalizer(),new DepthNormalizationMapper(converter));
        var instrument=new Instrument(TOKEN,UUID.randomUUID(),1,"NIFTY26JANFUT","NIFTY",
                price("98.75"),price("0.05"),65,InstrumentType.FUT,"NFO-FUT","NFO",true);
        return mapper.mapToNormalizedEvent(packet.getFirst(),instrument,RECEIPT).tick();
    }

    private static CandleBar bar(String close,int volume,boolean synthetic) {
        return new CandleBar(TOKEN,BASE,BASE.plusSeconds(60),TimeFrame.ONE_MINUTE,
                price("100"),price("105"),price("98"),price(close),volume,0L,4,true,synthetic,BASE.plusSeconds(61));
    }

    private static MarketEventEnvelope<?> envelope(EventType type,Object body) {
        return new MarketEventEnvelope<>(EventMetadata.create(type,TOKEN,"1000000001",
                "fixture/kite/accepted-live-v1",CONTRACT.toString()),body);
    }

    private static void sentinel() {
        var decoder=new KiteCashDecoder(1024,2);
        var quote=decoder.decode(frame(257,true)).packets().getFirst().quote();
        check(quote.token()==257 && quote.lastPricePaise()==10025 && quote.lastTradeQuantity()==5
                && quote.averagePricePaise()==9950 && quote.cumulativeVolume()==1000000
                && quote.aggregateBuyQuantity()==1801 && quote.aggregateSellQuantity()==2203
                && EXCHANGE.equals(quote.exchangeAt()) && EXCHANGE.minusSeconds(1).equals(quote.lastTradeAt())
                && quote.bids().get(0).pricePaise()==10020 && quote.asks().get(4).displayedOrders()==19,"cash");
        check(decoder.decode(frame(TOKEN,true)).packets().getFirst().rejection()==MarketData.Reason.NON_CASH_PACKET,
                "noncash");
        for(boolean good:new boolean[]{false,true}) {
            var gateway=new MarketGateway.Health(MarketGateway.State.STREAMING,1,1,1,1,1,1,1,1,good?1:0,
                    good?BigDecimal.ONE:BigDecimal.ZERO,good,0,0);
            check(new MarketRuntime.Status("RUNNING","HEALTHY",gateway,0).serving()==good,"gateway");
            check(!new MarketRuntime.Status("RECOVERY_REQUIRED","TRANSPORT_GAP",gateway,0).serving(),"gap");
        }
        System.out.println("PROBE Sentinel independent cash=1 rejectedFutures=1 status=4");
    }

    /** Called on both committed COMPANY documents from the existing isolated SupplementProbe fixture. */
    public static void gmieCompany(ConsumerRecord<String,String> r) {
        var d=new MbdcInput.Delivery(MbdcInput.DeliveryLane.ACCEPTED_STREAM_FIXTURE,"DHAN",
                r.topic(),r.key(),r.partition(),r.offset());
        var time=Instant.now();
        var arrival=new MbdcInput.Arrival("company-fixture",time,time,time,time);
        var bytes=r.value().getBytes(UTF_8);
        check(MbdcInput.authorizationKey(bytes,d,time).isEmpty(),"Dhan authorization");
        check(MbdcInput.acceptedFixture(bytes,d,null,arrival,null,Optional.empty()).state()
                ==MbdcInput.State.INCOMPATIBLE,"Dhan gate");
    }

    static void read(ConsumerRecord<String,String> r,MarketEventEnvelope<?> sent,int i) throws Exception {
        com.qfae.ingestion.shadow.ShadowProbe.check(JSON,r,i,CONTRACT,BASE);
        var config=new KafkaTopicSubscriptionConfig(null);
        var candle=new CandleBarDeserializer();
        var deserializer=new MarketEventEnvelopeDeserializer(JSON,new NormalizedTickDeserializer(),
                candle,new CandleCorrectionDeserializer(candle),config);
        var dedup=mock(EventDeduplicationService.class);
        var invalid=mock(InvalidMarketEventHandler.class);
        var received=ArgumentCaptor.forClass(IncomingMarketEvent.class);
        if (i<2) {
            var handlers=mock(NormalizedTickEventHandler.class);
            new NormalizedTickConsumer(deserializer,dedup,handlers,invalid,mock(NumericTraceIdAllocator.class))
                    .processRecord(r);
            verify(handlers).handle(received.capture());
        } else if (i==2) {
            var handlers=mock(CandleEventHandler.class);
            new OneMinuteCandleConsumer(deserializer,dedup,handlers,invalid).processRecord(r);
            verify(handlers).handle(received.capture());
        } else if (i==3) {
            var filtered=new OneMinuteCandleConsumer(deserializer,dedup,
                    new CandleEventHandler(null,null,null,dedup),invalid).processRecord(r);
            check(filtered.status()==EventProcessingResult.ProcessingOutcomeStatus.FILTERED_SYNTHETIC_OR_UNCLOSED_CANDLE
                    && filtered.eventId().equals(sent.metadata().eventId()),"synthetic guard");
            System.out.println("PROBE filtered synthetic candle "+r.partition()+"/"+r.offset());
            return;
        } else {
            var handlers=mock(CandleCorrectionEventHandler.class);
            new CandleCorrectedConsumer(deserializer,dedup,handlers,invalid).processRecord(r);
            verify(handlers).handle(received.capture());
        }
        verifyNoInteractions(invalid);
        var e=received.getValue();
        check(e.eventId().equals(sent.metadata().eventId()) && e.instrumentToken()==TOKEN
                && e.sourceTopic().equals(r.topic()) && e.sourcePartition()==r.partition()
                && e.sourceOffset()==r.offset() && e.partitionKey().equals(CONTRACT.toString()),"delivery");
        check(e.metadata().publishedAt().equals(sent.metadata().timestamp()),"published");
        if (i<2) {
            var t=e.tickPayload();
            check(t.instrumentToken()==TOKEN && t.lastPrice().compareTo(price("100.25"))==0
                    && t.lastTradedQuantity()==5 && t.totalVolume()==1000000 && t.openInterest()==0
                    && t.oiDayHigh()==500 && t.oiDayLow()==0 && t.averagePrice().compareTo(price("99.50"))==0
                    && t.totalBuyQuantity()==1801 && t.totalSellQuantity()==2203
                    && t.systemIngressTimestamp().equals(RECEIPT),"tick fields");
            for(int j=0;j<5;j++) {
                var b=t.marketDepth().bids().get(j);
                var a=t.marketDepth().asks().get(j);
                check(b.quantity()==801+j && a.quantity()==806+j && b.orderCount()==10+j && a.orderCount()==15+j
                        && b.price().movePointRight(2).intValueExact()==10020-5*j
                        && a.price().movePointRight(2).intValueExact()==10030+5*j,"depth levels");
            }
            var raw=e.rawPayloadNode();
            check(EXCHANGE.minusSeconds(1).equals(Instant.parse(raw.get("lastTradedTimestamp").asText()))
                    && raw.path("wireObservation").has("delivery"),"retained additive payload");
            if(i==0) check(t.timestampSource().name().equals("EXCHANGE_WIRE")
                    && t.effectiveMarketEventTimestamp().equals(EXCHANGE),"clock");
            else check(raw.get("timestampSource").asText().equals("LAST_TRADED_FALLBACK")
                    && t.timestampSource().name().equals("MISSING")
                    && t.effectiveMarketEventTimestamp().equals(RECEIPT),"known clock mismatch");
        } else if (i==2) {
            var c=e.candlePayload();
            check(c.isClosed() && !c.isSynthetic() && c.open().intValueExact()==100 && c.high().intValueExact()==105
                    && c.low().intValueExact()==98 && c.close().intValueExact()==102 && c.openInterest()==0
                    && c.volume()==45 && c.bucketStartTime().equals(BASE) && c.bucketEndTime().equals(BASE.plusSeconds(60))
                    && c.generatedAt().equals(BASE.plusSeconds(61)) && "1m".equals(c.timeFrameCode()),"closed candle");
        } else {
            var c=e.candleCorrectionPayload();
            check(c.correctionId().equals(((CandleCorrectionRecord)sent.payload()).correctionId())
                    && c.originalCandle().volume()==45 && c.correctedCandle().volume()==49
                    && c.originalCandle().close().intValueExact()==102 && c.correctedCandle().close().intValueExact()==103
                    && c.correctionSequence()==1 && c.appliedAt().equals(BASE.plusSeconds(75)),"correction");
        }
        var delivery=new MbdcInput.Delivery(MbdcInput.DeliveryLane.ACCEPTED_STREAM_FIXTURE,"KITE",
                r.topic(),r.key(),r.partition(),r.offset());
        var key=MbdcInput.authorizationKey(r.value().getBytes(UTF_8),delivery,Instant.now());
        check(i==1? key.isEmpty() : key.filter(k->k.instrument().equals(CONTRACT) && k.token()==TOKEN).isPresent(),
                "GMIE authorization gate");
        System.out.println("PROBE "+r.topic()+" "+r.partition()+"/"+r.offset()+" QFAE publisher="
                +e.metadata().publisherInstanceId()+" clock="+(i<2?e.tickPayload().timestampSource():"n/a")
                +" GMIE-key="+key.isPresent());
    }

    public static void main(String[] args) throws Exception {
        sentinel();
        var initial=bar("102",45,false);
        var change=new CandleCorrectionRecord(UUID.randomUUID(),TOKEN,BASE,TimeFrame.ONE_MINUTE,initial,
                bar("103",49,false),"LATE",BASE.plusSeconds(75),1);
        var events=List.of(envelope(EventType.TICK_NORMALIZED,tick(true)),envelope(EventType.TICK_NORMALIZED,tick(false)),
                envelope(EventType.CANDLE_ONE_MINUTE,initial),
                envelope(EventType.CANDLE_ONE_MINUTE,CandleBar.createSyntheticGap(TOKEN,BASE,BASE.plusSeconds(60),
                        TimeFrame.ONE_MINUTE,price("102"),0L)),envelope(EventType.CANDLE_CORRECTED,change));
        var topics=events.stream().map(e->e.metadata().eventType().getDefaultTopic()).distinct().toArray(String[]::new);
        var broker=new EmbeddedKafkaKraftBroker(1,1,topics);
        broker.afterPropertiesSet();
        var properties=new KafkaProperties();
        properties.setBootstrapServers(List.of(broker.getBrokersAsString()));
        var config=new KafkaProducerConfig(JSON,properties);
        var ticks=config.tickProducerFactory();
        var bars=config.durableProducerFactory();
        try(var consumer=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                "isolation.level","read_committed","enable.auto.commit","false"),
                new StringDeserializer(),new StringDeserializer())) {
            var parts=Arrays.stream(topics).map(t->new TopicPartition(t,0)).toList();
            consumer.assign(parts);
            consumer.seekToBeginning(parts);
            var pending=new HashMap<TopicPartition,Map<Long,Integer>>();
            var a=new KafkaTemplate<>(ticks);
            var b=new KafkaTemplate<>(bars);
            for(int i=0;i<events.size();i++) {
                var e=events.get(i);
                var ack=(i<2?a:b).send(e.metadata().eventType().getDefaultTopic(),CONTRACT.toString(),e)
                        .get(20,java.util.concurrent.TimeUnit.SECONDS).getRecordMetadata();
                var byKey=pending.computeIfAbsent(new TopicPartition(ack.topic(),ack.partition()),k->new HashMap<>());
                check(byKey.put(ack.offset(),i)==null,"duplicate acknowledgement");
            }
            var end=consumer.endOffsets(parts);
            check(end.values().stream().mapToLong(Long::longValue).sum()==events.size(),"unexpected records");
            long until=System.nanoTime()+Duration.ofSeconds(20).toNanos();
            while(!pending.values().stream().allMatch(Map::isEmpty) && System.nanoTime()<until) {
                for(var r:consumer.poll(Duration.ofMillis(300))) {
                    int i=pending.get(new TopicPartition(r.topic(),r.partition())).remove(r.offset());
                    read(r,events.get(i),i);
                }
            }
            check(pending.values().stream().allMatch(Map::isEmpty),"unread events");
            System.out.println("PROBE committed QFAE inputs=5 complete=5");
        } finally {
            ticks.reset();
            bars.reset();
            broker.destroy();
        }
    }
}
