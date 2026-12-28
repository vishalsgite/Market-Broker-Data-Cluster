package com.marketdata.witness;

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
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static java.nio.charset.StandardCharsets.UTF_8;

/** Standalone contract check. No consumer service application, credentials, external grants or external network. */
public final class ProducerFixture {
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

    public static void main(String[] args) throws Exception {
        var dir=java.nio.file.Path.of(args[0]);
        java.nio.file.Files.createDirectories(dir);
        var rows=new String[5];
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
                    check(CONTRACT.toString().equals(r.key()),"canonical key");
                    var event=JSON.readTree(r.value());
                    check(event.at("/metadata/eventId").asText().equals(events.get(i).metadata().eventId().toString()),"id");
                    check(event.at("/metadata/sourceInstanceId").asText().equals("fixture/kite/accepted-live-v1"),"producer");
                    if(i<2) {
                        var tick=event.path("payload");
                        check(tick.path("totalBuyQuantity").asLong()==1801 && tick.path("totalSellQuantity").asLong()==2203,"sides");
                        check(tick.path("oiDayHigh").asLong()==500 && tick.path("oiDayLow").asLong(-1)==0,"OI range");
                        check(RECEIPT.toString().equals(tick.path("systemIngressTimestamp").asText()),"receipt");
                        check(EXCHANGE.minusSeconds(1).toString().equals(tick.path("lastTradedTimestamp").asText()),"trade time");
                        check(EXCHANGE.minusSeconds(i).toString().equals(tick.path("exchangeTimestamp").asText()),"market time");
                        for(int k=0;k<10;k++) {
                            var level=tick.at("/marketDepth/"+(k<5?"bids/":"asks/")+(k%5));
                            check(level.path("quantity").asLong()==801+k && level.path("orderCount").asLong()==10+k,"book");
                            check(level.path("price").decimalValue().compareTo(
                                    BigDecimal.valueOf(k<5?10020-k*5:10030+(k-5)*5,2))==0,"book price");
                        }
                        check(tick.path("lastPrice").decimalValue().compareTo(price("100.25"))==0,"price");
                        check(tick.path("averagePrice").decimalValue().compareTo(price("99.5"))==0,"average");
                        check(tick.path("totalVolume").asLong()==1000000L,"counter");
                        check(tick.path("openInterest").asLong(-1)==0L,"zero OI");
                        check(tick.path("lastTradedQuantity").asInt()==5,"LTQ");
                        check(tick.path("timestampSource").asText().equals(i==0?"EXCHANGE_WIRE":"LAST_TRADED_FALLBACK"),"clock");
                    } else {
                        var payload=event.path("payload");
                        if(i==3) check(payload.path("isSynthetic").asBoolean(),"gap");
                        else {
                            var bar=i==2?payload:payload.path("correctedCandle");
                            check(bar.path("open").intValue()==100 && bar.path("high").intValue()==105
                                    && bar.path("low").intValue()==98 && bar.path("close").intValue()==(i==2?102:103)
                                    && bar.path("volume").asLong()==(i==2?45:49) && bar.path("openInterest").asLong(-1)==0,
                                    "minute");
                            if(i==4) check(payload.path("correctionSequence").asInt()==1 &&
                                    payload.at("/originalCandle/close").intValue()==102,"predecessor");
                        }
                    }
                    rows[i]=JSON.writeValueAsString(Map.of("topic",r.topic(),"partition",r.partition(),
                            "offset",r.offset(),"timestamp",r.timestamp(),"key",r.key(),"value",r.value()));
                }
            }
            check(pending.values().stream().allMatch(Map::isEmpty),"unread events");
            java.nio.file.Files.write(dir.resolve("producer.jsonl"),List.of(rows),UTF_8,
                    java.nio.file.StandardOpenOption.CREATE_NEW);
            System.out.println("PROBE committed QFAE inputs=5 complete=5");
        } finally {
            ticks.reset();
            bars.reset();
            broker.destroy();
        }
    }
}
