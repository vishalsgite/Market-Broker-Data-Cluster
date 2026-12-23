package com.marketdata.connectivity.ownership;

import com.marketdata.config.application.JacksonConfig;
import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.model.*;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.publishing.model.*;
import com.marketdata.publishing.serializer.NormalizedTickSerializer;
import com.qfae.ingestion.deserializer.NormalizedTickDeserializer;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.GenericContainer;
import static org.junit.jupiter.api.Assertions.*;

/** Java route, independently of the protocol-three shadow publisher. */
public class KiteRoute {
    static void money(int cents,BigDecimal value) {
        assertEquals(0,BigDecimal.valueOf(cents,2).compareTo(value));
    }
    public static void main(String[] args) throws Exception {
        var json=new JacksonConfig().objectMapper();
        var wire=new NormalizedTickSerializer(json);
        var qfae=new NormalizedTickDeserializer();
        var unit=new SegmentPriceUnitConverter();
        var mapper=new DefaultTickNormalizationMapper(unit,new VolumeAndOiNormalizer(),
                new ExchangeTimestampNormalizer(),new DepthNormalizationMapper(unit));
        var frame=HexFormat.of().parseHex(Files.readAllLines(Path.of(args[0])).getFirst().split(",")[1]);
        var cursor=ByteBuffer.wrap(frame);
        assertEquals(6,cursor.getShort());
        // Distinct synthetic cache keys for six independent presentations.
        for(int i=0;i<6;i++) {
            int size=cursor.getShort();
            cursor.putInt(cursor.position(),257+256*i);
            cursor.position(cursor.position()+size);
        }
        var receipt=Instant.ofEpochSecond(1750000000,123456789);
        var envelope=new RawPacketEnvelope(frame,0,frame.length,99L,receipt,"fixture");
        var packets=new KiteBinaryPacketDecoder().decode(envelope);
        assertEquals(6,packets.size());
        try(var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").start();
            var redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379)){
            redis.start();
            var jdbc=new JdbcTemplate(pg.getPostgresDatabase());
            QuoteAuthorityTest.migrate(jdbc);
            var owner=GatewayGenerationTest.gateway(jdbc);
            owner.initialize();
            var factory=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));
            factory.afterPropertiesSet();
            try {
                var template=new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,json);
                var writer=QuoteAuthorityTest.cache(template,Runnable::run,owner);
                for(int i=0;i<6;i++) {
                    int n=new int[]{8,28,32,44,184,188}[i];
                    var master=new UUID(3,1+i);
                    int token=257+256*i;
                    var instrument=new Instrument(token,master,1,"SYN","SYN",BigDecimal.ZERO,BigDecimal.ZERO,0,
                            InstrumentType.INDEX,"INDICES","NSE",true);
                    var event=mapper.mapToNormalizedEvent(packets.get(i),instrument,receipt.plusSeconds(10));
                    var tick=event.tick();
                    var canonical=new UUID(2,token);
                    QuoteSnapshot quote=new DefaultPersistenceEntityMapper().toQuoteSnapshot(event)
                            .withCanonicalInstrumentId(canonical.toString());
                    var proof=tick.wireObservation();
                    var words=proof.fields();
                    assertEquals(n,words.packetLength());
                    assertEquals(2,words.divisorPowerOfTen());
                    assertEquals(i,proof.packetIndex());
                    assertEquals(master,proof.masterVersion());
                    assertEquals(proof.delivery(),quote.evidence().delivery());
                    assertEquals(receipt,tick.systemIngressTimestamp());
                    assertEquals(receipt,quote.lastUpdated());
                    assertEquals(token,tick.instrumentToken());
                    boolean full=n>=184;
                    int px=i==0?12001:i<3?12021:12499;
                    money(px,tick.lastPrice());
                    money(px,quote.lastPrice());
                    if(i==1 || i==2){
                        assertEquals(-23,words.indexChangeRaw());
                        money(12111,quote.highPrice());
                        money(11888,quote.lowPrice());
                        money(12000,quote.openPrice());
                        money(12044,quote.closePrice());
                        money(-19,quote.changePercent());
                    }
                    if(i>=3){
                        assertEquals(200,tick.lastTradedQuantity());
                        money(12000,tick.averagePrice());
                        assertEquals(777L,quote.volume());
                        assertEquals(55000,tick.totalBuyQuantity());
                        assertEquals(44000,tick.totalSellQuantity());
                        money(12100,quote.openPrice());
                        money(13000,quote.highPrice());
                        money(11900,quote.lowPrice());
                        money(11888,quote.closePrice());
                        money(514,quote.changePercent());
                    } else assertNull(quote.volume());
                    if(n==32 || full)
                        assertEquals(Instant.ofEpochSecond(n==32?1749999991:1749999990),tick.exchangeTimestamp());
                    else assertNull(tick.exchangeTimestamp());
                    if(full){
                        assertEquals(510000L,quote.openInterest());
                        assertEquals(514000L,tick.oiDayHigh());
                        assertEquals(492000L,tick.oiDayLow());
                        assertEquals(1749999900L,words.lastTradeSeconds());
                        assertEquals(n==188?Integer.valueOf(-167):null,words.extensionRaw());
                    } else assertNull(quote.openInterest());
                    var meta=EventMetadata.create(EventType.TICK_NORMALIZED,token,"1234567890","synthetic");
                    var payload=json.readTree(wire.serialize("fixture",new MarketEventEnvelope<>(meta,tick))).path("payload");
                    var result=qfae.deserialize(payload,token);
                    assertTrue(result.valid(),result.errorMessage());
                    var other=result.payload();
                    assertEquals(receipt,other.systemIngressTimestamp());
                    assertEquals(token,other.instrumentToken());
                    assertEquals(tick.exchangeTimestamp(),other.exchangeTimestamp());
                    assertEquals(tick.timestampSource().name(),other.timestampSource().name());
                    money(px,other.lastPrice());
                    assertEquals(tick.lastTradedQuantity(),other.lastTradedQuantity());
                    assertEquals(tick.totalVolume(),other.totalVolume());
                    if(i>=3)money(12000,other.averagePrice());else assertNull(other.averagePrice());
                    assertEquals(tick.openInterest(),other.openInterest());
                    assertEquals(tick.oiDayHigh(),other.oiDayHigh());
                    assertEquals(tick.oiDayLow(),other.oiDayLow());
                    assertEquals(tick.totalBuyQuantity(),other.totalBuyQuantity());
                    assertEquals(tick.totalSellQuantity(),other.totalSellQuantity());
                    if(full)for(int j=0;j<10;j++) {
                        var level=(j<5?other.marketDepth().bids():other.marketDepth().asks()).get(j%5);
                        money(12445+j,level.price());
                        assertEquals(2*j,level.quantity());
                        assertEquals(11+j,level.orderCount());
                    } else assertNull(other.marketDepth());
                    writer.updateQuoteCacheBatch(List.of(quote));
                    assertEquals(quote,writer.getLatestQuote(token).orElseThrow());
                    assertEquals(quote,QuoteAuthorityTest.cache(template,Runnable::run,owner).getLatestQuote(token).orElseThrow());
                    System.out.printf("PROJECTION %d packet=%d ltp=%s return=%s levels=%d warm=1 cold=1 qfae=1%n",
                            n,i,tick.lastPrice(),quote.changePercent(),full?10:0);
                }
                assertEquals(6,writer.getAllL1Quotes().size());
            } finally { factory.destroy(); }
        }
    }
}
