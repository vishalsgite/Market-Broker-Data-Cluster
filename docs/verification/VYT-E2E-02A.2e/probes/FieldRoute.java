package com.marketdata.persistence.writer;

import static com.marketdata.persistence.writer.CandleBridge.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.historical.archive.HistoricalArchiveRecord;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.ingestion.parser.KiteObservationTest;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.model.*;
import com.marketdata.normalization.mapper.DefaultTickNormalizationMapper;
import com.marketdata.observation.Delivery;
import com.marketdata.observation.MarketObservation;
import com.marketdata.observation.ObservationJournal;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.persistence.archive.GzipJsonlLocalArchiver;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.repository.*;
import com.marketdata.publishing.model.*;
import com.marketdata.publishing.serializer.NormalizedTickSerializer;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.util.ReflectionTestUtils;
import org.testcontainers.containers.GenericContainer;

/** One controlled source. Redis branches at normalization. Only the seven FUT ticks enter reconstruction. */
public final class FieldRoute {
    static final Map<Integer,String> payloads = new TreeMap<>();
    static final Map<Integer,QuoteSnapshot> projected = new TreeMap<>();
    static final int[] changes = {11,12,-77,0,77,Integer.MIN_VALUE,Integer.MAX_VALUE};
    static final int[] volumes = {10000,10100,10100,10350,10500};
    static final int[] oi = {1000,1200,0,-1,1500};

    static String event(int i) throws Exception {
        boolean first = i < 7;
        boolean index = i >= 7 && i < 21;
        int n = index ? (i-7)%7 : i-21;
        int length = first ? 184 : index ? (i < 14 ? 28 : 32) : n==3 ? 44 : 184;
        int token = first ? 258 : index ? (i<14 ? 265 : 521) : 514;
        var id = first ? ID : new UUID(55,token);
        var at = START.plusSeconds(first ? i==0 ? 59 : 69+i : index ? 0 : n);
        var receipt = first ? at.plusNanos(123456789) : index ? at.plusMillis(250).plusNanos(n) : at.plusMillis(250);
        var b = ByteBuffer.wrap(KiteObservationTest.frame(length));
        b.putInt(4,token);
        int stamp = Math.toIntExact(at.getEpochSecond());
        if (index) {
            b.putInt(28, changes[n]);
            if (length==32) b.putInt(32,stamp);
        } else {
            b.putInt(8,first ? PRICE[i]*100 : 2500015).putInt(20,first ? 100+2*i : volumes[n]);
            b.putInt(32,first ? 10000 : 2500000).putInt(36,first ? 11500 : 2501000)
                    .putInt(40,first ? 9900 : 2499000).putInt(44,first ? 9800 : 2499900);
            if (!first) b.putInt(16,2500005);
            if (length==184) {
                b.putInt(48,stamp-2).putInt(52,first ? 499+i : oi[n])
                        .putInt(56,first ? 510 : 1500).putInt(60,first ? 450 : 0).putInt(64,stamp);
                for(int j=0;j<10;j++) {
                    int px = b.getInt(8)+(j<5 ? -1-j : j-4)*5;
                    b.putInt(72+j*12,px);
                }
                if(!first && n==4) b.putInt(68+9*12,2147483647);
            }
        }
        var raw = new RawPacketEnvelope(b.array(),0,b.capacity(),i,receipt,"local",
                new Delivery.Capture(new UUID(40,72),i+1));
        var instrument = new Instrument(token,new UUID(11,12),1, first ? "SYNFUT" : index ?
                (i<14 ? "NIFTY 50" : "INDIA VIX") : "SECOND",index && i>=14 ? "VIX" : "NIFTY",
                BigDecimal.ZERO,new BigDecimal("0.05"),index ? 1 : 65,
                index ? InstrumentType.INDEX : InstrumentType.FUT,index ? "INDICES" : "NFO-FUT",index ? "NSE" : "NFO",true);
        var mapper=(DefaultTickNormalizationMapper)ReflectionTestUtils.getField(KiteObservationTest.class,"MAPPER");
        var enriched = mapper.mapToNormalizedEvent(new KiteBinaryPacketDecoder().decode(raw).getFirst(),instrument,
                at.plusMillis(400));
        var meta=EventMetadata.create(EventType.TICK_NORMALIZED,token,"1234567890",
                "isolated"+EventMetadata.livePersistenceSuffix(ProviderName.KITE),id.toString());
        byte[] serialized = new NormalizedTickSerializer(JSON).serialize(TOPIC,new MarketEventEnvelope<>(meta,enriched.tick()));
        String body = new String(serialized,java.nio.charset.StandardCharsets.UTF_8);
        payloads.put(i,body);
        projected.put(i,new DefaultPersistenceEntityMapper().toQuoteSnapshot(enriched).withCanonicalInstrumentId(id.toString()));
        System.out.printf("E FRAME %d %s%n",i,Base64.getEncoder().encodeToString(b.array()));
        return body;
    }

    static void verify(JdbcTemplate db, JdbcTimescaleTickRepository repo, LiveGatewayOwnership owner,
                       Admin admin, KafkaProducer<String,String> sender, KafkaProperties props,
                       KafkaTopicProperties topics, LiveMarketDataProvider provider, DataSourceTransactionManager tx,
                       String topicId, String host, int physical, Path dir) throws Exception {
        vectors();
        Files.createDirectories(dir);
        for(int i=7;i<26;i++)event(i);
        for(int i=7;i<28;i++) {
            int pos=i<26 ? i : i==26 ? 7 : 24;
            var m=sender.send(new ProducerRecord<>(TOPIC,projected.get(pos).canonicalInstrumentId(),payloads.get(pos)))
                    .get(10,TimeUnit.SECONDS);
            assertEquals(physical++,m.offset());
        }
        var part=new TopicPartition(TOPIC,0);
        var listener=new CommittedTickPersistence().committedTickPersistenceListener(
                props,topics,admin,owner,provider,JSON,new DefaultPersistenceEntityMapper(),repo,tx,topicId);
        owner.checkRegistration();
        listener.start();
        try {
            long limit=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);
            while(offset(admin,listener.getGroupId(),part)!=physical){
                assertTrue(System.nanoTime()<limit,"committed projection did not advance");
                Thread.sleep(100);
            }
        } finally {listener.stop();}
        try (var c=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",host,"enable.auto.commit","false",
                     "isolation.level","read_committed"),new StringDeserializer(),new StringDeserializer())) {
            c.assign(List.of(part));
            c.seek(part,0);
            long limit=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);
            int count=0;
            while(count<physical){
                assertTrue(System.nanoTime()<limit);
                for(var r:c.poll(Duration.ofMillis(500))){
                    var e=JSON.readTree(r.value());
                    int i=e.at("/payload/wireObservation/delivery/frame").intValue()-1;
                    assertEquals(payloads.get(i),r.value());
                    assertEquals(projected.get(i).canonicalInstrumentId(),r.key());
                    assertEquals(count++,r.offset());
                    System.out.printf("E BROKER %d %d %s %d %s%n",i,r.offset(),r.timestampType(),r.timestamp(),r.value());
                }
            }
        }
        var rows=new ArrayList<TickEntity>();
        assertEquals(26,repo.streamTicksByTimeRange(START,START.plusSeconds(120),rows::add));
        assertEquals(0,repo.batchInsertTicks(rows));
        for(var row:rows) emit("SQL",row);
        Set<Long> tokens=Set.of(258L,265L,521L,514L);
        for(long token:tokens)repo.replay(token,START,START.plusSeconds(120),row->emit("REPLAY",row));
        var cold=new GzipJsonlLocalArchiver(repo,mock(ArchiveManifestRepository.class),JSON,dir.toString());
        var staged=cold.archiveTradingDayTicks(LocalDate.of(2026,12,15));
        Path gz=Path.of(java.net.URI.create(staged.storageUri()));
        try (var stream=new GZIPInputStream(Files.newInputStream(gz))) {
            for(String line:new String(stream.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).lines().toList())
                emit("GZIP",JSON.readValue(line,TickEntity.class));
        }
        System.out.println("E OUTBOX "+dir.getFileName());
        var records = db.queryForList("SELECT payload::text FROM historical_archive_outbox ORDER BY bucket_start_time,revision",String.class);
        assertEquals(3,records.size());
        try(var out=Files.newBufferedWriter(dir.resolve("candles.jsonl"))){
            for(String text:records){
                var archive=JSON.readValue(text,HistoricalArchiveRecord.class);
                var line=JSON.writeValueAsString(archive);
                System.out.println("E ARCHIVE "+line);
                out.write(line);
                out.newLine();
            }
        }
        redis(owner);
        journal(db,false);
        String bad=payloads.get(4).replace("\"openInterest\":503","\"openInterest\":501");
        assertNotEquals(payloads.get(4),bad);
        String key=ID.toString();
        assertEquals(physical,sender.send(new ProducerRecord<>(TOPIC,key,bad)).get(10,TimeUnit.SECONDS).offset());
        var retry=new CommittedTickPersistence().committedTickPersistenceListener(
                props,topics,admin,owner,provider,JSON,new DefaultPersistenceEntityMapper(),repo,tx,topicId);
        retry.start();
        try {
            long limit=System.nanoTime()+TimeUnit.SECONDS.toNanos(35);
            while(retry.isRunning()){
                assertTrue(System.nanoTime()<limit,"conflicting retry did not stop consumption");
                Thread.sleep(100);
            }
            assertEquals(physical,offset(admin,retry.getGroupId(),part));
            assertEquals(26,db.queryForObject("select count(*) from market_tick_deliveries",Integer.class));
            assertEquals(503L,db.queryForObject("select open_interest from market_tick_deliveries where last_price=115",Long.class));
            System.out.printf("E CONFLICT end=%d committed=%d rows=26 oi=503%n",physical+1,physical);
        } finally {retry.stop();}
    }

    static long offset(Admin admin,String group,TopicPartition tp) throws Exception {
        return admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5,TimeUnit.SECONDS).get(tp).offset();
    }
    static void emit(String tag,TickEntity row) {
        try {
            System.out.printf("E %s %d %s%n",tag,row.provenance().wire().delivery().frame()-1,JSON.writeValueAsString(row));
        } catch (Exception error) {throw new AssertionError(error);}
    }

    static void redis(LiveGatewayOwnership owner) throws Exception {
        try(var redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379)){
            redis.start();
            var factory=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));
            factory.afterPropertiesSet();
            try {
                var template=new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,
                        new com.marketdata.config.application.JacksonConfig().objectMapper());
                var metrics=mock(MarketDataMetricsFacade.class);
                java.util.function.Supplier<RedisQuoteCacheWriter> fresh=()->{
                    var cache=new RedisQuoteCacheWriter(template,Runnable::run,metrics);
                    ReflectionTestUtils.setField(cache,"gateway",owner);
                    return cache;
                };
                var writer=fresh.get();
                for(var entry:projected.entrySet()){
                    var quote=entry.getValue();
                    owner.checkRegistration();
                    writer.updateQuoteCache(quote);
                    var actual=fresh.get().getLatestQuote(quote.instrumentToken()).orElseThrow(
                            ()->new AssertionError("cold read failed "+entry.getKey()+" "+owner.quoteOrder().outcomes()));
                    assertEquals(quote.evidence().delivery(),actual.evidence().delivery());
                    assertEquals(quote.lastUpdated(),actual.lastUpdated());
                    assertEquals(quote.evidence().indexChangeRaw(),actual.evidence().indexChangeRaw());
                    assertEquals(0,quote.lastPrice().compareTo(actual.lastPrice()));
                    System.out.printf("E REDIS %d %s%n",entry.getKey(),JSON.writeValueAsString(actual));
                }
            } finally {factory.destroy();}
        }
    }

    // Fresh JVM, retained disposable SQL. Capture the replay publication boundary only.
    public static void main(String[] args) throws Exception {
        int port=Integer.parseInt(args[0]);
        var source=new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:postgresql://127.0.0.1:"+port+"/postgres","postgres","");
        var repo=new JdbcTimescaleTickRepository(new JdbcTemplate(source),
                new org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate(source),JSON);
        var ids=mock(com.marketdata.observability.tracing.NumericTraceIdAllocator.class);
        when(ids.nextId()).thenReturn("1234567890");
        var publisher=mock(com.marketdata.publishing.service.MarketDataPublishingService.class);
        when(publisher.publishPinnedTick(any(),anyString(),anyString())).thenAnswer(inv->{
            com.marketdata.common.models.NormalizedTick tick=inv.getArgument(0);
            String key=inv.getArgument(2);
            System.out.printf("E PIN %d %s %s%n",tick.wireObservation().delivery().frame()-1,key,JSON.writeValueAsString(tick));
            return java.util.concurrent.CompletableFuture.completedFuture(mock(PublishReceipt.class));
        });
        var engine=new com.marketdata.recovery.replay.HistoricalStreamReplayEngine(null,null,repo,publisher,ids);
        for(long token:List.of(258L,265L,521L,514L))
            engine.replayHistoricalWindow(new com.marketdata.recovery.replay.ReplayRequest(
                    token,START,START.plusSeconds(120),true,false,1));
        verifyPinned(publisher);
        journal(new JdbcTemplate(source),true);
    }

    static void verifyPinned(com.marketdata.publishing.service.MarketDataPublishingService pub){
        org.mockito.Mockito.verify(pub,times(26)).publishPinnedTick(any(),anyString(),anyString());
    }

    // A parallel typed fixture supplies an explicit logical availability time.
    // The database clock is real. The six business timestamps are synthetic.
    static void journal(JdbcTemplate db,boolean restart) throws Exception {
        var journal = new ObservationJournal(db,JSON);
        var version = new UUID(11,12);
        var source = new UUID(40,72);
        var scope = new MarketObservation.Scope("KITE",source,"NFO","NFO-FUT",514,new UUID(55,514),
                version,LocalDate.of(2026,12,15),MarketObservation.Role.SHADOW);
        var known=START.plusMillis(650);
        var price = MarketObservation.Field.PRICE;
        if (!restart) {
            var tick = JSON.readValue(payloads.get(21),JSON.getTypeFactory().constructParametricType(
                    MarketEventEnvelope.class,com.marketdata.common.models.NormalizedTick.class));
            var value=(com.marketdata.common.models.NormalizedTick)((MarketEventEnvelope<?>)tick).payload();
            var event = new MarketObservation(scope,value.wireObservation().delivery(),MarketObservation.Kind.LAST_PRICE,
                    "fixture-price",new MarketObservation.Clocks(value.systemIngressTimestamp(),known,
                    value.exchangeTimestamp(),null,value.lastTradedTimestamp()),
                    Map.of(price,new MarketObservation.Scalar(value.lastPrice())),null);
            assertTrue(journal.append(event));
            assertFalse(journal.append(event));
        }
        assertTrue(journal.asOf(scope,known.minusNanos(1)).isEmpty());
        for (var cutoff : List.of(known,known.plusNanos(1),START.plusSeconds(3600))) {
            var event=journal.asOf(scope,cutoff).get(price).origin();
            assertEquals(new Delivery("KITE",source,22,0,0),event.delivery());
            assertEquals(START,event.clocks().exchange());
            assertEquals(START.minusSeconds(2),event.clocks().lastTrade());
            assertEquals(START.plusMillis(250),event.clocks().receipt());
            assertEquals(known,event.clocks().knownAt());
            assertNull(event.clocks().providerUpdate());
            assertEquals(0,new BigDecimal("25000.15").compareTo(((MarketObservation.Scalar)event.fields().get(price)).number()));
        }
        System.out.println("E KNOWN restart="+restart+" before=0 equal=1 after=1 11IST=1");
    }

    static void vectors() {
        for(long raw:List.of(0L,1L,100L,2147483647L,2147483648L,4294967295L)){
            var b=ByteBuffer.wrap(KiteObservationTest.frame(184));
            b.putInt(20,(int)raw).putInt(52,(int)raw);
            var v=KiteObservationTest.tick(b.array());
            assertEquals(raw,v.totalVolume());
            assertEquals(raw,v.openInterest());
            if(raw>Integer.MAX_VALUE) {
                b.putInt(68,(int)raw);
                assertThrows(IllegalArgumentException.class,()->KiteObservationTest.tick(b.array()));
            }
            System.out.printf("E NUM %d %s %s%n",raw,v.totalVolume(),v.openInterest());
        }
        for(String price:List.of("0","1","100","100.05","25000.15")){
            var wire=new BigDecimal(price).movePointRight(2).intValueExact();
            var tick=KiteObservationTest.tick(KiteObservationTest.word(8,4,wire));
            assertEquals(0,tick.lastPrice().compareTo(new BigDecimal(price)));
            assertNull(tick.lastTradedTimestamp());
            assertNull(tick.exchangeTimestamp());
            assertNull(tick.totalVolume());
            System.out.printf("E PRICE %s %s%n",wire,tick.lastPrice());
        }
        var fallback=KiteObservationTest.tick(KiteObservationTest.word(184,60,0));
        assertEquals("LAST_TRADED_FALLBACK",fallback.timestampSource().name());
        assertEquals(fallback.lastTradedTimestamp(),fallback.exchangeTimestamp());
        assertEquals(0L,fallback.wireObservation().fields().exchangeSeconds());
        var genuine=KiteObservationTest.tick(KiteObservationTest.word(184,44,0));
        assertNull(genuine.lastTradedTimestamp());
        assertEquals("EXCHANGE_WIRE",genuine.timestampSource().name());
        assertEquals(0L,genuine.wireObservation().fields().lastTradeSeconds());
        System.out.println("E SOURCE LAST_TRADED_FALLBACK EXCHANGE_WIRE");
    }
}
