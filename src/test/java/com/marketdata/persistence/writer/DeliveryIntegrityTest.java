package com.marketdata.persistence.writer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.common.models.*;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.ingestion.model.*;
import com.marketdata.ingestion.parser.KiteObservationTest;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.model.*;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.quality.deduplication.MemoryBoundedTickDeduplicator;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DeliveryIntegrityTest {
 static void say(String s){System.out.println("PROBE "+s);}
 static final String TOPIC="marketdata.ticks.normalized", KEY=UUID.randomUUID().toString();
 static List<NormalizedTick> pair(int c, RedisTemplate<String,Object> rt)throws Exception{
   var r=Instant.ofEpochSecond(1750000000,123456789);
   var b=ByteBuffer.allocate(70).putShort((short)2);
   for(int i=0;i<2;i++) b.putShort((short)32).putInt(257).putInt(12001+(c==2?i:0))
     .putInt(13000).putInt(9000).putInt(11000).putInt(10000+(c==1?i:0)).putInt(11+(c==0?i:0)).putInt(1749999999);
   var raw=new com.marketdata.ingestion.parser.KiteBinaryPacketDecoder().decode(new RawPacketEnvelope(b.array(),0,70,99L,r,"fixture"));
   var price=new SegmentPriceUnitConverter();
   var norm=new DefaultTickNormalizationMapper(price,new VolumeAndOiNormalizer(),new ExchangeTimestampNormalizer(),new DepthNormalizationMapper(price));
   var events=raw.stream().map(p->norm.mapToNormalizedEvent(p,null,r.plusSeconds(10))).toList();
   var ticks=events.stream().map(v->v.tick()).toList();
   var map=new DefaultPersistenceEntityMapper();
   var a=map.toTickEntity(ticks.getFirst());var z=map.toTickEntity(ticks.getLast());
   var dd=new MemoryBoundedTickDeduplicator();dd.recordAccepted(ticks.getFirst());
   say("ABCX".charAt(c)+" count="+ticks.size()+" duplicate="+dd.isDuplicate(ticks.getLast())+" keyEqual="+a.tickId().equals(z.tickId())+" provenanceEqual="+a.provenance().equals(z.provenance()));
   assertFalse(dd.isDuplicate(ticks.getLast()));
   assertEquals(c!=2,a.tickId().equals(z.tickId()));
   if(rt!=null){
     var metrics=mock(MarketDataMetricsFacade.class);
     var cache=new RedisQuoteCacheWriter(rt,Runnable::run,metrics);
     var x=map.toQuoteSnapshot(events.getFirst());var y=map.toQuoteSnapshot(events.getLast());
     cache.updateQuoteCache(x);cache.updateQuoteCache(y);
     var another=new RedisQuoteCacheWriter(rt,Runnable::run,metrics);
     another.updateQuoteCache(y);
     var keys=rt.keys("*");
     var json=new ObjectMapper().findAndRegisterModules();
     boolean first=false;for(String k:keys){
        var bytes=rt.execute((org.springframework.data.redis.core.RedisCallback<byte[]>)con->con.stringCommands().get(k.getBytes()));
        if(java.util.Arrays.equals(bytes,((org.springframework.data.redis.serializer.RedisSerializer<Object>)rt.getValueSerializer()).serialize(x)))first=true;
     }
     say("cache="+c+" equalTime="+x.lastUpdated().equals(y.lastUpdated())+" L1first="+cache.getLatestQuote(257).get().equals(x)+" L2first="+first+" keys="+keys.size());
     assertFalse(first);
     assertEquals(y,cache.getLatestQuote(257).orElseThrow());
     var cold=new RedisQuoteCacheWriter(rt,Runnable::run,metrics);
     assertNotNull(rt.opsForValue().get("mds:quote:token:257"), keys.toString());
     var winner=cold.getLatestQuote(257).orElseThrow();
     assertEquals(y.lastPrice().doubleValue(), winner.lastPrice().doubleValue());
     assertEquals(y.evidence().delivery(), winner.evidence().delivery());
     assertEquals(y.closePrice().doubleValue(),winner.closePrice().doubleValue());
     assertEquals(y.evidence().indexChangeRaw(),winner.evidence().indexChangeRaw());
     cache.updateQuoteCache(x);
     cache.updateQuoteCache(y);
     assertEquals(y, cache.getLatestQuote(257).orElseThrow());
     rt.delete(keys);
   }
   return ticks;
 }

    @Test
    void equalReceiptUsesPacketPositionInBothTiers() throws Exception {
   try(var redis=new org.testcontainers.containers.GenericContainer<>("redis:7-alpine").withExposedPorts(6379)){
    redis.start();var factory=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));factory.afterPropertiesSet();
    try{var rt=new RedisTemplate<String,Object>();rt.setConnectionFactory(factory);rt.setKeySerializer(new StringRedisSerializer());
     rt.setValueSerializer(new GenericJackson2JsonRedisSerializer(new com.marketdata.config.application.JacksonConfig().objectMapper()));rt.afterPropertiesSet();
     for(int i=0;i<3;i++)pair(i,rt);
    }finally{factory.destroy();}

        }
    }

    @Test
    void registryAndCommittedRecovery() throws Exception {
        var broker = new EmbeddedKafkaKraftBroker(1, 1, TOPIC);
        broker.brokerProperties(Map.of("transaction.state.log.min.isr", "1",
                "transaction.state.log.replication.factor", "1", "offsets.topic.replication.factor", "1"));
        broker.afterPropertiesSet();
        String bootstrap = broker.getBrokersAsString();
        var properties = new KafkaProperties();
        properties.setBootstrapServers(List.of(bootstrap));
        var json = new ObjectMapper().findAndRegisterModules();
        var mapper = new DefaultPersistenceEntityMapper();
        var owner = mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var provider = new LiveMarketDataProvider();
        var configuration = new CommittedTickPersistence();
        
        try (var postgres = EmbeddedPostgres.builder().start();
             var admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
             var writer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", bootstrap,
                     "transactional.id", "isolated-accepted-source"), new StringSerializer(), new StringSerializer())) {
            var source = postgres.getPostgresDatabase();
            var jdbc = new JdbcTemplate(source);
            jdbc.execute("""
                    CREATE TABLE market_ticks (
                      tick_id uuid, time timestamptz, system_ingress_time timestamptz, instrument_token bigint,
                      last_price numeric, last_traded_quantity int, volume_traded bigint, average_traded_price numeric,
                      open_interest bigint, open_interest_day_high bigint, open_interest_day_low bigint,
                      total_buy_quantity int, total_sell_quantity int, exchange_timestamp timestamptz, market_depth jsonb,
                      canonical_instrument_id uuid, last_traded_timestamp timestamptz, PRIMARY KEY(time,instrument_token,tick_id))
                    """);
            jdbc.execute(java.nio.file.Files.readString(java.nio.file.Path.of(
                    "src/main/resources/db/migration/V49__tick_observation_provenance.sql")));
            jdbc.execute("INSERT INTO market_ticks(tick_id,time,instrument_token,last_price) VALUES (gen_random_uuid(),now(),100,42)");
            jdbc.execute(java.nio.file.Files.readString(java.nio.file.Path.of(
                    "src/main/resources/db/migration/V50__market_tick_deliveries.sql")));
            var repository = new JdbcTimescaleTickRepository(jdbc, new NamedParameterJdbcTemplate(source), json);
            var manager = new DataSourceTransactionManager(source);
            var topics = new KafkaTopicProperties(TOPIC, "candle", "quality", "system");
            var id = admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10, TimeUnit.SECONDS).get(TOPIC).topicId();

            assertEquals(1,count(jdbc));
            jdbc.execute("truncate market_ticks");
            for(int i=0;i<3;i++){
              var entities=pair(i,null).stream().map(mapper::toTickEntity).toList();
              assertEquals(2,repository.batchInsertTicks(entities));
              assertEquals(0,repository.batchInsertTicks(entities));
              var order = new java.util.ArrayList<Integer>();
              assertEquals(2,repository.replay(257,Instant.EPOCH,Instant.ofEpochSecond(1800000000),
                      t -> order.add(t.provenance().wire().packetIndex())));
              assertEquals(List.of(0,1),order);
              say("case="+i+" order="+order+" legacy="+sqlIds(jdbc).size());
              jdbc.execute("truncate market_ticks,market_tick_deliveries");
            }
            for(boolean rw:new boolean[]{false,true}){
              var ds=new org.postgresql.ds.PGSimpleDataSource();
              ds.setUrl(postgres.getJdbcUrl("postgres","postgres"));ds.setReWriteBatchedInserts(rw);
              var jj=new JdbcTemplate(ds);
              jj.execute("create table sample"+(rw?1:0)+"(id int primary key)");
              var counts=jj.batchUpdate("insert into sample"+(rw?1:0)+" values (?) on conflict do nothing",List.of(new Object[]{1},new Object[]{1}));
              say("rewrite="+rw+" actualCounts="+java.util.Arrays.toString(counts));
              var rr=new JdbcTimescaleTickRepository(jj,new NamedParameterJdbcTemplate(ds),json);
              var items=pair(0,null).stream().map(mapper::toTickEntity).toList();
              assertEquals(2,rr.batchInsertTicks(items));
              assertEquals(0,rr.batchInsertTicks(items));
              var conflict=items.getFirst().withCanonicalInstrumentId(KEY);
              assertThrows(IllegalStateException.class,()->rr.batchInsertTicks(List.of(tickEntity(), conflict)));
              assertEquals(2, count(jdbc));
              say("rewrite="+rw+" persisted="+count(jdbc));
              jdbc.execute("truncate market_ticks,market_tick_deliveries");
            }
            writer.initTransactions();
            var values=pair(0,null);
            for(int i=0;i<2;i++){
              writer.beginTransaction();
              for(var v:values)writer.send(wire(json,v,true)).get(10,TimeUnit.SECONDS);
              writer.commitTransaction();
              var listener=configuration.committedTickPersistenceListener(properties,topics,admin,owner,provider,json,mapper,repository,manager,id.toString());
              final int round=i;
              listener.start();
              try{
                  await(()->groupOffset(admin,listener.getGroupId())>=2+3*round);
                  assertEquals(2,count(jdbc));
                  say("attempt="+i+" committedRows="+count(jdbc)+" nextOffset="+groupOffset(admin,listener.getGroupId()));
              } finally {listener.stop();}
            }
            jdbc.execute("truncate market_ticks,market_tick_deliveries");
            var rows = java.util.stream.IntStream.range(0,10001).mapToObj(i -> tickEntity()).toList();
            long before = System.nanoTime();
            assertEquals(rows.size(),repository.batchInsertTicks(rows));
            long stored = System.nanoTime();
            var keys = new java.util.ArrayList<String>();
            assertEquals(rows.size(), repository.replay(rows.getFirst().instrumentToken(),Instant.EPOCH,
                    Instant.ofEpochSecond(1800000000),t->keys.add(t.provenance().wire().delivery().key())));
            say("10001 insertMs="+(stored-before)/1e6+" replayMs="+(System.nanoTime()-stored)/1e6);
            assertEquals(rows.stream().map(t->t.provenance().wire().delivery().key()).toList(),keys);
        }finally{broker.destroy();}
    }

    private static com.marketdata.persistence.entity.TickEntity tickEntity() {
        return new DefaultPersistenceEntityMapper().toTickEntity(KiteObservationTest.tick(KiteObservationTest.frame(32)));
    }

    private static int count(JdbcTemplate jdbc) {
        return jdbc.queryForObject("SELECT count(*) FROM market_tick_observations",Integer.class);
    }

    private static Set<UUID> sqlIds(JdbcTemplate jdbc) {
        return Set.copyOf(jdbc.query("SELECT tick_id FROM market_ticks", (rows, index) -> rows.getObject(1, UUID.class)));
    }

    private static long groupOffset(Admin admin, String group) throws Exception {
        var positions = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        var position = positions.get(new TopicPartition(TOPIC, 0));
        return position == null ? -1 : position.offset();
    }

    private static void await(CheckedCondition condition) throws Exception {
        long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.reached()) {
            if (System.nanoTime() > end) throw new AssertionError("Committed tick reconciliation did not reach its fence");
            Thread.sleep(100);
        }
    }

    private static ProducerRecord<String, String> wire(ObjectMapper json, NormalizedTick tick, boolean accepted) throws Exception {
        String instance = accepted ? "fixture" + EventMetadata.livePersistenceSuffix(ProviderName.KITE) : "historical-replay";
        var metadata = EventMetadata.create(EventType.TICK_NORMALIZED, tick.instrumentToken(), "1234567890", instance, KEY);
        return new ProducerRecord<>(TOPIC, KEY, json.writeValueAsString(new MarketEventEnvelope<>(metadata, tick)));
    }

    @FunctionalInterface
    private interface CheckedCondition {
        boolean reached() throws Exception;
    }
}
