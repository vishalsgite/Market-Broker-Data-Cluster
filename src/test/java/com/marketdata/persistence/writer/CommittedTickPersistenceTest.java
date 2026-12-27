package com.marketdata.persistence.writer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.ingestion.parser.KiteObservationTest;
import com.marketdata.publishing.service.MarketDataPublishingService;
import com.marketdata.recovery.replay.HistoricalStreamReplayEngine;
import com.marketdata.recovery.replay.ReplayRequest;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@EnabledIfSystemProperty(named = "mbdc.recovery.kafka-test", matches = "true")
public class CommittedTickPersistenceTest {
    private static final String TOPIC = "marketdata.ticks.normalized";
    private static final String KEY = UUID.randomUUID().toString();

    @Test
    void exactNumericAndIsoReceiptIdentity() throws Exception {
        var t = KiteObservationTest.tick(KiteObservationTest.frame(184));
        for (var json : List.of(new ObjectMapper().findAndRegisterModules(),
                new com.marketdata.config.application.JacksonConfig().objectMapper())) {
            var input = wire(json, t, true);
            var record = new org.apache.kafka.clients.consumer.ConsumerRecord<>(TOPIC, 0, 1, KEY, input.value());
            var reader = json.readerFor(json.getTypeFactory().constructParametricType(
                    MarketEventEnvelope.class, NormalizedTick.class));
            var mapper = new DefaultPersistenceEntityMapper();
            var entity = CommittedTickPersistence.decode(record, reader, json, mapper, ProviderName.KITE);
            assertThat(entity.systemIngressTimestamp()).isEqualTo(KiteObservationTest.RECEIPT);
            assertThat(entity.tickId()).isEqualTo(mapper.toTickEntity(t).tickId());
            assertThat(entity.provenance().wire()).isEqualTo(t.wireObservation());
        }
    }

    @org.junit.jupiter.api.io.TempDir
    java.nio.file.Path archive;

    @Test
    void joiningDuringSqlCannotAdvanceOffsetsAndExpiredInputCannotBeSkipped() throws Exception {
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
        broker.brokerProperties(Map.of("offsets.topic.replication.factor","1"));
        broker.afterPropertiesSet();
        var bootstrap=broker.getBrokersAsString();
        var partition=new TopicPartition(TOPIC,0);
        var entered=new java.util.concurrent.CountDownLatch(1);
        var release=new java.util.concurrent.CountDownLatch(1);
        var owner=mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        Mockito.doAnswer(call->{
            entered.countDown();
            if(!release.await(60,TimeUnit.SECONDS)) throw new IllegalStateException("test fence not released");
            return null;
        }).when(owner).lockCurrentOwner();
        var json=new ObjectMapper().findAndRegisterModules();
        var properties=new KafkaProperties();
        properties.setBootstrapServers(List.of(bootstrap));
        var topics=new KafkaTopicProperties(TOPIC,"candle","quality","system");
        var mapper=new DefaultPersistenceEntityMapper();
        var cfg=new CommittedTickPersistence();
        try(var pg=EmbeddedPostgres.builder().start();
            var admin=Admin.create(Map.of("bootstrap.servers",bootstrap));
            var out=new KafkaProducer<String,String>(Map.of("bootstrap.servers",bootstrap),
                    new StringSerializer(),new StringSerializer())) {
            var id=admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10,TimeUnit.SECONDS).get(TOPIC).topicId();
            var source=pg.getPostgresDatabase();
            var db=new JdbcTemplate(source);
            installTicks(db);
            var repo=new JdbcTimescaleTickRepository(db,new NamedParameterJdbcTemplate(source),json);
            var tx=new DataSourceTransactionManager(source);
            var first=cfg.committedTickPersistenceListener(properties,topics,admin,owner,new LiveMarketDataProvider(),
                    json,mapper,repo,tx,id.toString());
            var second=cfg.committedTickPersistenceListener(properties,topics,admin,owner,new LiveMarketDataProvider(),
                    json,mapper,repo,tx,id.toString());
            String group=first.getGroupId();
            out.send(wire(json,tick(1),true)).get(15,TimeUnit.SECONDS);
            first.start();
            try {
                assertThat(entered.await(30,TimeUnit.SECONDS)).isTrue();
                second.start();
                await(()->admin.describeConsumerGroups(List.of(group)).all().get(5,TimeUnit.SECONDS)
                        .get(group).state()==org.apache.kafka.common.ConsumerGroupState.PREPARING_REBALANCE);
                assertThat(groupOffset(admin,group)).isLessThanOrEqualTo(0);
                assertThat(sqlIds(db)).isEmpty();
                release.countDown();
                first.stop();
                out.send(wire(json,tick(2),true)).get(15,TimeUnit.SECONDS);
                await(()->groupOffset(admin,group)==2);
                assertThat(sqlIds(db)).containsExactlyInAnyOrder(mapper.toTickEntity(tick(1)).tickId(),
                        mapper.toTickEntity(tick(2)).tickId());
            } finally {
                release.countDown();
                first.stop();
                second.stop();
            }
            // Simulate a different reader paused beyond retention. Use the actual assignment check.
            var delete=org.apache.kafka.clients.admin.RecordsToDelete.beforeOffset(1);
            admin.deleteRecords(Map.of(partition,delete)).all().get(20,TimeUnit.SECONDS);
            try(var cold=new org.apache.kafka.clients.consumer.KafkaConsumer<String,String>(
                    Map.of("bootstrap.servers",bootstrap,"group.id","stale-fixture","enable.auto.commit",false),
                    new org.apache.kafka.common.serialization.StringDeserializer(),
                    new org.apache.kafka.common.serialization.StringDeserializer())) {
                cold.assign(List.of(partition));
                assertThat(cold.beginningOffsets(List.of(partition)).get(partition)).isGreaterThan(0L);
                var check=(org.springframework.kafka.listener.ConsumerAwareRebalanceListener)
                        first.getContainerProperties().getConsumerRebalanceListener();
                org.assertj.core.api.Assertions.assertThatThrownBy(()->check.onPartitionsAssigned(cold,List.of(partition)))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("outside retained offsets");
                assertThat(groupOffset(admin,"stale-fixture")).isEqualTo(-1);
            }
        } finally { broker.destroy(); }
    }

    @Test
    void reconcilesCommittedIdentitiesInSqlAndResumesWithoutDuplicates() throws Exception {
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
        var expected = new HashSet<UUID>();
        try (var postgres = EmbeddedPostgres.builder().start();
             var admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
             var writer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", bootstrap,
                     "transactional.id", "isolated-accepted-source"), new StringSerializer(), new StringSerializer())) {
            var source = postgres.getPostgresDatabase();
            var jdbc = new JdbcTemplate(source);
            installTicks(jdbc);
            var repository = new JdbcTimescaleTickRepository(jdbc, new NamedParameterJdbcTemplate(source), json);
            var manager = new DataSourceTransactionManager(source);
            var topics = new KafkaTopicProperties(TOPIC, "candle", "quality", "system");
            var id = admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10, TimeUnit.SECONDS).get(TOPIC).topicId();
            writer.initTransactions();
            writer.beginTransaction();
            var tick = tick(0);
            for (int i = 0; i < 32; i++) {
                var next = tick(i);
                expected.add(mapper.toTickEntity(next).tickId());
                writer.send(wire(json, next, true)).get(5, TimeUnit.SECONDS);
            }
            writer.send(wire(json, tick, true)).get(5, TimeUnit.SECONDS);
            writer.send(wire(json, tick(90), false)).get(5, TimeUnit.SECONDS);
            writer.commitTransaction();
            writer.beginTransaction();
            writer.send(wire(json, tick(91), true)).get(5, TimeUnit.SECONDS);
            writer.abortTransaction();
            assertThat(sqlIds(jdbc)).isEmpty();

            var first = configuration.committedTickPersistenceListener(properties, topics, admin, owner, provider,
                    json, mapper, repository, manager, id.toString());
            first.start();
            try {
                await(() -> sqlIds(jdbc).equals(expected));
                assertThat(jdbc.queryForObject("SELECT count(*) FROM market_ticks", Integer.class)).isEqualTo(32);
                await(() -> groupOffset(admin, first.getGroupId()) >= 34);
            } finally {
                first.stop();
            }

            var replacement = configuration.committedTickPersistenceListener(properties, topics, admin, owner, provider,
                    json, mapper, repository, manager, id.toString());
            writer.beginTransaction();
            writer.send(wire(json, tick, true)).get(5, TimeUnit.SECONDS);
            var later = tick(92);
            expected.add(mapper.toTickEntity(later).tickId());
            long finalOffset = writer.send(wire(json, later, true)).get(5, TimeUnit.SECONDS).offset();
            writer.commitTransaction();
            replacement.start();
            try {
                await(() -> groupOffset(admin, replacement.getGroupId()) > finalOffset);
                assertThat(sqlIds(jdbc)).containsExactlyInAnyOrderElementsOf(expected);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM market_ticks", Integer.class)).isEqualTo(33);

                var receipt = KiteObservationTest.RECEIPT;
                var inputs = List.of(KiteObservationTest.frame(8), KiteObservationTest.frame(28),
                        KiteObservationTest.word(32, 24, 12), KiteObservationTest.frame(44),
                        KiteObservationTest.frame(184), KiteObservationTest.frame(188),
                        KiteObservationTest.word(184, 60, 0), KiteObservationTest.word(184, 60, 1750000005));
                var sent = new java.util.ArrayList<NormalizedTick>();
                writer.beginTransaction();
                for (byte[] bytes : inputs) {
                    var observation = KiteObservationTest.event(bytes, receipt.plusMillis(sent.size())).tick();
                    sent.add(observation);
                    expected.add(mapper.toTickEntity(observation).tickId());
                    writer.send(wire(json, observation, true)).get(5, TimeUnit.SECONDS);
                }
                // Each additional record is a separate receipt. Keep token fixed for this
                // one-partition identity test. The JSON mutation suite also varies token.
                for (int size : new int[]{8, 28, 32, 44, 184, 188}) {
                    for (int offset = 4; offset < size; offset += 4) {
                        byte[] bytes = KiteObservationTest.frame(size);
                        boolean orders = offset >= 64 && offset < 184 && (offset - 64) % 12 == 8;
                        bytes[4 + offset + (orders ? 1 : 3)] ^= 1;
                        var t = KiteObservationTest.event(bytes, receipt.plusMillis(sent.size())).tick();
                        sent.add(t);
                        assertThat(expected.add(mapper.toTickEntity(t).tickId())).isTrue();
                        writer.send(wire(json, t, true)).get(5, TimeUnit.SECONDS);
                    }
                }
                assertThat(sent).hasSize(123);
                writer.commitTransaction();
                await(() -> sqlIds(jdbc).equals(expected));
                var archiver = new com.marketdata.persistence.archive.GzipJsonlLocalArchiver(repository,
                        mock(com.marketdata.persistence.repository.ArchiveManifestRepository.class), json, archive.toString());
                archiver.archiveTradingDayTicks(java.time.LocalDate.of(2025, 6, 15));
                try (var input = new java.util.zip.GZIPInputStream(java.nio.file.Files.newInputStream(
                        archive.resolve("market_ticks_2025-06-15.jsonl.gz")))) {
                    var lines = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).lines().toList();
                    assertThat(lines).hasSize(sent.size());
                    for (String line : lines) {
                        var archived = json.readValue(line, com.marketdata.persistence.entity.TickEntity.class);
                        assertThat(archived.provenance()).isIn(sent.stream().map(t -> mapper.toTickEntity(t).provenance()).toList());
                    }
                }
                var publishing = mock(MarketDataPublishingService.class);
                var ids = mock(NumericTraceIdAllocator.class);
                when(ids.nextId()).thenReturn("1234567890");
                when(publishing.publishPinnedTick(Mockito.any(),Mockito.anyString(),Mockito.nullable(String.class)))
                        .thenReturn(java.util.concurrent.CompletableFuture.completedFuture(
                                mock(com.marketdata.publishing.model.PublishReceipt.class)));
                var engine = new HistoricalStreamReplayEngine(null, null, repository, publishing, ids);
                engine.replayHistoricalWindow(new ReplayRequest(257, receipt.minusSeconds(60),
                        receipt.plusSeconds(60), true, false, 1));
                var capture = ArgumentCaptor.forClass(NormalizedTick.class);
                Mockito.verify(publishing, Mockito.times(sent.size()))
                        .publishPinnedTick(capture.capture(), Mockito.eq("1234567890"), Mockito.nullable(String.class));
                assertThat(capture.getAllValues().stream().map(json::valueToTree).toList())
                        .containsExactlyInAnyOrderElementsOf(sent.stream().map(json::valueToTree).toList());
            } finally {
                replacement.stop();
            }
        } finally {
            broker.destroy();
        }
    }

    /** Send the exact normalization envelopes, including a duplicate, before the local batch replay. */
    public static void reconcile(List<MarketEventEnvelope<NormalizedTick>> events,
                                 List<com.marketdata.persistence.entity.TickEntity> ticks, JdbcTemplate jdbc,
                                 LiveGatewayOwnership owner, java.nio.file.Path target) throws Exception {
        var broker = new EmbeddedKafkaKraftBroker(1, 1, TOPIC);
        broker.brokerProperties(Map.of("transaction.state.log.min.isr", "1",
                "transaction.state.log.replication.factor", "1", "offsets.topic.replication.factor", "1"));
        broker.afterPropertiesSet();
        String bootstrap=broker.getBrokersAsString();
        var properties=new KafkaProperties();
        properties.setBootstrapServers(List.of(bootstrap));
        var json=new com.marketdata.config.application.JacksonConfig().objectMapper();
        try (var admin=Admin.create(Map.of("bootstrap.servers",bootstrap));
             var writer=new KafkaProducer<String,String>(Map.of("bootstrap.servers",bootstrap,
                     "transactional.id","quote-route"),new StringSerializer(),new StringSerializer())) {
            var source=jdbc.getDataSource();
            installTicks(jdbc);
            var repository=new JdbcTimescaleTickRepository(jdbc,new NamedParameterJdbcTemplate(source),json);
            var topics=new KafkaTopicProperties(TOPIC,"candle","quality","system");
            var id=admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10,TimeUnit.SECONDS).get(TOPIC).topicId();
            writer.initTransactions();
            writer.beginTransaction();
            long last=-1;
            for (int n:List.of(0,1,2,1)) {
                var event=events.get(n);
                last=writer.send(new ProducerRecord<>(TOPIC,event.metadata().canonicalInstrumentId(),
                        json.writeValueAsString(event))).get(10,TimeUnit.SECONDS).offset();
            }
            writer.commitTransaction();
            owner.checkRegistration();
            var listener=new CommittedTickPersistence().committedTickPersistenceListener(properties,topics,admin,owner,
                    new LiveMarketDataProvider(),json,new DefaultPersistenceEntityMapper(),repository,
                    new DataSourceTransactionManager(source),id.toString());
            final long bound=last;
            listener.start();
            try {
                await(()->groupOffset(admin,listener.getGroupId())>bound);
            } finally {
                listener.stop();
            }
            assertThat(sqlIds(jdbc)).containsExactlyInAnyOrderElementsOf(ticks.stream().map(t->t.tickId()).toList());
            repository.batchInsertTicks(ticks);
            var result=new java.util.ArrayList<com.marketdata.persistence.entity.TickEntity>();
            repository.replay(ticks.getFirst().instrumentToken(),ticks.getFirst().time().minusSeconds(1),
                    ticks.getLast().time().plusSeconds(2),result::add);
            assertThat(result).hasSize(3);
            for (var actual:result) {
                var expected=ticks.stream().filter(t->t.tickId().equals(actual.tickId())).findFirst().orElseThrow();
                assertThat(actual.canonicalInstrumentId()).isEqualTo(expected.canonicalInstrumentId());
                assertThat(actual.systemIngressTimestamp()).isEqualTo(expected.systemIngressTimestamp());
                assertThat(actual.lastPrice()).isEqualByComparingTo(expected.lastPrice());
                assertThat(actual.openInterest()).isEqualTo(expected.openInterest());
                assertThat(actual.volumeTraded()).isEqualTo(expected.volumeTraded());
                assertThat(actual.provenance().wire().delivery()).isEqualTo(expected.provenance().wire().delivery());
            }
            var day = ticks.getFirst().time().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate();
            var cold = new com.marketdata.persistence.archive.GzipJsonlLocalArchiver(repository,
                    mock(com.marketdata.persistence.repository.ArchiveManifestRepository.class),json,target.toString());
            var staged = cold.archiveTradingDayTicks(day);
            var original = java.nio.file.Path.of(java.net.URI.create(staged.storageUri()));
            byte[] before = java.nio.file.Files.readAllBytes(original);
            var second = cold.archiveTradingDayTicks(day);
            assertThat(second.storageUri()).isNotEqualTo(staged.storageUri());
            assertThat(java.nio.file.Files.readAllBytes(original)).isEqualTo(before);
            var archivedIds = new java.util.HashSet<>();
            try (var stream = new java.util.zip.GZIPInputStream(java.nio.file.Files.newInputStream(
                    target.resolve("market_ticks_"+day+".jsonl.gz")));
                 var reader = new java.io.BufferedReader(new java.io.InputStreamReader(stream,java.nio.charset.StandardCharsets.UTF_8))) {
                for (String line; (line=reader.readLine())!=null;) {
                    var archived = json.readValue(line,com.marketdata.persistence.entity.TickEntity.class);
                    var expected = result.stream().filter(t -> t.tickId().equals(archived.tickId())).findFirst().orElseThrow();
                    assertThat(archivedIds.add(archived.tickId())).isTrue();
                    assertThat(json.valueToTree(archived).toString()).isEqualTo(json.valueToTree(expected).toString());
                }
            }
            assertThat(archivedIds).hasSize(3);
            System.out.println("A2 QUOTE_MAPPING 4,3,3,3,GZIP_FIELDS");
            System.out.println("R23 KAFKA 3,4,3,3,COMMITTED,REPLAYED");
        } finally {
            broker.destroy();
        }
    }

    private static void installTicks(JdbcTemplate jdbc) throws Exception {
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
        jdbc.execute(java.nio.file.Files.readString(java.nio.file.Path.of(
                "src/main/resources/db/migration/V50__market_tick_deliveries.sql")));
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

    private static NormalizedTick tick(int sequence) {
        Instant exchange = Instant.parse("2026-12-15T05:00:00Z");
        return new NormalizedTick(101L, exchange.plusNanos(1_000L * (sequence + 1)), new BigDecimal("123.45"),
                50, (long) sequence, null, null, null, null, exchange, TimestampSource.EXCHANGE_WIRE, null);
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

    @Test
    void candleReplayRequiresDurableBindingAndAnActualReceipt() {
        var ids = mock(NumericTraceIdAllocator.class);
        when(ids.nextId()).thenReturn("1234567890");
        var publishing = mock(MarketDataPublishingService.class);
        var candles = mock(com.marketdata.candle.repository.CandleRepository.class);
        var engine = new HistoricalStreamReplayEngine(null,candles,null,publishing,ids);
        var t = Instant.parse("2026-11-11T04:30:00Z");
        var request = new ReplayRequest(501,t,t.plusSeconds(60),false,true,1);
        var minute = com.marketdata.candle.model.TimeFrame.ONE_MINUTE;
        var p = java.math.BigDecimal.TEN;
        var bar = new com.marketdata.candle.model.CandleBar(501,t,t.plusSeconds(60),minute,
                p,p,p,p,0,0L,1,true,false,t.plusSeconds(1000));
        when(candles.findHistoricalRange(501,t,t.plusSeconds(60),minute)).thenReturn(List.of(bar));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,() -> engine.replayHistoricalWindow(request));
        Mockito.verifyNoInteractions(publishing);
        var id = new java.util.UUID(1234,5);
        var stored = t.plusSeconds(61);
        when(candles.replayBinding(bar)).thenReturn(java.util.Optional.of(
                new com.marketdata.candle.repository.CandleRepository.ReplayBinding(id,stored)));
        var evidence = new com.marketdata.candle.model.CandleBar(501,t,t.plusSeconds(60),minute,
                p,p,p,p,0,0L,1,true,false,stored);
        when(publishing.publishPinnedCandle(evidence,"1234567890",id.toString()))
                .thenReturn(java.util.concurrent.CompletableFuture.failedFuture(new IllegalStateException("lost acknowledgement")))
                .thenReturn(java.util.concurrent.CompletableFuture.completedFuture(
                        mock(com.marketdata.publishing.model.PublishReceipt.class)));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,() -> engine.replayHistoricalWindow(request));
        assertThat(engine.replayHistoricalWindow(request).candlesReplayed()).isEqualTo(1);
        Mockito.verify(publishing,Mockito.times(2)).publishPinnedCandle(evidence,"1234567890",id.toString());
    }

    @Test
    void quantitiesAndWireClocksMustNotBeCoerced() throws Exception {
        var json = new com.marketdata.config.application.JacksonConfig().objectMapper();
        var sample = wire(json, KiteObservationTest.tick(KiteObservationTest.frame(184)), true).value();
        var reader = json.readerFor(json.getTypeFactory().constructParametricType(
                MarketEventEnvelope.class, NormalizedTick.class));
        java.util.function.Consumer<String> decode = value -> CommittedTickPersistence.decode(
                new org.apache.kafka.clients.consumer.ConsumerRecord<>(TOPIC, 0, 1, KEY, value),
                reader, json, new DefaultPersistenceEntityMapper(), ProviderName.KITE);
        decode.accept(sample);
        var mutations = List.of(
                sample.replace("\"totalVolume\":4500", "\"totalVolume\":4500.9"),
                sample.replace("\"exchangeSeconds\":1749999999", "\"exchangeSeconds\":1749999998"),
                sample.replace("\"lastTradeSeconds\":1749999988", "\"lastTradeSeconds\":1749999987"),
                sample.replace("\"totalVolume\":4500", "\"totalVolume\":0,\"totalVolume\":4500"));
        org.junit.jupiter.api.Assertions.assertAll(mutations.stream().map(value -> () -> {
            assertThat(value).isNotEqualTo(sample);
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> decode.accept(value));
        }));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void lastTradePrecisionAndDeliveryConflicts(boolean rewrite) throws Exception {
        try (var pg = EmbeddedPostgres.builder().start()) {
            var source = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                    "jdbc:postgresql://127.0.0.1:" + pg.getPort() + "/postgres?reWriteBatchedInserts=" + rewrite,
                    "postgres", "");
            var jdbc = new org.springframework.jdbc.core.JdbcTemplate(source);
            installTicks(jdbc);
            var repository = new JdbcTimescaleTickRepository(jdbc,
                    new org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate(jdbc));
            var exchange = Instant.parse("2026-12-15T04:30:00Z");
            var trade = exchange.minusSeconds(2).plusNanos(123456789);
            var receipt = exchange.plusMillis(250).plusNanos(789);
            var mapper = new DefaultPersistenceEntityMapper();
            var original = mapper.toTickEntity(captured(1, exchange, trade, receipt, 12001, 1000, 29))
                    .withCanonicalInstrumentId(KEY);
            var independent = mapper.toTickEntity(captured(2, exchange, trade, receipt, 12001, 1000, 29))
                    .withCanonicalInstrumentId(KEY);
            assertThat(repository.batchInsertTicks(List.of(original, original, independent))).isEqualTo(2);
            assertThat(repository.batchInsertTicks(List.of(original))).isZero();
            var rows = repository.findTicksByTokenAndTimeRange(257, exchange, exchange.plusSeconds(1), 10);
            assertThat(rows).hasSize(2);
            var changes = List.of(
                    captured(1, exchange, trade, receipt, 12001, 1001, 29),
                    captured(1, exchange, trade, receipt, 12002, 1000, 29),
                    captured(1, exchange, trade, receipt.plusNanos(1), 12001, 1000, 29),
                    captured(1, exchange, trade, receipt, 12001, 1000, 30),
                    captured(1, exchange, trade.plusNanos(1), receipt, 12001, 1000, 29));
            System.out.printf("FIELDS rewrite=%s rows=%d receipt=%s trade=%s%n", rewrite, rows.size(),
                    rows.getFirst().systemIngressTimestamp(), rows.getFirst().lastTradedTimestamp());
            org.junit.jupiter.api.Assertions.assertAll(
                    () -> assertThat(rows).allSatisfy(row -> {
                        assertThat(row.systemIngressTimestamp()).isEqualTo(receipt);
                        assertThat(row.lastTradedTimestamp()).isEqualTo(trade);
                        assertThat(row.exchangeTimestamp()).isEqualTo(exchange);
                        assertThat(row.canonicalInstrumentId()).isEqualTo(KEY);
                        assertThat(row.marketDepth().bids()).containsExactly(original.marketDepth().bids());
                        assertThat(row.marketDepth().asks()).containsExactly(original.marketDepth().asks());
                    }),
                    () -> org.junit.jupiter.api.Assertions.assertAll(changes.stream().map(change -> () ->
                            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                                    () -> repository.batchInsertTicks(List.of(
                                            mapper.toTickEntity(change).withCanonicalInstrumentId(KEY)))))),
                    () -> org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                            () -> repository.batchInsertTicks(List.of(mapper.toTickEntity(
                                    captured(3, exchange, trade, receipt, 12001, 1000, 29))
                                    .withCanonicalInstrumentId("invalid")))));
            assertThat(jdbc.queryForObject("select count(*) from market_tick_deliveries", Long.class)).isEqualTo(2);
        }
    }

    // Generic normalized capture with sub-microsecond clocks. Kite wire epochs themselves are seconds.
    private static NormalizedTick captured(int position, Instant exchange, Instant trade, Instant receipt,
                                            int price, long oi, int lastQuantity) {
        var sample = KiteObservationTest.tick(KiteObservationTest.word(184, 64 + 9 * 12, lastQuantity));
        var id = new com.marketdata.observation.Delivery("KITE", new UUID(1, 1), 1, position, 0);
        var wire = new com.marketdata.common.models.WireObservation("FIXTURE", new UUID(1, 2), position, null, id);
        return new NormalizedTick(257, receipt, BigDecimal.valueOf(price, 2), 33, 4500L,
                sample.averagePrice(), oi, 1800L, 900L, exchange, TimestampSource.EXCHANGE_WIRE,
                sample.marketDepth(), 300, 301, trade, wire);
    }
}
