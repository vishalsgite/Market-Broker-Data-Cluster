package com.marketdata.historical.archive;

import com.marketdata.config.application.JacksonConfig;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.model.MasterVersionRecord;
import com.marketdata.instrument.repository.JdbcInstrumentRepository;
import com.marketdata.instrument.service.MasterOverlapTest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.transaction.support.TransactionTemplate;

import static com.marketdata.historical.archive.ArchiveVintageTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** Additional cross-boundary checks. Requires compiled main and test classes. */
public final class ArchiveEdges {
    public static void main(String[] args) throws Exception {
        try (var env = new Lab()) {
            var tx = new TransactionTemplate(new DataSourceTransactionManager(env.db.getDataSource()));
            var a = MasterOverlapTest.roster(1);
            var b = MasterOverlapTest.roster(2);
            var c = MasterOverlapTest.roster(3);
            var repo = new JdbcInstrumentRepository(new NamedParameterJdbcTemplate(env.db));
            var remaining = c.instruments().stream().filter(row -> row.instrumentToken() != TOKEN).toList();
            // C retires the reused token. Activate only after the first proof has been obtained.
            assertEquals(MasterOverlapTest.expected(2),env.app.delegate.historicalCoverage(
                    ProviderName.KITE,TOKEN,SWITCH,END).canonicalInstrumentId());
            tx.executeWithoutResult(s -> {
                repo.createMasterVersion(MasterVersionRecord.createInitial(c.versionId(),"fixture://synthetic"));
                repo.persistAndActivate(c.versionId(),remaining,List.of());
            });
            env.app.restart();
            assertTrue(env.app.authority.ready(c.versionId()));
            assertTrue(repo.findActiveByToken(TOKEN).isEmpty());
            assertEquals(MasterOverlapTest.expected(1),env.app.authority.historical(
                    TOKEN,a.versionId(),START,START).orElseThrow().canonical());
            assertEquals(MasterOverlapTest.expected(2),env.app.authority.historical(
                    TOKEN,b.versionId(),END,END).orElseThrow().canonical());
            assertTrue(env.app.authority.historical(TOKEN,c.versionId(),END,END).isEmpty());
            var now = env.db.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class).toInstant();
            assertFalse(env.app.delegate.historicalCoverage(ProviderName.KITE,TOKEN,now,now.plusSeconds(1)).isFullyResolved());
            // Stage the original PE window after removal. Mapping outages must not create an intent.
            env.db.execute("ALTER TABLE kite_activation_binding RENAME TO isolated_binding");
            try {
                assertThrows(org.springframework.dao.DataAccessException.class, () ->
                        tx.executeWithoutResult(s -> env.publisher.publishCandleOrThrow(candle(SWITCH),JOB,CHUNK)));
                assertEquals(0,env.db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
            } finally {
                env.db.execute("ALTER TABLE isolated_binding RENAME TO kite_activation_binding");
            }
            tx.executeWithoutResult(s -> env.publisher.publishCandleOrThrow(candle(SWITCH),JOB,CHUNK));
            var first = env.db.queryForObject("SELECT logical_event_id FROM historical_archive_outbox",UUID.class);
            assertNotNull(first);
            System.out.println("EDGE C_REMOVAL 2,CE,PE,ABSENT,OUTAGE_0,RECOVERED_1");
            dispatch(env,first);
            cutoffs(env);
        }
    }

    private static void dispatch(Lab env, UUID id) throws Exception {
        var config = new KafkaTopicProperties("t","m","d","e");
        var topic = config.historicalArchive();
        var broker = new EmbeddedKafkaKraftBroker(1,1,topic);
        broker.brokerProperties(Map.of("offsets.topic.replication.factor","1",
                "transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1"));
        broker.afterPropertiesSet();
        try {
            String host = broker.getBrokersAsString().replace("localhost","127.0.0.1");
            assertTrue(host.matches("127[.]0[.]0[.]1:[0-9]+"));
            var json = new JacksonConfig().objectMapper();
            var factory = new DefaultKafkaProducerFactory<String,Object>(
                    Map.of("bootstrap.servers",host,"acks","all"),new StringSerializer(),new JsonSerializer<>(json));
            try (var consumer = new KafkaConsumer<String,byte[]>(Map.of("bootstrap.servers",host,
                    "enable.auto.commit",false,"isolation.level","read_committed"),
                    new StringDeserializer(),new ByteArrayDeserializer())) {
                var partition = new TopicPartition(topic,0);
                consumer.assign(List.of(partition));
                consumer.seek(partition,0);
                env.db.execute("""
                        CREATE FUNCTION reject_done() RETURNS trigger LANGUAGE plpgsql AS $$
                        BEGIN IF NEW.status='PUBLISHED' THEN RAISE EXCEPTION 'induced post-send fault'; END IF;
                        RETURN NEW; END $$;
                        CREATE TRIGGER hold_ack BEFORE UPDATE ON historical_archive_outbox
                        FOR EACH ROW EXECUTE FUNCTION reject_done()
                        """);
                var dispatcher = new HistoricalArchiveOutboxDispatcher(env.outbox,
                        new KafkaTemplate<>(factory),config,3,8,20);
                dispatcher.dispatchNow(id);
                assertEquals("PENDING",env.db.queryForObject("SELECT status FROM historical_archive_outbox",String.class));
                assertEquals(1,env.db.queryForObject("SELECT attempt_count FROM historical_archive_outbox",Integer.class));
                env.db.execute("DROP TRIGGER hold_ack ON historical_archive_outbox");
                dispatcher.sweepPending();
                dispatcher.dispatchNow(id);
                assertEquals("PUBLISHED",env.db.queryForObject("SELECT status FROM historical_archive_outbox",String.class));
                assertEquals(2L,consumer.endOffsets(List.of(partition)).get(partition));
                var records = new ArrayList<HistoricalArchiveRecord>();
                long stop = System.nanoTime()+Duration.ofSeconds(20).toNanos();
                while (records.size()<2 && System.nanoTime()<stop) {
                    for (var r:consumer.poll(Duration.ofMillis(500))) {
                        assertEquals(MasterOverlapTest.expected(2).toString(),r.key());
                        records.add(json.readValue(r.value(),HistoricalArchiveRecord.class));
                    }
                }
                assertEquals(2,records.size());
                assertEquals(records.getFirst(),records.getLast());
                var row = records.getFirst();
                assertEquals(MasterOverlapTest.expected(2).toString(),row.canonicalInstrumentId());
                assertEquals(0L,row.openInterest());
                assertEquals(5000L,row.volume());
                assertEquals(100,row.close().intValueExact());
                assertNull(row.knownAt());
                assertEquals(SWITCH,row.bucketStartTime());
                assertEquals(JOB,row.sourceJobId());
                assertEquals(CHUNK,row.sourceChunkId());
                assertEquals(id,HistoricalArchiveRecord.computeLogicalEventId(row.canonicalInstrumentId(),
                        row.provider(),row.interval(),row.bucketStartTime(),row.sourceSystem(),row.archiveSequence()));
                assertEquals(1,env.outbox.countsForJob(JOB).orElseThrow().confirmed());
                System.out.println("EDGE ACK 1_PENDING,1_RETRY,2_PHYSICAL,1_LOGICAL,PE,OI_ZERO");
            } finally {
                factory.destroy();
            }
        } finally {
            broker.destroy();
        }
    }

    private static void cutoffs(Lab env) {
        var json = new JacksonConfig().objectMapper();
        var oracle = new ArchiveRevisionHistory(env.db,json);
        var fixture = ArchiveReplayTest.fixtures().getFirst();
        Instant same = START.plusSeconds(300);
        for (int revision : new int[]{2,0,1}) {
            var r = ArchiveReplayTest.input(fixture,revision);
            var candidate = new HistoricalArchiveRecord(r.schemaVersion(),r.recordId(),r.canonicalInstrumentId(),
                    r.provider(),r.providerInstrumentToken(),r.exchange(),r.segment(),r.tradingSymbol(),r.interval(),
                    r.bucketStartTime(),r.bucketEndTime(),r.open(),r.high(),r.low(),r.close(),r.volume(),
                    r.openInterest(),r.sourceJobId(),r.sourceChunkId(),r.ingestedAt(),r.sourceSystem(),
                    r.archiveSequence(),revision>0?same:r.knownAt());
            env.outbox.insertPending(candidate);
        }
        for (int nanos : new int[]{-1,0,1}) {
            var v = oracle.liveAt(new UUID(2026,4),"KITE","ONE_MINUTE",START,same.plusNanos(nanos));
            assertEquals(nanos<0?0:2,v.value().archiveSequence());
            assertEquals(nanos<0?100:101,v.value().close().intValueExact());
        }
        System.out.println("EDGE TIE 100,101,101,ORDER_201");
    }
}
