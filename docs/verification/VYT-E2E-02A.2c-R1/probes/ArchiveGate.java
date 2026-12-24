package com.marketdata.historical.archive;

import com.marketdata.config.application.JacksonConfig;
import com.marketdata.config.kafka.KafkaTopicProperties;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static org.junit.jupiter.api.Assertions.*;

/** Starts only disposable infrastructure. Child JVMs stop with a real outstanding claim. */
public final class ArchiveGate {
    static final KafkaTopicProperties CONFIG = new KafkaTopicProperties("t","m","d","e");
    static final String TOPIC = CONFIG.historicalArchive();
    static final com.fasterxml.jackson.databind.ObjectMapper JSON = new JacksonConfig().objectMapper();

    static DefaultKafkaProducerFactory<String,Object> producer(String host) {
        assertTrue(host.matches("127[.]0[.]0[.]1:[0-9]+"));
        return new DefaultKafkaProducerFactory<>(Map.of("bootstrap.servers",host,"acks","all"),
                new StringSerializer(), new JsonSerializer<>(JSON));
    }

    static void crash(String[] args) throws Exception {
        int port = Integer.parseInt(args[1]);
        var ds = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:postgresql://127.0.0.1:"+port+"/postgres","postgres","");
        var repo = new JdbcHistoricalArchiveOutboxRepository(new NamedParameterJdbcTemplate(ds), JSON);
        var lease = repo.claimByLogicalEventId(UUID.fromString(args[2])).orElseThrow();
        if ("before".equals(args[3])) Runtime.getRuntime().halt(71);
        var event = lease.payload();
        var receipt = new KafkaTemplate<>(producer(args[0])).send(TOPIC,event.canonicalInstrumentId(),event)
                .get(20,TimeUnit.SECONDS);
        assertTrue(receipt.getRecordMetadata().hasOffset());
        Runtime.getRuntime().halt(72);
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 4) { crash(args); return; }
        var broker = new EmbeddedKafkaKraftBroker(1,1,TOPIC,"c1-lost-reply");
        broker.brokerProperties(Map.of("transaction.state.log.min.isr","1","transaction.state.log.replication.factor","1","offsets.topic.replication.factor","1"));
        broker.afterPropertiesSet();
        try {
            String host = broker.getBrokersAsString().replace("localhost","127.0.0.1");
            var factory = producer(host);
            try (var pg = EmbeddedPostgres.builder().setServerConfig("fsync","on").start()) {
                JdbcTemplate db = new JdbcTemplate(pg.getPostgresDatabase());
                for (String version : List.of("V38__historical_archive_outbox","V58__archive_origin_and_conflict","V59__archive_claim_generation"))
                    db.execute(Files.readString(Path.of("src/main/resources/db/migration/"+version+".sql")));
                var repo = new JdbcHistoricalArchiveOutboxRepository(new NamedParameterJdbcTemplate(db),JSON);
                var kafka = new KafkaTemplate<>(factory);
                var dispatcher = new HistoricalArchiveOutboxDispatcher(repo,kafka,CONFIG,3,8,20);
                var fixture = ArchiveReplayTest.fixtures().getFirst();
                var base = ArchiveReplayTest.input(fixture,0);
                for (int i=0;i<3;i++) {
                    var r=ArchiveReplayTest.input(fixture,i);
                    repo.insertPending(r);
                    var id = db.queryForObject("SELECT logical_event_id FROM historical_archive_outbox WHERE revision=?",UUID.class,i);
                    if (i==0) {
                        db.execute("""
                            CREATE FUNCTION reject_done() RETURNS trigger LANGUAGE plpgsql AS $$
                            BEGIN IF NEW.status='PUBLISHED' THEN RAISE EXCEPTION 'induced post-send fault'; END IF;
                            RETURN NEW; END $$;
                            CREATE TRIGGER hold_ack BEFORE UPDATE ON historical_archive_outbox
                            FOR EACH ROW EXECUTE FUNCTION reject_done()
                            """);
                        dispatcher.dispatchNow(id);
                        assertEquals("PENDING",db.queryForObject("SELECT status FROM historical_archive_outbox",String.class));
                        db.execute("DROP TRIGGER hold_ack ON historical_archive_outbox");
                    } else {
                        var child = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                                "@"+args[0], ArchiveGate.class.getName(),host,String.valueOf(pg.getPort()),id.toString(),
                                i==1?"after":"before").inheritIO().start();
                        assertTrue(child.waitFor(50,TimeUnit.SECONDS));
                        assertEquals(i==1?72:71,child.exitValue());
                        assertEquals(1,db.update("UPDATE historical_archive_outbox SET last_attempt_at=now()-interval '1 hour' WHERE logical_event_id=? AND status='DISPATCHING'",id));
                    }
                    dispatcher.sweepPending();
                    dispatcher.dispatchNow(id);
                    assertEquals("PUBLISHED",db.queryForObject("SELECT status FROM historical_archive_outbox WHERE revision=?",String.class,i));
                    assertFalse(repo.markFailed(new HistoricalArchiveOutboxEntry(id,r,0,1),"late",3));
                    System.out.println("C1 SQL "+i+","+id+",published,generation2");
                }
                var view=new ArchiveRevisionHistory(db,JSON);
                for (int i=0;i<3;i++) {
                    var r = ArchiveReplayTest.input(fixture,i);
                    assertEquals(r,view.liveAt(UUID.fromString(base.canonicalInstrumentId()),"KITE","ONE_MINUTE",base.bucketStartTime(),r.knownAt()).value());
                }
                var conflict = JSON.valueToTree(base);
                var node = (com.fasterxml.jackson.databind.node.ObjectNode) conflict;
                String shadow = new UUID(2026,9).toString();
                node.put("canonicalInstrumentId",shadow);
                for(int price : new int[]{100,105}) {
                    node.put("close",price);
                    kafka.send(TOPIC,shadow,JSON.treeToValue(node,HistoricalArchiveRecord.class)).get(10,TimeUnit.SECONDS);
                }
                node.put("knownAt",base.bucketStartTime().plusSeconds(1).toString());
                var tail=kafka.send(TOPIC,shadow,JSON.treeToValue(node,HistoricalArchiveRecord.class)).get(10,TimeUnit.SECONDS);
                assertEquals(7,tail.getRecordMetadata().offset());
                System.out.println("C1 BROKER 8,5-regular,2-conflicting,1-impossible");
                var lostTopic = "c1-lost-reply";
                var lostConfig = new KafkaTopicProperties("t","m",null,null,null,"d","e",lostTopic,null,null,null,null,null);
                var observed = new java.util.concurrent.atomic.AtomicInteger();
                var loseReply = new KafkaTemplate<String,Object>(factory) {
                    @Override public java.util.concurrent.CompletableFuture<org.springframework.kafka.support.SendResult<String,Object>>
                            send(String topic, String key, Object event) {
                        return super.send(topic,key,event).thenApply(ack -> {
                            assertTrue(ack.getRecordMetadata().hasOffset());
                            observed.incrementAndGet();
                            throw new java.util.concurrent.CompletionException(new java.util.concurrent.TimeoutException("hidden reply"));
                        });
                    }
                };
                var fourth = ArchiveReplayTest.input(ArchiveReplayTest.fixtures().get(1),0);
                repo.insertPending(fourth);
                var lostId = db.queryForObject("SELECT logical_event_id FROM historical_archive_outbox WHERE status='PENDING'",UUID.class);
                new HistoricalArchiveOutboxDispatcher(repo,loseReply,lostConfig,3,1,20).dispatchNow(lostId);
                assertEquals(1,observed.get());
                assertEquals("PENDING",db.queryForObject("SELECT status FROM historical_archive_outbox WHERE logical_event_id=?",String.class,lostId));
                new HistoricalArchiveOutboxDispatcher(repo,kafka,lostConfig,3,1,20).sweepPending();
                assertEquals("PUBLISHED",db.queryForObject("SELECT status FROM historical_archive_outbox WHERE logical_event_id=?",String.class,lostId));
                try (var consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<String,byte[]>(
                        Map.of("bootstrap.servers",host,"enable.auto.commit",false,"isolation.level","read_committed"),
                        new org.apache.kafka.common.serialization.StringDeserializer(),
                        new org.apache.kafka.common.serialization.ByteArrayDeserializer())) {
                    var part = new org.apache.kafka.common.TopicPartition(lostTopic,0);
                    consumer.assign(List.of(part));
                    consumer.seek(part,0);
                    assertEquals(2L,consumer.endOffsets(List.of(part)).get(part));
                    long stop = System.nanoTime()+TimeUnit.SECONDS.toNanos(20);
                    int received=0;
                    while(received<2 && System.nanoTime()<stop) {
                        for(var r:consumer.poll(java.time.Duration.ofMillis(500))) {
                            assertEquals(fourth,JSON.readValue(r.value(),HistoricalArchiveRecord.class));
                            received++;
                        }
                    }
                    assertEquals(2,received);
                }
                System.out.println("C1 TIMEOUT lost-reply,2,1,published");
            } finally { factory.destroy(); }
            int code=new ProcessBuilder("cmd.exe","/c","mvn.cmd","-o","-f","flink-datalake/pom.xml",
                    "-Dmbdc.archive.kafka-test=true","-Dmbdc.archive.test-bootstrap="+host,
                    "-Dmbdc.archive.dispatch-probe="+TOPIC,"test").inheritIO().start().waitFor();
            if(code!=0)throw new AssertionError(code);
        } finally { broker.destroy(); }
    }
}
