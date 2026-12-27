package com.marketdata.dhan;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.kafka.KafkaProducerConfig;
import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.*;
import org.testcontainers.utility.DockerImageName;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Each container and JVM belongs to this test. SQL seeds are pending outbox
 * fixtures, not broker receipts. The consumer is a separate idempotency witness. */
@EnabledIfSystemProperty(named="isolated.test.infrastructure", matches="true")
class OutboxRecoveryTest {
    static final ObjectMapper JSON=new ObjectMapper();
    static final String TOPIC="offline.dhan";
    static final String BODY="{\"provider\":\"DHAN\",\"delivery\":\"day-a\",\"price\":100.25,\"oi\":0,\"analyticsEligible\":false}";

    static JdbcTemplate db(String url) {
        return new JdbcTemplate(new DriverManagerDataSource(url,"test","test"));
    }
    static KafkaTemplate<String,Object> producer(String address) {
        var properties=new KafkaProperties();
        properties.setBootstrapServers(List.of(address));
        properties.getProducer().getProperties().put("max.block.ms","2000");
        return new KafkaProducerConfig(JSON,properties).durableKafkaTemplate();
    }
    static void publish(JdbcTemplate jdbc,String address,boolean halt) {
        var owner=GatewayGenerationTest.gateway(jdbc);
        owner.initialize();
        var real=producer(address);
        try {
            var template=real;
            if(halt) {
                template=spy(real);
                doAnswer(call -> {
                    real.send(TOPIC,"day-a",call.getArgument(2,Object.class)).get(30,TimeUnit.SECONDS);
                    Runtime.getRuntime().halt(87);
                    return null;
                }).when(template).send(eq(TOPIC),eq("day-a"),any(Object.class));
            }
            new DhanStore(owner,null,JSON,jdbc,template,null).publish();
        } finally {
            ((DefaultKafkaProducerFactory<?,?>)real.getProducerFactory()).destroy();
            try { assertEquals(1,GatewayGenerationTest.fence(jdbc,owner.executionId(),owner.generation())); }
            catch(Exception e) { throw new AssertionError(e); }
        }
    }
    static void seed(JdbcTemplate jdbc) {
        jdbc.update("""
            INSERT INTO dhan_acquisition(delivery,gateway,master,source_id,product,received_at,evidence,topic)
            VALUES('day-a',1,?,?,'FULL','2026-01-02T04:00:00Z',?::jsonb,?)
            """,UUID.randomUUID(),UUID.randomUUID(),BODY,TOPIC);
    }
    static int pending(JdbcTemplate jdbc) {
        return jdbc.queryForObject("select count(*) from dhan_acquisition where evidence=?::jsonb and acknowledged_at is null",Integer.class,BODY);
    }
    static KafkaConsumer<String,String> reader(String address) {
        return new KafkaConsumer<>(Map.of("bootstrap.servers",address,"isolation.level","read_committed",
                "group.id","day10","enable.auto.commit",false,"auto.offset.reset","earliest"),
                new StringDeserializer(),new StringDeserializer());
    }
    static int read(JdbcTemplate jdbc, String address, boolean halt) throws Exception {
        try(var c=reader(address)) {
            var topic=new TopicPartition(TOPIC,0);
            c.assign(List.of(topic));
            long end=c.endOffsets(List.of(topic)).get(topic);
            int count=0;
            long stop=System.nanoTime()+TimeUnit.SECONDS.toNanos(25);
            while(c.position(topic)<end && System.nanoTime()<stop) {
                for(var rec:c.poll(Duration.ofSeconds(1))) {
                    assertEquals("day-a",rec.key());
                    assertEquals(JSON.readTree(BODY),JSON.readTree(rec.value()));
                    jdbc.update("insert into fixture_effects values (?,?::jsonb) on conflict do nothing",rec.key(),rec.value());
                    count++;
                    if(halt) Runtime.getRuntime().halt(88);
                }
            }
            assertEquals(end,c.position(topic));
            c.commitSync();
            return count;
        }
    }
    public static void main(String[] args) throws Exception {
        var jdbc=db(args[1]);
        switch(args[0]) {
            case "86" -> { seed(jdbc); Runtime.getRuntime().halt(86); }
            case "87" -> publish(jdbc,args[2],true);
            case "88" -> read(jdbc,args[2],true);
            default -> throw new IllegalArgumentException();
        }
    }
    static void crash(int where,String url,String address) throws Exception {
        var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx256m","-cp",System.getProperty("java.class.path"),OutboxRecoveryTest.class.getName(),
                ""+where,url,address).inheritIO().start();
        try {
            assertTrue(child.waitFor(75,TimeUnit.SECONDS));
            assertEquals(where,child.exitValue());
        } finally { if(child.isAlive()) child.destroyForcibly().waitFor(); }
    }

    // Docker Desktop can assign a different random port on a container restart.
    // Keep the same loopback endpoints for the lifetime of these test clients.
    private static void endpoint(GenericContainer<?> container, int port) throws Exception {
        try (var socket=new java.net.ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"))) {
            int local=socket.getLocalPort();
            container.withCreateContainerCmdModifier(cmd->cmd.getHostConfig().withPortBindings(
                    new com.github.dockerjava.api.model.PortBinding(
                            com.github.dockerjava.api.model.Ports.Binding.bindIpAndPort("127.0.0.1",local),
                            com.github.dockerjava.api.model.ExposedPort.tcp(port))));
        }
    }

    private static void verifyCompression(JdbcTemplate db) {
        var mapper=new com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper();
        var rows=java.util.stream.IntStream.of(11,12).mapToObj(raw->mapper.toTickEntity(
                com.marketdata.ingestion.parser.KiteObservationTest.tick(
                        com.marketdata.ingestion.parser.KiteObservationTest.word(32,24,raw)))).toList();
        var repository=new com.marketdata.persistence.repository.JdbcTimescaleTickRepository(db,
                new org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate(db.getDataSource()),
                new com.marketdata.config.application.JacksonConfig().objectMapper());
        assertEquals(2,repository.batchInsertTicks(rows));
        String read="""
                SELECT (observation_provenance#>>'{wire,fields,indexChangeRaw}')::integer
                FROM market_tick_observations ORDER BY 1
                """;
        assertEquals(List.of(11,12),db.queryForList(read,Integer.class));
        assertFalse(db.queryForList("SELECT compress_chunk(c,true)::text FROM show_chunks('market_ticks') c",
                String.class).isEmpty());
        assertEquals(1,db.queryForObject("select count(*) from timescaledb_information.chunks " +
                "where hypertable_name='market_ticks' and is_compressed",Integer.class));
        assertEquals(0,db.queryForObject("select count(*) from timescaledb_information.jobs " +
                "where hypertable_name='market_ticks' and proc_name='policy_retention'",Integer.class));
        assertEquals(List.of(11,12),db.queryForList(read,Integer.class));
        assertEquals(0,repository.batchInsertTicks(rows));
    }

    @Test void populatedUpgradeRollbackRestartAndAmbiguousPublication() throws Exception {
        try(var pg=new PostgreSQLContainer<>(DockerImageName.parse("timescale/timescaledb-ha:pg16")
                .asCompatibleSubstituteFor("postgres"));
            var redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
            var kafka=new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
                    .withKraft().withEnv("KAFKA_HEAP_OPTS","-Xms128m -Xmx320m")) {
            endpoint(pg,5432);
            pg.start();
            var jdbc=db(pg.getJdbcUrl());
            var ds=jdbc.getDataSource();
            Flyway.configure().dataSource(ds).target("61").load().migrate();
            crash(86,pg.getJdbcUrl(),"-");
            assertEquals(1,pending(jdbc));
            var flyway=Flyway.configure().dataSource(ds).load();
            var version=jdbc.queryForObject("select script from flyway_schema_history where version='61'",String.class);
            assertEquals("V61__dhan_acquisition.sql",version);
            var missing=Flyway.configure().dataSource(ds).locations("classpath:no-fixture-migrations")
                    .ignoreMigrationPatterns(new String[0]).load();
            assertThrows(FlywayException.class,missing::validate);
            assertEquals(1,pending(jdbc));
            jdbc.execute("create table dhan_chart_approval(fixture int)");
            assertThrows(FlywayException.class,flyway::migrate);
            assertEquals("61",flyway.info().current().getVersion().getVersion());
            assertNull(jdbc.queryForObject("select to_regclass('kite_contract_vintage')::text",String.class));
            assertEquals(1,pending(jdbc));
            jdbc.execute("alter table dhan_chart_approval rename to fixture_conflict");
            flyway.migrate();
            flyway.validate();
            assertEquals(0,jdbc.queryForObject("select count(*) from dhan_chart_approval",Integer.class));
            verifyCompression(jdbc);
            jdbc.execute("create table fixture_effects(delivery text primary key,evidence jsonb)");
            var docker=pg.getDockerClient();
            docker.restartContainerCmd(pg.getContainerId()).exec();
            await().atMost(Duration.ofSeconds(75)).ignoreExceptions().until(()->pending(jdbc)==1);
            System.out.println("F13 F14 F38 DB restarted V61 fixture preserved pending=1");
            redis.start();
            assertEquals("OK",redis.execInContainer("redis-cli","set","day10","floor-A").getStdout().trim());
            assertEquals("OK",redis.execInContainer("redis-cli","save").getStdout().trim());
            kafka.withStartupTimeout(Duration.ofSeconds(150));
            endpoint(kafka,9093);
            kafka.start();
            var address=kafka.getBootstrapServers();
            try(var admin=org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers",address))) {
                admin.createTopics(List.of(new org.apache.kafka.clients.admin.NewTopic(TOPIC,1,(short)1)))
                        .all().get(30,TimeUnit.SECONDS);
            }
            docker.stopContainerCmd(redis.getContainerId()).exec();
            docker.stopContainerCmd(kafka.getContainerId()).exec();
            assertThrows(IllegalStateException.class,()->publish(jdbc,address,false));
            assertEquals(1,pending(jdbc));
            docker.startContainerCmd(redis.getContainerId()).exec();
            docker.startContainerCmd(kafka.getContainerId()).exec();
            await().atMost(Duration.ofSeconds(50)).ignoreExceptions().until(()->
                    "floor-A".equals(redis.execInContainer("redis-cli","get","day10").getStdout().trim()));
            await().atMost(Duration.ofSeconds(90)).ignoreExceptions().until(()->{
                try(var admin=org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers",address,
                        "default.api.timeout.ms","3000","request.timeout.ms","2000"))) {
                    return admin.listTopics().names().get(4,TimeUnit.SECONDS).contains(TOPIC);
                }
            });
            crash(87,pg.getJdbcUrl(),address);
            assertEquals(1,pending(jdbc));
            var dead=jdbc.queryForMap("select owner_id,generation from live_gateway_ownership");
            assertEquals(1,GatewayGenerationTest.fence(jdbc,(UUID)dead.get("owner_id"),((Number)dead.get("generation")).longValue()));
            publish(jdbc,address,false);
            assertEquals(0,pending(jdbc));
            crash(88,pg.getJdbcUrl(),address);
            assertEquals(2,read(jdbc,address,false));
            assertEquals(0,read(jdbc,address,false));
            assertEquals(1,jdbc.queryForObject("select count(*) from fixture_effects where evidence=?::jsonb",Integer.class,BODY));
            System.out.println("F07 F08 F09 F10 F11 F17 F36 F39 F40 physical=2 business=1 pending=0");
        }
    }
}
