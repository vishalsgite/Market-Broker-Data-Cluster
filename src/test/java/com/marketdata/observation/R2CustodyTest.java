package com.marketdata.observation;

import com.marketdata.config.application.JacksonConfig;
import com.marketdata.persistence.repository.TimescaleTickRepository;
import com.marketdata.publishing.circuitbreaker.*;
import com.marketdata.publishing.dlq.FallbackDiskSpooler;
import com.marketdata.publishing.service.TickCustody.Outcome;
import com.marketdata.recovery.replay.SpoolReplayEngine;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

import static com.marketdata.observation.R2ReviewTest.*;
import static com.marketdata.observation.ReviewDeliveryTest.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@SuppressWarnings({"unchecked","rawtypes"})
class R2CustodyTest {
    @TempDir Path dir;
    private final com.fasterxml.jackson.databind.ObjectMapper json = new JacksonConfig().objectMapper();

    private Route route() throws Exception {
        return new Route(new FallbackDiskSpooler(dir.toString(), json));
    }

    @Test
    void probeHalfOpenAndShutdownWithInFlightAck() throws Exception {
        Route route = route();
        var packets = pair();
        route.fail("open");
        var first = route.normalizer.normalizeAndRoute(packets.getFirst());
        assertEquals(Outcome.SPOOLED_UNSENT, first.custody().toCompletableFuture().join());
        assertEquals(CircuitBreakerState.OPEN, route.breaker.getState());
        when(route.clock.instant()).thenReturn(BASE.plusSeconds(2));
        var future = new CompletableFuture<SendResult<String,Object>>();
        doReturn(future).when(route.kafka).send(any(ProducerRecord.class));
        var second = route.normalizer.normalizeAndRoute(packets.getLast());
        assertEquals(CircuitBreakerState.HALF_OPEN, route.breaker.getState());
        assertFalse(second.custody().toCompletableFuture().isDone());
        ReflectionTestUtils.setField(route.publishing,"shutdownWaitMillis",1L);
        route.publishing.shutdown();
        assertEquals(1, route.publishing.pendingTicks());
        future.complete(Route.receipt());
        assertEquals(Outcome.ACKNOWLEDGED, second.custody().toCompletableFuture().join());
        assertEquals(CircuitBreakerState.CLOSED, route.breaker.getState());
        assertEquals(0, route.publishing.pendingTicks());
        assertFalse(route.normalizer.normalizeAndRoute(pair().getFirst()).isSuccess());
        System.out.println("PROBE shutdown pending=1 afterAck=0 states=OPEN,HALF_OPEN,CLOSED");
    }

    @Test
    void retryAfterDiskFailureAndQualityEvictionUsesOriginalEnvelope() throws Exception {
        Path path = dir.resolve("unavailable");
        var disk = new FallbackDiskSpooler(path.toString(), json);
        Files.delete(path);
        Files.createFile(path);
        Route route = new Route(disk);
        ReflectionTestUtils.setField(route.quality,"deliveryWindow",1);
        var packets = pair();
        route.fail("sync");
        var first = route.normalizer.normalizeAndRoute(packets.getFirst());
        assertFalse(first.isSuccess());
        assertEquals(Outcome.UNRESOLVED, first.custody().toCompletableFuture().join());
        assertEquals(1,disk.totalFailures());
        assertEquals(1,route.publishing.pendingTicks());
        var tick = first.event().tick();
        var other = tick.wireObservation().delivery();
        var tree = (com.fasterxml.jackson.databind.node.ObjectNode) json.valueToTree(tick);
        tree.put("lastPrice",120.09);
        var conflict = json.treeToValue(tree,com.marketdata.common.models.NormalizedTick.class);
        assertEquals(other,conflict.wireObservation().delivery());
        assertThrows(IllegalStateException.class,()->route.publishing.reserveIdentified(conflict,"conflict"));
        route.ack();
        assertTrue(route.normalizer.normalizeAndRoute(packets.getLast()).isSuccess());
        var retry = route.normalizer.normalizeAndRoute(packets.getFirst());
        assertEquals(Outcome.ACKNOWLEDGED, retry.custody().toCompletableFuture().join());
        assertFalse(route.normalizer.normalizeAndRoute(packets.getFirst()).isSuccess());
        var calls = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(route.kafka,times(3)).send(calls.capture());
        assertSame(calls.getAllValues().getFirst().value(),calls.getValue().value());
        assertEquals(0,route.publishing.pendingTicks());
        assertEquals(2,route.events.get());
        verify(route.candles,times(2)).processTick(any());
        System.out.println("PROBE diskFailure attempts=3 ack=2 pending=0 conflict=1 local=2");
    }

    @Test
    void concurrentAttemptsAndDelayedTimeout() throws Exception {
        var route = route();
        var raw = pair().getFirst();
        var future = new CompletableFuture<SendResult<String,Object>>();
        doReturn(future).when(route.kafka).send(any(ProducerRecord.class));
        var barrier = new CyclicBarrier(8);
        ReflectionTestUtils.setField(route.publishing,"capacity",1);
        try (var pool = Executors.newFixedThreadPool(8)) {
            var jobs = new ArrayList<Future<com.marketdata.normalization.model.NormalizationResult>>();
            for (int i=0;i<8;i++) jobs.add(pool.submit(()->{
                barrier.await(10,TimeUnit.SECONDS);
                return route.normalizer.normalizeAndRoute(raw);
            }));
            assertFalse(jobs.stream().anyMatch(Future::isCancelled));
            int admitted = 0;
            for (var j:jobs) if(j.get(15,TimeUnit.SECONDS).isSuccess()) admitted++;
            assertEquals(1,admitted);
            assertEquals(1,route.publishing.pendingTicks());
            assertFalse(route.normalizer.normalizeAndRoute(pair().getLast()).isSuccess());
            assertEquals(1,route.sends());
            future.completeExceptionally(new TimeoutException());
            for(var j:jobs) if(j.get().isSuccess())
                assertEquals(Outcome.SPOOLED_ACK_UNKNOWN,j.get().custody().toCompletableFuture().join());
            assertEquals(0,route.publishing.pendingTicks());
            assertEquals(1,route.events.get());
        }
    }

    private SpoolReplayEngine reader(KafkaTemplate<String,Object> kafka) {
        return new SpoolReplayEngine(dir.toString(),dir.resolve("db").toString(),dir.resolve("emergency").toString(),
                json,kafka,new PublisherCircuitBreaker(2,1000,Clock.systemUTC()),TOPICS,mock(TimescaleTickRepository.class));
    }

    @Test
    void restartAfterAmbiguousAppendReplaysSameIdentityAndPayload() throws Exception {
        var route = route();
        route.fail("async");
        var first = route.normalizer.normalizeAndRoute(pair().getFirst());
        assertEquals(Outcome.SPOOLED_ACK_UNKNOWN,first.custody().toCompletableFuture().join());
        Path file;
        try(var paths=Files.list(dir)){file=paths.findFirst().orElseThrow();}
        assertTrue(file.toString().endsWith(".pending.spool"));
        String original = Files.readString(file);
        var originalSend = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(route.kafka).send(originalSend.capture());
        var exact = json.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .without(com.fasterxml.jackson.databind.cfg.JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES);
        com.fasterxml.jackson.databind.JsonNode envelope = exact.readTree(original);
        assertEquals(1,reader(route.kafka).replayAllSpooledFiles(true).failedEvents());
        assertEquals(original,Files.readString(file));
        var broker = new EmbeddedKafkaKraftBroker(1,1,"ticks");
        broker.afterPropertiesSet();
        var factory = new DefaultKafkaProducerFactory<String,Object>(
                Map.of("bootstrap.servers",broker.getBrokersAsString(),"acks","all"),
                new StringSerializer(),new org.springframework.kafka.support.serializer.JsonSerializer<>(json));
        try(var consumer=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                "auto.offset.reset","earliest","isolation.level","read_committed"),
                new StringDeserializer(),new StringDeserializer())) {
            var partition = new TopicPartition("ticks",0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            var template=new KafkaTemplate<>(factory);
            // Model a successful append whose response was lost before restart.
            assertEquals(0,template.send((ProducerRecord<String,Object>)originalSend.getValue()).get(20,TimeUnit.SECONDS).getRecordMetadata().offset());
            assertEquals(1,reader(template).replayAllSpooledFiles(true).eventsReplayed());
            assertFalse(Files.exists(file));
            assertEquals(0,reader(template).replayAllSpooledFiles(true).eventsReplayed());
            int count=0;
            for(int poll=0;poll<15 && count<2;poll++){
                for(var record:consumer.poll(Duration.ofSeconds(1))){
                    assertEquals(count++,record.offset());
                    assertEquals("kite:257",record.key());
                    assertEquals(envelope,exact.readTree(record.value()));
                    assertEquals(envelope.at("/metadata/eventId").asText(),json.readTree(record.value()).at("/metadata/eventId").asText());
                }
            }
            assertEquals(2,count);
            System.out.println("PROBE kafka offsets=0,1 envelopes=2 unique=1 failedReplay=1 successfulReplay=1 pending=0 bytes="+original.length());
        } finally {
            factory.destroy();
            broker.destroy();
        }
    }
}
