package com.marketdata.historical.archive;

import com.marketdata.calendar.repository.TradingCalendarRepository;
import com.marketdata.calendar.resolver.*;
import com.marketdata.calendar.service.*;
import com.marketdata.candle.reconstruction.*;
import com.marketdata.common.models.*;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.config.kafka.KafkaProducerConfig;
import com.marketdata.connectivity.ownership.*;
import com.marketdata.historical.model.*;
import com.marketdata.instrument.canonical.HistoricalContracts;
import com.marketdata.instrument.service.MasterOverlapTest;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.observation.Delivery;
import com.marketdata.quality.model.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.core.*;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.nio.file.*;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;

import static com.marketdata.historical.archive.ArchiveVintageTest.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.springframework.test.util.ReflectionTestUtils.invokeMethod;

class MarketReviewTest {
    static final UUID ID=MasterOverlapTest.expected(1);
    static final String TOPIC="test.revision.v1";
    static final com.fasterxml.jackson.databind.ObjectMapper JSON=new JacksonConfig().objectMapper();

    static class Rig extends Lab {
        final TransactionTemplate tx=new TransactionTemplate(new DataSourceTransactionManager(db.getDataSource()));
        final LiveGatewayOwnership owner=GatewayGenerationTest.gateway(db);
        final ContractSessions sessions;
        Rig() throws Exception {
            invokeMethod(ArchiveVintageTest.class,"upgrade",this);
            for (String file:List.of("V60__candle_coverage_evidence","V67__market_evidence"))
                db.execute(Files.readString(Path.of("src/main/resources/db/migration/"+file+".sql")));
            db.execute("CREATE ROLE witness LOGIN");
            db.execute("INSERT INTO market_reviewer VALUES ('witness','KITE','HISTORY'), ('witness','KITE','QUARANTINE')");
            db.execute("GRANT SELECT ON market_reviewer,market_proposal TO witness");
            db.execute("GRANT INSERT ON market_verdict TO witness");
            owner.initialize();
            var repo=mock(TradingCalendarRepository.class);
            org.mockito.Mockito.when(repo.attestedVersion(org.mockito.Mockito.anyInt(),org.mockito.Mockito.any(),
                    org.mockito.Mockito.any())).thenReturn(Optional.of("fixture-version"));
            var days=new TradingDayCalculator(repo);
            var calendar=new TradingCalendarServiceImpl(repo,null,days,null,new MarketSessionResolver(days,repo),
                    null,Clock.systemUTC());
            sessions=new ContractSessions(calendar,repo,db,Set.of("NIFTY"));
        }
        ReviewStore store() {
            return new ReviewStore(db,JSON,new HistoricalContracts(db),sessions,owner,"KITE-FIRST/fixture-1");
        }
        void approve(ReviewStore.Proposal p,String action) {
            new JdbcTemplate(pg.getDatabase("witness","postgres")).update("""
                    INSERT INTO market_verdict(id,action,original_hash,replacement_hash,evidence,reason)
                    SELECT id,?,original_hash,replacement_hash,'isolated approval','fixture' FROM market_proposal WHERE id=?
                    """,action,p.id());
        }
        ReviewStore.Proposal proposal(UUID root,UUID predecessor,Long conflict) {
            var id=UUID.randomUUID();
            return new ReviewStore.Proposal(id, conflict==null ? ReviewStore.Purpose.QUARANTINE : ReviewStore.Purpose.HISTORY,
                    root,predecessor,id.toString(),"KITE",START.plusSeconds(86400),Instant.now(),ID,TOKEN,START,
                    conflict,conflict==null ? new BigDecimal("105.05"):null,conflict==null?145L:null,conflict==null?0L:null);
        }
    }

    @Test void fixedNextDayCandidateRequiresScopedIndependentApprovalAndKeepsOriginal() throws Exception {
        try (var f=new Rig()) {
            var db=f.db;
            var original=new HistoricalCandleRecord(TOKEN,START,START.plusSeconds(60),HistoricalInterval.MINUTE,
                    BigDecimal.valueOf(100),BigDecimal.valueOf(110),BigDecimal.valueOf(90),BigDecimal.valueOf(102),5000,0L,"KITE");
            f.publisher.publishCandleOrThrow(original,JOB,CHUNK);
            var root=db.queryForObject("SELECT logical_event_id FROM historical_archive_outbox",UUID.class);
            var before=Instant.now();
            var candidate=new HistoricalCandleRecord(TOKEN,START,START.plusSeconds(60),HistoricalInterval.MINUTE,
                    BigDecimal.valueOf(99),BigDecimal.valueOf(112),BigDecimal.valueOf(88),BigDecimal.valueOf(105),5015,7L,"KITE");
            assertThrows(IllegalStateException.class,()->f.publisher.publishCandleOrThrow(candidate,JOB,CHUNK));
            var conflict=db.queryForObject("SELECT conflict_id FROM historical_archive_conflict",Long.class);
            var p=f.proposal(root,root,conflict);
            var rival=f.proposal(root,root,conflict);
            var store=f.store();
            var hashes=store.propose(p);
            assertEquals(hashes,store.propose(p));
            store.propose(rival);
            assertThrows(org.springframework.dao.DataAccessException.class,()->f.tx.execute(s->store.apply(p.id())));
            assertThrows(org.springframework.dao.DataAccessException.class,()->db.update("""
                    INSERT INTO market_verdict(id,action,original_hash,replacement_hash,evidence,reason)
                    VALUES (?,'APPROVE',?,?,'self','self')
                    """,p.id(),hashes.original(),hashes.replacement()));
            assertEquals(102,store.asOf(root,Instant.now()).at("/bar/close").intValue());
            f.approve(p,"APPROVE");
            f.approve(rival,"APPROVE");
            f.tx.executeWithoutResult(s->{store.apply(p.id());s.setRollbackOnly();});
            assertEquals(0,db.queryForObject("SELECT count(*) FROM market_notice",Integer.class));
            var approved=f.tx.execute(s->f.store().apply(p.id()));
            var known=Instant.parse(approved.path("availableAt").textValue());
            assertEquals(102,store.asOf(root,before).at("/bar/close").intValue());
            assertEquals(102,store.asOf(root,known.minusNanos(1)).at("/bar/close").intValue());
            var replay=f.store().asOf(root,known);
            for(var e:Map.of("close",105,"open",99,"high",112,"low",88,"volume",5015,"openInterest",7).entrySet())
                assertEquals(e.getValue(),replay.at("/bar/"+e.getKey()).intValue());
            assertEquals(replay,f.tx.execute(s->store.apply(p.id())));
            assertThrows(IllegalStateException.class,()->f.tx.execute(s->store.apply(rival.id())));
            var withdraw=f.proposal(root,p.id(),conflict);
            store.propose(withdraw);
            f.approve(withdraw,"WITHDRAW");
            f.tx.execute(s->store.apply(withdraw.id()));
            assertEquals("WITHDRAW",f.store().asOf(root,Instant.now()).path("action").textValue());
            assertEquals(replay,f.store().asOf(root,known));
            assertEquals(2,db.queryForObject("SELECT count(*) FROM market_notice",Integer.class));
            assertEquals(1,db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
            var wrong=new ReviewStore.Proposal(UUID.randomUUID(),p.purpose(),root,withdraw.id(),"wrong","KITE",
                    p.published(),p.received(),MasterOverlapTest.expected(2),TOKEN,START,conflict,null,null,null);
            store.propose(wrong);
            f.approve(wrong,"APPROVE");
            assertThrows(IllegalStateException.class,()->f.tx.execute(s->store.apply(wrong.id())));
            assertEquals(2,db.queryForObject("SELECT count(*) FROM market_revision",Integer.class));
        }
    }

    private static UUID stageQuarantine(Rig f, ReviewStore store, Instant lastTrade, Delivery delivery) throws Exception {
        var db=f.db;
        db.execute("""
                CREATE TABLE market_tick_observations(tick_id uuid,time timestamptz,system_ingress_time timestamptz,
                 delivery_id text, canonical_instrument_id uuid,instrument_token bigint,candle_provider text,
                 last_price numeric, volume_traded bigint,open_interest bigint, observation_provenance jsonb,
                 last_traded_timestamp timestamptz, last_traded_quantity integer)
                """);
        var wire=new WireObservation("KITE",MasterOverlapTest.roster(1).versionId(),2,null,delivery);
        for (int i=0;i<2;i++) db.update("""
                INSERT INTO market_tick_observations VALUES (?,?,?,?,?,?,'KITE',?,?,11,?::jsonb,?,1)
                """,UUID.randomUUID(),Timestamp.from(START.plusSeconds(i==0?-1:3)),Timestamp.from(Instant.now()),
                "prior"+i,ID,TOKEN,100+i,100+i*15,JSON.writeValueAsString(Map.of("wire",wire)),
                Timestamp.from(START.plusSeconds(i==0?-1:3)));
        var tick=new NormalizedTick(TOKEN,Instant.now(),BigDecimal.ZERO,2,145L,null,0L,null,null,START.plusSeconds(20),
                TimestampSource.EXCHANGE_WIRE,null,null,null,lastTrade,wire);
        var root=UUID.randomUUID();
        var original=QuarantineEnvelope.create(root,TOKEN,Instant.now(),tick,List.of(new QualityViolationRecord(
                QualityViolationType.ZERO_OR_NEGATIVE_PRICE,ValidationSeverity.CRITICAL,"price","invalid","0",">0")),
                "fixture","KITE",ID.toString());
        f.tx.executeWithoutResult(s->store.retain(original));
        return root;
    }

    @Test void reviewedCounterAndPriceSuccessorsKeepTheirOriginalKnowledgeCut() throws Exception {
        try (var f=new Rig()) {
            var store=f.store();
            var delivery=new Delivery("KITE",UUID.randomUUID(),3,2,0);
            var root=stageQuarantine(f,store,START.plusSeconds(20),delivery);
            var predecessor=root;
            var versions=new ArrayList<com.fasterxml.jackson.databind.JsonNode>();
            for (int revision=1;revision<=3;revision++) {
                var candidate=f.proposal(root,predecessor,null);
                var p=new ReviewStore.Proposal(candidate.id(),candidate.purpose(),root,predecessor,
                        candidate.amendment(),candidate.source(),candidate.published(),candidate.received(),
                        ID,TOKEN,START,null,BigDecimal.valueOf(revision==1?102:103),revision==1?145L:149L,0L);
                store.propose(p);
                f.approve(p,revision==3?"WITHDRAW":"APPROVE");
                var changed=f.tx.execute(s->store.apply(p.id()));
                var known=Instant.parse(changed.path("availableAt").asText());
                assertEquals(predecessor.toString(),changed.path("predecessor").textValue());
                assertEquals(revision,changed.path("revision").intValue());
                assertFalse(changed.path("analyticsEligible").asBoolean(true));
                assertFalse(changed.path("currentQuoteEligible").asBoolean(true));
                if (revision==3) {
                    assertEquals("WITHDRAW",changed.path("action").textValue());
                    assertFalse(changed.has("bar"));
                } else {
                    assertEquals(revision==1?102:103,changed.at("/bar/close").intValue());
                    assertEquals(revision==1?45:49,changed.at("/bar/volume").intValue());
                    assertEquals(2,changed.at("/bar/tickCount").intValue());
                }
                var before=store.asOf(root,known.minusNanos(1));
                if (versions.isEmpty()) assertTrue(before.isNull());
                else assertEquals(versions.getLast(),before);
                var visible=store.asOf(root,known);
                assertEquals(changed.path("id"),visible.path("id"));
                assertEquals(visible,store.asOf(root,known.plusNanos(1)));
                versions.add(visible);
                predecessor=p.id();
            }
            for (var version:versions)
                assertEquals(version,f.store().asOf(root,Instant.parse(version.path("availableAt").asText())));
            assertEquals(3,f.db.queryForObject("SELECT count(*) FROM market_notice",Integer.class));
            assertEquals(1,f.db.queryForObject("SELECT count(*) FROM reviewed_delivery",Integer.class));
            assertEquals(2,f.db.queryForObject("SELECT count(*) FROM market_tick_observations",Integer.class));
        }
    }

    @Test void approvalCannotManufactureATradeClock() throws Exception {
        try (var f=new Rig()) {
            var store=f.store();
            var root=stageQuarantine(f,store,START.minusSeconds(1),new Delivery("KITE",UUID.randomUUID(),3,2,0));
            var proposal=f.proposal(root,root,null);
            store.propose(proposal);
            f.approve(proposal,"APPROVE");
            assertThrows(IllegalStateException.class,()->f.tx.execute(s->store.apply(proposal.id())));
            assertTrue(store.asOf(root,Instant.now()).isNull());
            assertEquals(0,f.db.queryForObject("SELECT count(*) FROM reviewed_delivery",Integer.class));
        }
    }

    @Test void authorizedReplacementSurvivesRollbackAndRepeatedAcknowledgement() throws Exception {
        try (var f=new Rig()) {
            var db=f.db;
            var store=f.store();
            var delivery=new Delivery("KITE",UUID.randomUUID(),3,2,0);
            var root=stageQuarantine(f,store,START.plusSeconds(20),delivery);
            var p=f.proposal(root,root,null);
            assertThrows(org.springframework.dao.EmptyResultDataAccessException.class,
                    ()->store.propose(f.proposal(UUID.randomUUID(),root,null)));
            store.propose(p);
            assertThrows(org.springframework.dao.EmptyResultDataAccessException.class,
                    ()->f.tx.execute(s->store.apply(p.id())));
            var otherSource=new ReviewStore.Proposal(UUID.randomUUID(),p.purpose(),root,root,"source","DHAN",
                    p.published(),p.received(),ID,TOKEN,START,null,p.price(),145L,0L);
            store.propose(otherSource);
            assertThrows(org.springframework.dao.DataAccessException.class,()->f.approve(otherSource,"APPROVE"));
            for (String why:List.of("session","instrument","tick","predecessor","counter")) {
                var invalid=new ReviewStore.Proposal(UUID.randomUUID(),p.purpose(),root,
                        why.equals("predecessor") ? UUID.randomUUID() : root,why,"KITE",p.published(),p.received(),
                        why.equals("instrument") ? UUID.randomUUID() : ID,TOKEN,
                        why.equals("session") ? START.minusSeconds(86400) : START,null,
                        why.equals("tick") ? new BigDecimal("105.011") : p.price(),
                        why.equals("counter") ? 109L : 145L,0L);
                store.propose(invalid);
                f.approve(invalid,"APPROVE");
                if (why.equals("counter")) assertThrows(IllegalArgumentException.class,
                        ()->f.tx.execute(s->store.apply(invalid.id())));
                else assertThrows(IllegalStateException.class,()->f.tx.execute(s->store.apply(invalid.id())));
                assertEquals(0,db.queryForObject("SELECT count(*) FROM reviewed_delivery",Integer.class));
            }
            var changed=new ReviewStore.Proposal(p.id(),p.purpose(),root,root,p.amendment(),"KITE",p.published(),
                    p.received(),ID,TOKEN,START,null,BigDecimal.TEN,111L,0L);
            assertThrows(IllegalStateException.class,()->store.propose(changed));
            f.approve(p,"APPROVE");
            f.tx.executeWithoutResult(s->{store.apply(p.id());s.setRollbackOnly();});
            assertTrue(store.asOf(root,Instant.now()).isNull());
            var synchronizedStart=new java.util.concurrent.CyclicBarrier(2);
            try (var pool=java.util.concurrent.Executors.newFixedThreadPool(2)) {
                java.util.concurrent.Callable<UUID> apply=()->{
                    synchronizedStart.await(20,java.util.concurrent.TimeUnit.SECONDS);
                    return UUID.fromString(f.tx.execute(s->f.store().apply(p.id())).path("id").textValue());
                };
                var first=pool.submit(apply);
                var second=pool.submit(apply);
                assertEquals(p.id(),first.get(30,java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(p.id(),second.get(30,java.util.concurrent.TimeUnit.SECONDS));
            }
            var result=f.tx.execute(s->f.store().apply(p.id()));
            assertEquals(delivery.key(),result.path("delivery").textValue());
            assertFalse(result.path("currentQuoteEligible").asBoolean(true));
            assertEquals("105.05",result.at("/bar/close").asText());
            assertEquals(101,result.at("/bar/open").intValue());
            assertEquals(2,result.at("/bar/tickCount").intValue());
            assertEquals(45,result.at("/bar/volume").intValue());
            assertTrue(result.at("/bar/openInterest").isNumber());
            assertEquals(0,result.at("/bar/openInterest").intValue());
            assertEquals(1,f.tx.execute(s->store.apply(p.id())).path("revision").asInt());
            assertEquals(1,db.queryForObject("SELECT count(*) FROM market_notice",Integer.class));
            assertEquals(2,db.queryForObject("SELECT count(*) FROM market_tick_observations",Integer.class));
            committedTwice(f,p.id());
            assertEquals(1,GatewayGenerationTest.fence(db,f.owner.executionId(),f.owner.generation()));
            var successor=f.proposal(root,p.id(),null);
            store.propose(successor);
            f.approve(successor,"APPROVE");
            assertThrows(IllegalStateException.class,()->f.tx.execute(s->store.apply(successor.id())));
            assertEquals(1,db.queryForObject("SELECT count(*) FROM market_revision",Integer.class));
            assertEquals(1,db.queryForObject("SELECT count(*) FROM market_notice WHERE payload->>'kind'='COVERAGE_UNCONFIRMED'",Integer.class));
        }
    }

    static void committedTwice(Rig f,UUID expected) throws Exception {
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
        broker.afterPropertiesSet();
        var props=new KafkaProperties();
        props.setBootstrapServers(List.of(broker.getBrokersAsString()));
        var factory=new KafkaProducerConfig(JSON,props).durableProducerFactory();
        try (var consumer=new KafkaConsumer<>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                "enable.auto.commit",false,"isolation.level","read_committed"),new StringDeserializer(),new StringDeserializer())) {
            var partition=new TopicPartition(TOPIC,0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            for(boolean interrupt:List.of(true,false)) {
                var sender=new MarketNoticePublisher(f.db,JSON,new KafkaTemplate<>(factory),TOPIC,30000);
                f.tx.executeWithoutResult(status->{
                    try { sender.dispatch(); } catch(Exception e) { throw new AssertionError(e); }
                    if (interrupt) status.setRollbackOnly();
                });
            }
            var end=consumer.endOffsets(List.of(partition)).get(partition);
            var deadline=System.nanoTime()+Duration.ofSeconds(30).toNanos();
            var offsets=new HashSet<Long>();
            var effects=new HashSet<UUID>();
            while(consumer.position(partition)<end && System.nanoTime()<deadline)
                for(var row:consumer.poll(Duration.ofMillis(300))) {
                    var event=JSON.readTree(row.value());
                    offsets.add(row.offset());
                    effects.add(UUID.fromString(event.path("id").textValue()));
                    assertEquals("105.05",event.at("/bar/close").asText());
                    assertEquals(45,event.at("/bar/volume").intValue());
                }
            assertEquals(2,offsets.size());
            assertEquals(Set.of(expected),effects);
        } finally {
            ((DefaultKafkaProducerFactory<?,?>)factory).destroy();
            broker.destroy();
        }
    }
}
