package com.marketdata.historical.archive;

import com.marketdata.calendar.repository.TradingCalendarRepository;
import com.marketdata.calendar.resolver.*;
import com.marketdata.calendar.service.*;
import com.marketdata.candle.reconstruction.*;
import com.marketdata.config.kafka.KafkaProducerConfig;
import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import com.marketdata.fixture.LoopbackWs;
import com.marketdata.historical.model.*;
import com.marketdata.instrument.canonical.HistoricalContracts;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.core.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.transaction.support.TransactionTemplate;

import static com.marketdata.historical.archive.ArchiveVintageTest.*;
import static com.marketdata.historical.archive.MarketReviewTest.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static java.math.BigDecimal.valueOf;

/** External controller keeps the oracle outside every intentionally terminated process. */
public final class DeathProbe {
    public static void main(String[] args) throws Exception {
        if (args.length!=0) { child(args); return; }
        try(var rig=new Rig()) {
            var db=rig.db;
            var port=String.valueOf(rig.pg.getPort());
            var original=bar(102,1000,0);
            rig.publisher.publishCandleOrThrow(original,JOB,CHUNK);
            var root=db.queryForObject("SELECT logical_event_id FROM historical_archive_outbox",UUID.class);
            assertThrows(IllegalStateException.class,()->rig.publisher.publishCandleOrThrow(bar(105,1045,77),JOB,CHUNK));
            var expected=rig.proposal(root,root,db.queryForObject("SELECT conflict_id FROM historical_archive_conflict",Long.class));
            rig.store().propose(expected);
            rig.approve(expected,"APPROVE");
            var id=expected.id().toString();
            int before=count(db,"market_revision");
            join(start("before",port,id),91);
            assertEquals(before,count(db,"market_revision"));
            assertEquals(0,count(db,"market_notice"));
            join(start("after",port,id),92);
            join(start("after",port,id),92);
            assertEquals(1,count(db,"market_revision"));
            assertEquals(1,count(db,"market_notice"));
            System.out.println("HIS-30 precommit 91 rollback=1 postcommit 92x2 archive=1 pending=1");
            var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
            broker.afterPropertiesSet();
            try {
                var address=broker.getBrokersAsString();
                join(start("ack",port,address),93);
                assertEquals(1,count(db,"market_notice where sent_at is null"));
                join(start("publish",port,address),0);
                assertEquals(0,count(db,"market_notice where sent_at is null"));
                join(start("consume",port,address,id),94);
                join(start("consume",port,address,id),94);
                var independent=new JdbcTemplate(rig.pg.getPostgresDatabase());
                assertEquals(105,independent.queryForObject("SELECT (payload#>>'{bar,close}')::int FROM market_revision",Integer.class));
                System.out.println("HIS-30 ack 93 consumer 94x2 physical=2 SQL effects=1 pending=0 close=105 volume=1045 oi=77");
            } finally { broker.destroy(); }

            assertEquals(1,GatewayGenerationTest.fence(db,rig.owner.executionId(),1));
            boolean witnessed=false;
            try(var ws=new LoopbackWs()) {
                var child=start("receive",port,ws.uri().toString());
                try {
                    ws.awaitUpgrade();
                    ws.binary(new byte[]{2,16,0,1,0x35,5,0,0,0x66,(byte)0xe6,(byte)0xf6,0x42,0,0,0,0x66});
                    join(child,85);
                    witnessed=true;
                } finally { if(child.isAlive()) child.destroyForcibly(); }
            } catch (java.util.concurrent.ExecutionException reset) {
                assertTrue(witnessed && reset.getCause() instanceof java.net.SocketException);
            }
            var retired=db.queryForObject("SELECT owner_id FROM gateway_execution WHERE generation=2",UUID.class);
            assertThrows(IllegalStateException.class,()->GatewayGenerationTest.gateway(db).initialize());
            assertEquals(1,GatewayGenerationTest.fence(db,retired,2));
            var successor=GatewayGenerationTest.gateway(db);
            successor.initialize();
            assertEquals("UNRESOLVED",successor.health().getDetails().get("marketCoverage"));
            assertEquals(1,count(db,"market_notice where stream='gateway/2' and payload->>'continuity'='UNPROVEN' AND payload->'missingCount'='null'::jsonb"));
            System.out.println("REC-15 real peer NSE_EQ/1333 observed=1 exit=85 financial durable=0 unknown=1 coverage=UNRESOLVED owner=3");
        }
    }

    private static int count(JdbcTemplate db,String from) {
        return db.queryForObject("SELECT count(*) FROM "+from,Integer.class);
    }

    private static Process start(String... args) throws Exception {
        var commands=new ArrayList<>(List.of(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx192m","-Duser.timezone=UTC","-Djava.net.preferIPv4Stack=true","-cp",System.getProperty("java.class.path"),
                DeathProbe.class.getName()));
        commands.addAll(List.of(args));
        return new ProcessBuilder(commands).inheritIO().start();
    }
    private static void join(Process p,int exit) throws Exception {
        try {
            assertTrue(p.waitFor(90,TimeUnit.SECONDS));
            assertEquals(exit,p.exitValue());
        } finally { if (p.isAlive()) p.destroyForcibly(); }
    }
    private static HistoricalCandleRecord bar(int close,int volume,long oi) {
        return new HistoricalCandleRecord(TOKEN,START,START.plusSeconds(60),HistoricalInterval.MINUTE,
                valueOf(100),valueOf(110),valueOf(90),valueOf(close),volume,oi,"KITE");
    }
    private static void child(String[] args) throws Exception {
        var ds=new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:"+Integer.parseInt(args[1])+"/postgres","postgres","");
        var db=new JdbcTemplate(ds);
        var tx=new TransactionTemplate(new DataSourceTransactionManager(ds));
        var op=args[0];
        if ("receive".equals(op)) {
            var owner=GatewayGenerationTest.gateway(db);
            owner.initialize();
            Class.forName("com.marketdata.connectivity.websocket.DhanWebSocketFrameListenerTest$BeforeCustody")
                    .getMethod("main",String[].class).invoke(null,(Object)new String[]{args[2]});
            fail();
        }
        if (Set.of("before","after").contains(op)) {
            var repo=mock(TradingCalendarRepository.class);
            var days=new TradingDayCalculator(repo);
            var calendar=new TradingCalendarServiceImpl(repo,null,days,null,new MarketSessionResolver(days,repo),null,Clock.systemUTC());
            var store=new ReviewStore(db,JSON,new HistoricalContracts(db),new ContractSessions(calendar,repo,db,
                    Set.of("NIFTY")),null,"KITE-FIRST/fixture-1");
            tx.executeWithoutResult(s->{
                store.apply(UUID.fromString(args[2]));
                if ("before".equals(op)) Runtime.getRuntime().halt(91);
            });
            Runtime.getRuntime().halt(92);
        }
        if ("consume".equals(op)) {
            try(var consumer=new KafkaConsumer<>(Map.of("bootstrap.servers",args[2],"enable.auto.commit",false,
                    "isolation.level","read_committed"),new StringDeserializer(),new StringDeserializer())) {
                var tp=new TopicPartition(TOPIC,0);
                consumer.assign(List.of(tp));
                consumer.seekToBeginning(List.of(tp));
                var offsets=new HashSet<Long>();
                var deadline=System.nanoTime()+Duration.ofSeconds(20).toNanos();
                while(offsets.size()<2 && System.nanoTime()<deadline)
                    for(var r:consumer.poll(Duration.ofMillis(200))) {
                        var event=JSON.readTree(r.value());
                        assertEquals(args[3],event.path("id").textValue());
                        assertEquals(105,event.at("/bar/close").intValue());
                        assertEquals(1045,event.at("/bar/volume").intValue());
                        assertEquals(77,event.at("/bar/openInterest").intValue());
                        offsets.add(r.offset());
                    }
                assertEquals(Set.of(0L,1L),offsets);
                Runtime.getRuntime().halt(94);
            }
        }
        var properties=new KafkaProperties();
        properties.setBootstrapServers(List.of(args[2]));
        var factory=new KafkaProducerConfig(JSON,properties).durableProducerFactory();
        try {
            var sender=new MarketNoticePublisher(db,JSON,new KafkaTemplate<>(factory),TOPIC,30000);
            tx.executeWithoutResult(s->{
                try { sender.dispatch(); } catch(Exception e) {throw new AssertionError(e);}
                if ("ack".equals(op)) Runtime.getRuntime().halt(93);
            });
        } finally { ((DefaultKafkaProducerFactory<?,?>)factory).destroy(); }
    }
}
