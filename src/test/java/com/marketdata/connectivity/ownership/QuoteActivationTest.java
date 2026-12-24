package com.marketdata.connectivity.ownership;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.instrument.service.MasterOverlapTest;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.testcontainers.containers.GenericContainer;
import static org.junit.jupiter.api.Assertions.*;
import static com.marketdata.connectivity.ownership.QuoteAuthorityTest.*;

class QuoteActivationTest {
    private static QuoteSnapshot quoteAt(int master,int n,Instant time,long frame) {
        var q=QuoteOrderingTest.expected(50001,n,n==3?8:184);
        var e=q.evidence();
        return new QuoteSnapshot(50001,q.lastPrice(),null,q.volume(),q.openInterest(),q.highPrice(),q.lowPrice(),
                q.openPrice(),q.closePrice(),time,MasterOverlapTest.expected(master).toString(),
                new QuoteSnapshot.Evidence(MasterOverlapTest.roster(master).versionId(),e.exchangeTime(),
                        e.source(),new com.marketdata.observation.Delivery("KITE",e.delivery().generation(),frame,0,0),
                        null,null,false,"NFO","NFO-OPT"),null);
    }

    private static Instant now(JdbcTemplate jdbc) {
        return jdbc.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class).toInstant();
    }

    @Test void activationAndRedisPublicationAreOrdered() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start();
             var redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
             var workers=Executors.newVirtualThreadPerTaskExecutor()) {
            redis.start();
            MasterOverlapTest.migrate(new JdbcTemplate(pg.getPostgresDatabase()));
            var factory=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));
            factory.afterPropertiesSet();
            try (var m=new MasterOverlapTest.Run(pg.getPostgresDatabase())) {
                var sql=m.db;
                var owner=GatewayGenerationTest.gateway(sql);
                owner.initialize();
                var template=new Intercept(new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,new JacksonConfig().objectMapper()));
                var queue=new ArrayDeque<Runnable>();
                var writer=cache(template,queue::add,owner);
                ReflectionTestUtils.setField(writer,"mapping",m.authority);
                m.activate(1);
                assertTrue(m.authority.live(50001,false).isEmpty());
                m.run(1);
                for(int i=1;i<=3;i++) writer.updateQuoteCache(quoteAt(1,i,now(sql),i));
                assertEquals(1,queue.size());
                queue.remove().run();
                var winner=writer.getLatestQuote(50001).orElseThrow();
                assertEquals(QuoteOrderingTest.px(103),winner.lastPrice());
                assertEquals(1000L,winner.prior().oi());
                assertEquals(200L,winner.prior().volume());
                assertEquals(QuoteOrderingTest.px(101),winner.prior().open());
                assertEquals(QuoteOrderingTest.px(106),winner.prior().high());
                assertEquals(QuoteOrderingTest.px(92),winner.prior().low());
                assertEquals(QuoteOrderingTest.px(100),winner.prior().close());
                assertEquals(QuoteOrderingTest.BASE.plusSeconds(2),winner.evidence().exchangeFloor());
                var old=quoteAt(1,5,now(sql),5);
                writer.updateQuoteCache(old);
                m.activate(2);
                assertTrue(writer.getLatestQuote(50001).isEmpty());
                m.run(2);
                queue.remove().run();
                assertTrue(writer.getAllL1Quotes().isEmpty());
                writer.updateQuoteCache(old);
                queue.remove().run();
                assertTrue(writer.getLatestQuote(50001).isEmpty());
                var fresh=quoteAt(2,3,now(sql),6);
                writer.updateQuoteCache(fresh);
                queue.remove().run();
                var cold=cache(template,Runnable::run,owner);
                ReflectionTestUtils.setField(cold,"mapping",m.authority);
                assertEquals(fresh,cold.getLatestQuote(50001).orElseThrow());
                assertNull(fresh.prior());
                var markers=new org.springframework.data.redis.core.StringRedisTemplate(factory);
                String raw="mds:quote:token:50001";
                String newAlias="mds:quote:"+fresh.canonicalInstrumentId();
                String oldAlias="mds:quote:"+winner.canonicalInstrumentId();
                assertEquals(markers.opsForValue().get(raw+":authority"),markers.opsForValue().get(newAlias+":authority"));
                assertNotEquals(markers.opsForValue().get(raw+":authority"),markers.opsForValue().get(oldAlias+":authority"));
                var entered=new CountDownLatch(1);
                var leave=new CountDownLatch(1);
                template.barrier=()->{
                    entered.countDown();
                    try {assertTrue(leave.await(20,TimeUnit.SECONDS));}
                    catch(InterruptedException interrupted){throw new AssertionError(interrupted);}
                };
                writer.updateQuoteCache(quoteAt(2,5,now(sql),7));
                var write=workers.submit(queue.remove());
                assertTrue(entered.await(10,TimeUnit.SECONDS));
                var roll=workers.submit(()->m.activate(1));
                try {
                    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10)).until(()->
                        sql.queryForObject("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE wait_event_type='Lock' AND datname=current_database())",Boolean.class));
                    assertFalse(roll.isDone());
                } finally {leave.countDown();}
                write.get(10,TimeUnit.SECONDS);
                roll.get(10,TimeUnit.SECONDS);
                template.barrier=null;
                m.run(1);
                assertTrue(cold.getLatestQuote(50001).isEmpty());
                cold.updateQuoteCache(old);
                assertTrue(cold.getLatestQuote(50001).isEmpty());
                // A reused token's current head is B. A's economic floor must
                // survive rollback even if Redis has evicted A's old keys.
                markers.delete(List.of(oldAlias,oldAlias+":ts",oldAlias+":authority"));
                cold.updateQuoteCache(quoteAt(1,4,now(sql),8));
                var regressed=cold.getLatestQuote(50001);
                System.out.println("R22 REBIND "+regressed.map(q->q.lastPrice().toPlainString()).orElse("WITHHELD"));
                assertTrue(regressed.isEmpty(),"earlier exchange time crossed A to B to A");
                var back=quoteAt(1,6,now(sql),9);
                cold.updateQuoteCache(back);
                assertEquals(back,writer.getLatestQuote(50001).orElseThrow());
                writer.updateQuoteCache(quoteAt(1,7,now(sql),10));
                m.activate(2);
                revoke(sql,owner);
                queue.remove().run();
                assertTrue(writer.getLatestQuote(50001).isEmpty());
            } finally {factory.destroy();}
            try(var restart=new MasterOverlapTest.Run(pg.getPostgresDatabase())) {
                restart.restart();
                assertEquals(MasterOverlapTest.expected(2),restart.authority.live(50001,false).orElseThrow().canonical());
                var successor=GatewayGenerationTest.gateway(restart.db);
                successor.initialize();
                var again=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));
                again.afterPropertiesSet();
                try {
                    var template=new com.marketdata.config.redis.RedisConfig().redisTemplate(again,new JacksonConfig().objectMapper());
                    var reader=cache(template,Runnable::run,successor);
                    ReflectionTestUtils.setField(reader,"mapping",restart.authority);
                    assertTrue(reader.getLatestQuote(50001).isEmpty());
                    var first=quoteAt(2,8,now(restart.db),11);
                    reader.updateQuoteCache(first);
                    assertEquals(first,reader.getLatestQuote(50001).orElseThrow());
                    System.out.println("R22 QUOTE 103,1000,200,101,106,92,100,10:00:02,ABA,RESTART");
                } finally {again.destroy();}
            }
        }
    }
}
