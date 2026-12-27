package com.marketdata.connectivity.ownership;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.observation.Delivery;
import com.marketdata.observation.MarketObservation;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.testcontainers.containers.GenericContainer;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.Executor;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class QuoteAuthorityTest {
    static final UUID MASTER=new UUID(1,1), SOURCE=new UUID(2,2);
    static final Instant TIME=Instant.ofEpochSecond(1750000000);
    static QuoteSnapshot quote(long token,int n) {
        var d=new Delivery("KITE",SOURCE,n,0,0);
        var ts=TIME.plusNanos(n);
        return new QuoteSnapshot(token,BigDecimal.valueOf(10000L+n,2),null,null,null,null,null,null,null,
                ts,new UUID(1,token).toString(),new QuoteSnapshot.Evidence(MASTER,ts,
                TimestampSource.EXCHANGE_WIRE,d,null,null,false,"X","S"),null);
    }
    static MarketObservation.Scope scope(long token){
        return new MarketObservation.Scope("KITE",SOURCE,"X","S",token,new UUID(1,token),MASTER,
                TIME.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate(),MarketObservation.Role.LIVE);
    }
    static RedisQuoteCacheWriter cache(RedisTemplate<String,Object> template,Executor executor,LiveGatewayOwnership gateway){
        var c=new RedisQuoteCacheWriter(template,executor,mock(MarketDataMetricsFacade.class));
        ReflectionTestUtils.setField(c,"gateway",gateway);
        return c;
    }
    static void migrate(JdbcTemplate sql)throws Exception{
        var base=Path.of("src/main/resources/db/migration");
        for(String f:List.of("V45__live_gateway_ownership","V54__gateway_generation"))
            sql.execute(Files.readString(base.resolve(f+".sql")));
        var receipts=base.resolve("V55__quote_authority.sql");
        sql.execute(Files.readString(receipts));
    }
    static int visible(RedisQuoteCacheWriter writer,boolean bound){
        int n=0;
        for(int i=0;i<48;i++)if((bound?writer.getBoundQuote(scope(5000+i)):writer.getLatestQuote(5000+i)).isPresent())n++;
        return n;
    }
    static void revoke(JdbcTemplate sql,LiveGatewayOwnership owner)throws Exception{
        var id=sql.queryForObject("SELECT owner_id FROM live_gateway_ownership",UUID.class);
        assertEquals(1,GatewayGenerationTest.fence(sql,id,owner.generation()));
    }
    @Test void revokedBatchNeverLeaksThroughAnyReader() throws Exception {
        try(var redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
            var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").start()){
            redis.start();
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            migrate(sql);
            var owner=GatewayGenerationTest.gateway(sql);
            owner.initialize();
            var factory=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));
            factory.afterPropertiesSet();
            try {
                var template=new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,new JacksonConfig().objectMapper());
                var queue=new ArrayDeque<Runnable>();
                var writer=cache(template,queue::add,owner);
                writer.updateQuoteCacheBatch(java.util.stream.IntStream.range(0,48).mapToObj(i->quote(5000+i,i+2)).toList());
                int before=writer.getAllL1Quotes().size();
                for(int i=0;i<24;i++)queue.remove().run();
                int authorized=visible(cache(template,Runnable::run,owner),true);
                revoke(sql,owner);
                while(!queue.isEmpty())queue.remove().run();
                int old=visible(writer,false),bound=visible(writer,true),all=writer.getAllL1Quotes().size();
                int cold=visible(cache(template,Runnable::run,owner),false);
                var next=GatewayGenerationTest.gateway(sql);
                next.initialize();
                var successor=cache(template,Runnable::run,next);
                int inherited=visible(successor,false);
                int physical=0;
                for(int i=0;i<48;i++)if(Boolean.TRUE.equals(template.hasKey("mds:quote:token:"+(5000+i))))physical++;
                System.out.printf("REVOKE submitted=48 queuedVisible=%d authorized=%d redis=%d revoked=%d bound=%d aggregate=%d cold=%d successor=%d%n",
                        before,authorized,physical,old,bound,all,cold,inherited);
                assertEquals(24,authorized);
                assertEquals(24,physical);
                assertEquals(List.of(0,0,0,0,0,0),List.of(before,old,bound,all,cold,inherited));
            } finally { factory.destroy(); }
        }
    }
    static final class Intercept extends RedisTemplate<String,Object> {
        volatile boolean lose,offline;
        volatile org.springframework.data.redis.core.RedisCallback<?> saved;
        volatile Runnable barrier;
        volatile Runnable afterMutation;
        Intercept(RedisTemplate<String,Object> real) {
            setConnectionFactory(real.getConnectionFactory());
            setValueSerializer(real.getValueSerializer());
            setKeySerializer(real.getKeySerializer());
            afterPropertiesSet();
        }
        @Override public <T> T execute(org.springframework.data.redis.core.RedisCallback<T> callback) {
            if (offline) throw new org.springframework.dao.DataAccessResourceFailureException("controlled outage");
            saved=callback;
            if (barrier!=null)barrier.run();
            T result=super.execute(callback);
            if (afterMutation!=null) afterMutation.run();
            if (lose) throw new org.springframework.dao.QueryTimeoutException("reply withheld after mutation");
            return result;
        }
        Object late(org.springframework.data.redis.core.RedisCallback<?> callback) {return super.execute(callback);}
    }

    @Test void commandOutcomeFencingAndPopulatedUpgrade() throws Exception {
        try(var redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
            var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").start();
            var pool=new com.zaxxer.hikari.HikariDataSource();
            var threads=java.util.concurrent.Executors.newFixedThreadPool(2)) {
            redis.start();
            pool.setDataSource(pg.getPostgresDatabase());
            var down=new java.util.concurrent.atomic.AtomicBoolean();
            var ds=new org.springframework.jdbc.datasource.DelegatingDataSource(pool) {
                @Override public java.sql.Connection getConnection() throws java.sql.SQLException {
                    if (down.get()) throw new java.sql.SQLTransientConnectionException("controlled");
                    return super.getConnection();
                }
            };
            var sql=new JdbcTemplate(ds);
            for(String name:List.of("V45__live_gateway_ownership","V54__gateway_generation"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+name+".sql")));
            var owner=GatewayGenerationTest.gateway(sql);
            owner.initialize();
            var id=sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
            String migration=Files.readString(Path.of("src/main/resources/db/migration/V55__quote_authority.sql"));
            sql.execute(migration);
            assertThrows(org.springframework.dao.DataAccessException.class,()->sql.execute(migration));
            assertEquals(id,sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class));
            assertEquals(0,sql.queryForObject("select count(*) from gateway_quote_head",Integer.class));
            var factory=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));
            factory.afterPropertiesSet();
            try {
                var template=new Intercept(new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,new JacksonConfig().objectMapper()));
                var a=cache(template,Runnable::run,owner);
                long token=5001;
                var initial=quote(token,1);
                var key="mds:quote:token:"+token;
                template.opsForValue().set(key,initial);
                assertTrue(a.getLatestQuote(token).isEmpty());
                a.updateQuoteCache(quote(token,2));
                assertEquals(quote(token,2),a.getBoundQuote(scope(token)).orElseThrow());
                template.lose=true;
                a.updateQuoteCache(quote(token,3));
                var old=template.saved;
                template.lose=false;
                assertTrue(a.getAllL1Quotes().isEmpty());
                assertTrue(cache(template,Runnable::run,owner).getLatestQuote(token).isEmpty());
                a.updateQuoteCache(quote(token,4));
                assertEquals(quote(token,4),a.getLatestQuote(token).orElseThrow());
                a.updateQuoteCache(quote(token,1));
                assertEquals(quote(token,4),a.getLatestQuote(token).orElseThrow());
                template.offline=true;
                a.updateQuoteCache(quote(token,5));
                assertTrue(a.getLatestQuote(token).isEmpty());
                assertTrue(a.getAllL1Quotes().isEmpty());
                template.offline=false;
                assertEquals(quote(token,4),a.getLatestQuote(token).orElseThrow());
                down.set(true);
                assertTrue(a.getLatestQuote(token).isEmpty());
                a.updateQuoteCache(quote(token,6));
                down.set(false);
                owner.checkRegistration();
                assertEquals(quote(token,4),a.getBoundQuote(scope(token)).orElseThrow());
                var queue=new ArrayDeque<Runnable>();
                var async=cache(template,queue::add,owner);
                async.updateQuoteCache(quote(token,7));
                async.updateQuoteCache(quote(token,8));
                // Only the oldest update is dispatchable. The next update belongs to that drain.
                assertEquals(1,queue.size());
                queue.removeLast().run();
                assertTrue(queue.isEmpty());
                assertEquals(quote(token,8),a.getLatestQuote(token).orElseThrow());
                // A database revoker must wait at the pinned mutation boundary.
                var entered=new java.util.concurrent.CountDownLatch(1);
                var release=new java.util.concurrent.CountDownLatch(1);
                template.barrier=()->{
                    entered.countDown();
                    try {assertTrue(release.await(10,java.util.concurrent.TimeUnit.SECONDS));}
                    catch(InterruptedException e){throw new AssertionError(e);}
                };
                var operation=threads.submit(()->a.updateQuoteCache(quote(token,9)));
                assertTrue(entered.await(5,java.util.concurrent.TimeUnit.SECONDS));
                var inFlight=template.saved;
                var revoker=threads.submit(()->{revoke(sql,owner);return true;});
                try {
                    org.awaitility.Awaitility.await().atMost(5,java.util.concurrent.TimeUnit.SECONDS).until(()->Boolean.TRUE.equals(
                            sql.queryForObject("select exists(select from pg_stat_activity where wait_event_type='Lock' and query like '%gateway_generation%')",Boolean.class)));
                    assertFalse(revoker.isDone());
                } finally {release.countDown();}
                operation.get(10,java.util.concurrent.TimeUnit.SECONDS);
                assertTrue(revoker.get(10,java.util.concurrent.TimeUnit.SECONDS));
                template.barrier=null;
                assertTrue(a.getLatestQuote(token).isEmpty());
                assertEquals(1,sql.queryForObject("select count(*) from gateway_quote_head",Integer.class));
                var successor=GatewayGenerationTest.gateway(sql);
                successor.initialize();
                var b=cache(template,Runnable::run,successor);
                assertTrue(b.getLatestQuote(token).isEmpty());
                b.updateQuoteCache(quote(token,10));
                assertEquals(0L,template.late(inFlight));
                assertEquals(0L,template.late(old));
                a.updateQuoteCache(quote(token,11));
                assertEquals(quote(token,10),b.getLatestQuote(token).orElseThrow());
                assertTrue(template.getExpire(key)>0);
                var alias="mds:quote:"+initial.canonicalInstrumentId();
                template.opsForValue().set(alias,quote(token,13));
                assertTrue(b.getBoundQuote(scope(token)).isEmpty());
                assertTrue(b.getAllL1Quotes().isEmpty());
                b.updateQuoteCache(quote(token,14));
                assertEquals(quote(token,14),b.getBoundQuote(scope(token)).orElseThrow());
                assertEquals(2,sql.queryForObject("select generation from gateway_quote_head",Integer.class));
                assertEquals(0,redis.execInContainer("redis-cli","SAVE").getExitCode());
                redis.getDockerClient().restartContainerCmd(redis.getContainerId()).withTimeout(2).exec();
                org.awaitility.Awaitility.await().atMost(20,java.util.concurrent.TimeUnit.SECONDS)
                        .ignoreExceptions().until(()->"PONG".equals(redis.execInContainer("redis-cli","PING").getStdout().trim()));
                // Docker may reassign the published port on restart. Query the live binding.
                var ports=redis.getDockerClient().inspectContainerCmd(redis.getContainerId()).exec()
                        .getNetworkSettings().getPorts().getBindings();
                int port=Integer.parseInt(ports.get(com.github.dockerjava.api.model.ExposedPort.tcp(6379))[0].getHostPortSpec());
                var fresh=new LettuceConnectionFactory(redis.getHost(),port);
                fresh.afterPropertiesSet();
                try {
                    org.awaitility.Awaitility.await().atMost(15,java.util.concurrent.TimeUnit.SECONDS).ignoreExceptions()
                            .until(()->{try(var connection=fresh.getConnection()){return "PONG".equals(connection.ping());}});
                    successor.checkRegistration();
                    var restored=new com.marketdata.config.redis.RedisConfig().redisTemplate(
                            fresh,new JacksonConfig().objectMapper());
                    var restart=cache(restored,Runnable::run,successor);
                    assertEquals(quote(token,14),restart.getLatestQuote(token).orElseThrow());
                    restart.updateQuoteCache(quote(token,12));
                    assertEquals(quote(token,14),cache(restored,Runnable::run,successor)
                            .getLatestQuote(token).orElseThrow());
                    // Restored aliases can both agree on a stale snapshot while SQL has a newer head.
                    restored.opsForValue().set(key,quote(token,10));
                    restored.opsForValue().set(alias,quote(token,10));
                    assertTrue(cache(restored,Runnable::run,successor).getBoundQuote(scope(token)).isEmpty());
                    restart.updateQuoteCache(quote(token,15));
                    assertEquals(quote(token,15),restart.getLatestQuote(token).orElseThrow());
                    sql.update("UPDATE gateway_quote_head SET valid_until=clock_timestamp()");
                    assertTrue(restart.getLatestQuote(token).isEmpty());
                } finally {fresh.destroy();}
                assertTrue(b.getLatestQuote(token).isEmpty());
                System.out.println("R2 CACHE loss=withheld outage=withheld database=withheld blockedFence=1 stale=2 successor=14 aliasMismatch=withheld ttl=withheld");
            } finally {factory.destroy();}
        }
    }
}
