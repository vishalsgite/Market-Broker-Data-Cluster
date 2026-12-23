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
        if(Files.exists(receipts))sql.execute(Files.readString(receipts));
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
}
