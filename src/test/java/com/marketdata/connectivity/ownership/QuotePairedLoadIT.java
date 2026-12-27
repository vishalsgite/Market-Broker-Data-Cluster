package com.marketdata.connectivity.ownership;

import com.marketdata.config.application.JacksonConfig;
import com.marketdata.config.redis.RedisConfig;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.GenericContainer;
import static com.marketdata.connectivity.ownership.QuoteAuthorityTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** Paired projection-only cost. An unavailable connection must not return a previously cached value. */
class QuotePairedLoadIT {
    @Test void fullFailureDoesNotReturnPreOutageQuoteAfterClientRestart() throws Exception {
        try (var live=new QuoteRecoveryTest.Lab()) {
            var first=live.at(1,1,184);
            live.write(first);
            assertEquals(first,live.get());
            live.factory.stop();
            live.write(live.at(1,2,184));
            assertNull(live.get());
            live.factory.start();
            assertNull(live.get());
            var replacement=live.at(1,6,184);
            live.write(replacement);
            assertEquals(replacement,live.get());
        }
    }

    @Test void compareBoundReadsAcrossClientOutage() throws Exception {
        try (var server=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
             var pg=EmbeddedPostgres.builder().start()) {
            server.start();
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            migrate(sql);
            var owner=GatewayGenerationTest.gateway(sql);
            owner.initialize();
            var factory=new LettuceConnectionFactory(server.getHost(),server.getMappedPort(6379));
            factory.afterPropertiesSet();
            try {
                var template=new RedisConfig().redisTemplate(factory,new JacksonConfig().objectMapper());
                var writer=cache(template,Runnable::run,owner);
                int count=24;
                writer.updateQuoteCache(quote(4000,1));
                assertEquals(quote(4000,1),writer.getBoundQuote(scope(4000)).orElseThrow());
                for (int cycle=1;cycle<=3;cycle++) {
                    int revision=cycle;
                    boolean online=cycle!=2;
                    if (!online) factory.stop();
                    if (cycle==3) {
                        factory.start();
                        // A failed price-only update keeps the last confirmed clock and delivery.
                        assertEquals(quote(5000,1),writer.getBoundQuote(scope(5000)).orElseThrow());
                        assertEquals("UNCERTAIN",writer.publicationState(5000).name());
                    }
                    owner.checkRegistration();
                    var planned=IntStream.range(0,count).mapToObj(i->quote(5000+i,revision)).toList();
                    long begin=System.nanoTime();
                    writer.updateQuoteCacheBatch(planned);
                    long written=System.nanoTime();
                    int found=0;
                    for(int i=0;i<count;i++) {
                        var result=writer.getBoundQuote(scope(5000+i));
                        if (result.isPresent()) found++;
                        if (online) assertEquals(planned.get(i),result.orElseThrow());
                        else assertTrue(result.isEmpty(),"prior revision escaped when Redis was unavailable");
                    }
                    long end=System.nanoTime();
                    assertTrue(owner.acceptsLiveWork());
                    System.out.printf("E10REDIS cycle=%d available=%b offered=%d fresh=%d writeUs=%d readUs=%d%n",
                            cycle,online,count,found,(written-begin)/1000,(end-written)/1000);
                }
            } finally { factory.destroy(); }
        }
    }
}
