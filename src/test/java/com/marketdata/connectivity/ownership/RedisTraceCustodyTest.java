package com.marketdata.connectivity.ownership;

import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.HashSet;
import static org.junit.jupiter.api.Assertions.*;

/** A stopped Lettuce client and an unavailable Redis listener are distinct
 * faults. Only change the private Testcontainers instance created here. */
class RedisTraceCustodyTest {
    @Test void matchedTraceAndQuoteArms() throws Exception {
        try (var f = new QuoteRecoveryTest.Lab()) {
            var redis = new StringRedisTemplate(f.factory);
            var ids = new NumericTraceIdAllocator(redis);
            var issued = new HashSet<String>();
            assertTrue(issued.add(ids.nextId()));
            int frame = 5; // the shared oracle uses n=4 for a deliberately late exchange timestamp
            for (String arm : new String[]{"healthy","client-stop","server-unreachable"}) {
                f.owner.checkRegistration();
                var initial = f.at(1,frame++,184);
                f.write(initial);
                assertEquals(initial,f.get());
                var mark = f.at(1,frame++,184);
                boolean stop = arm.equals("client-stop");
                boolean server = arm.equals("server-unreachable");
                if (stop) f.factory.stop();
                if (server) {
                    assertEquals("OK",f.redis.execInContainer("redis-cli","CONFIG","SET","port","6380").getStdout().trim());
                    f.factory.resetConnection();
                }
                try {
                    if (stop || server) assertThrows(RuntimeException.class,
                            () -> redis.opsForValue().get(NumericTraceIdAllocator.COUNTER_KEY));
                    long start = System.nanoTime();
                    int failures = 0;
                    for (int i=0;i<3100;i++) {
                        try { assertTrue(issued.add(ids.nextId())); }
                        catch (RuntimeException unavailable) { failures++; }
                    }
                    long elapsed = System.nanoTime() - start;
                    f.write(mark);
                    boolean fresh = mark.equals(f.get());
                    System.out.printf("FF01 cache arm=%s offeredTrace=3100 failedTrace=%d traceNs=%d current=%b%n",
                            arm,failures,elapsed,fresh);
                    assertEquals(!stop && !server,fresh);
                    if (!fresh) assertNull(f.get());
                    assertEquals(0,failures,"a short outage must not discard the identified cohort");
                } finally {
                    if (stop) f.factory.start();
                    if (server) {
                        assertEquals("OK",f.redis.execInContainer("redis-cli","-p","6380","CONFIG","SET","port","6379")
                                .getStdout().trim());
                        f.factory.resetConnection();
                    }
                }
                if (stop || server) assertNull(f.get(),"restart alone cannot heal a quote");
                var restored = f.at(1,frame++,184);
                f.write(restored);
                assertEquals(restored,f.get());
            }
            assertEquals(9301,issued.size());
        }
    }
}
