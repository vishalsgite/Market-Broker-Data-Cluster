package com.marketdata.observation;

import com.marketdata.candle.builder.RollingCandleBuffer;
import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.observation.R2ReviewTest.Route;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import com.marketdata.publishing.dlq.FallbackDiskSpooler;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.function.IntConsumer;
import static com.marketdata.observation.R2ReviewTest.*;
import static com.marketdata.observation.ReviewDeliveryTest.*;
import static org.mockito.Mockito.*;

/** Diagnostic runner. Compile against Maven test classpath. No live infrastructure. */
@SuppressWarnings("unchecked")
public class CustodyCost {
    static volatile long sink;
    static void measure(String name,int n,IntConsumer task){
        var meter=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        long id=Thread.currentThread().threadId();
        for(int i=0;i<n/4;i++)task.accept(i);
        long[] ns=new long[n];
        long bytes=meter.getThreadAllocatedBytes(id);
        for(int i=0;i<n;i++){
            long t=System.nanoTime();
            task.accept(i);
            ns[i]=System.nanoTime()-t;
        }
        bytes=meter.getThreadAllocatedBytes(id)-bytes;
        Arrays.sort(ns);
        System.out.printf("PROBE scenario=%s n=%d bytes=%d ns50=%d ns95=%d ns99=%d%n",
                name,n,bytes/n,ns[n/2],ns[n*95/100],ns[n*99/100]);
    }

    public static void main(String[] args)throws Exception{
        var context=(ch.qos.logback.classic.LoggerContext)org.slf4j.LoggerFactory.getILoggerFactory();
        context.getLogger("ROOT").setLevel(ch.qos.logback.classic.Level.ERROR);
        var q=STORE.toQuoteSnapshot(mapped(pair().getFirst())).withCanonicalInstrumentId(CANONICAL);
        var scope=scope(q,"NFO","NFO-OPT");
        var cache=new RedisQuoteCacheWriter(mock(RedisTemplate.class),ignored->{},mock(MarketDataMetricsFacade.class));
        ((Map<Long,QuoteSnapshot>)ReflectionTestUtils.getField(cache,"l1QuoteCache")).put(257L,q);
        measure("bound",50000,i->{if(cache.getBoundQuote(scope).isEmpty())throw new AssertionError();});
        var a=frameAt(59,100,120,140);
        var b=frameAt(61,150).getFirst();
        // Use a mutable clock so every iteration admits both buckets.
        class TestClock extends Clock {
            Instant now;
            public Instant instant(){return now;}
            public ZoneId getZone(){return ZoneOffset.UTC;}
            public Clock withZone(ZoneId z){throw new UnsupportedOperationException();}
        }
        TestClock timer=new TestClock();
        measure("fourTickBuffer",2000,i->{
            timer.now=a.getFirst().systemIngressTimestamp();
            var buffer=new RollingCandleBuffer();
            var agg=aggregator(buffer,timer);
            a.forEach(agg::processTick);
            timer.now=b.systemIngressTimestamp();
            agg.processTick(b);
            long v=bucket(buffer,1).toImmutable(false).volume();
            if(v!=10)throw new AssertionError();
            sink+=v;
        });
        var spool=new FallbackDiskSpooler(Files.createTempDirectory("fallback-probe").toString(),
                new JacksonConfig().objectMapper());
        var route=new Route(spool);
        route.ack();
        var input=new ArrayDeque<com.marketdata.ingestion.model.RawQuotePacket>();
        for(int i=0;i<1500;i++)input.add(pair().getFirst());
        measure("routeAck",1000,i->{
            if(!route.normalizer.normalizeAndRoute(input.remove()).isSuccess())throw new AssertionError();
        });
        var retained=new Route(spool);
        var future=new CompletableFuture<org.springframework.kafka.support.SendResult<String,Object>>();
        doReturn(future).when(retained.kafka).send(any(org.apache.kafka.clients.producer.ProducerRecord.class));
        measure("routePending",100,i->{
            if(!retained.normalizer.normalizeAndRoute(input.remove()).isSuccess())throw new AssertionError();
        });
        future.complete(Route.receipt());
        var disk=new Route(spool);
        disk.fail("async");
        measure("fallback",40,i->{
            disk.breaker.recordSuccess();
            if(!disk.normalizer.normalizeAndRoute(input.remove()).isSuccess())throw new AssertionError();
        });
        if(spool.totalSuccesses()!=50)throw new AssertionError();
        System.out.printf("PROBE warmIncluded routeAck=%d pendingThenAck=%d spool=%d%n",
                route.events.get(),retained.events.get(),disk.events.get());
    }
}
