package com.marketdata.observation;

import com.marketdata.config.application.JacksonConfig;
import com.marketdata.publishing.dlq.FallbackDiskSpooler;
import com.marketdata.publishing.service.TickCustody;
import com.marketdata.publishing.service.TickCustody.Outcome;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.support.SendResult;

import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.concurrent.*;
import static org.mockito.Mockito.*;
import static com.marketdata.observation.R2ReviewTest.*;
import static com.marketdata.observation.ReviewDeliveryTest.*;

@SuppressWarnings("unchecked")
public class PendingCost {
    static volatile Object keep;

    private static long used() throws Exception {
        System.gc();
        Thread.sleep(150);
        return Runtime.getRuntime().totalMemory()-Runtime.getRuntime().freeMemory();
    }

    public static void main(String[] args) throws Exception {
        var ctx=(ch.qos.logback.classic.LoggerContext)org.slf4j.LoggerFactory.getILoggerFactory();
        ctx.getLogger("ROOT").setLevel(ch.qos.logback.classic.Level.OFF);
        var directory=Files.createTempDirectory("delivery-measure");
        var disk=new FallbackDiskSpooler(directory.toString(),new JacksonConfig().objectMapper());
        var route=new Route(disk);
        var custody=(TickCustody)org.springframework.test.util.ReflectionTestUtils.getField(route.publishing,"custody");
        keep=custody;
        int n=10000;
        var ticks=new com.marketdata.common.models.NormalizedTick[n];
        for(int i=0;i<n;i++)ticks[i]=mapped(pair().getFirst()).tick();
        // Precreate fixtures and avoid retaining Mockito calls per reservation.
        var envelopes=new com.marketdata.publishing.model.MarketEventEnvelope[n];
        for(int i=0;i<n;i++){
            var metadata=com.marketdata.publishing.model.EventMetadata.create(
                    com.marketdata.publishing.model.EventType.TICK_NORMALIZED,257L,"1234567890","fixture",CANONICAL);
            envelopes[i]=new com.marketdata.publishing.model.MarketEventEnvelope<>(metadata,ticks[i]);
        }
        for(int i=0;i<1000;i++){
            var e=envelopes[i];
            custody.reserve(ticks[i],n,()->e).cancelAdmission();
        }
        var meter=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        long tid=Thread.currentThread().threadId();
        long before=used(),allocated=meter.getThreadAllocatedBytes(tid);
        for(int i=0;i<n;i++){
            var e=envelopes[i];
            custody.reserve(ticks[i],n,()->e);
        }
        long extra=meter.getThreadAllocatedBytes(tid)-allocated,retained=used()-before;
        if(custody.pending()!=n)throw new AssertionError();
        java.lang.ref.Reference.reachabilityFence(envelopes);
        java.lang.ref.Reference.reachabilityFence(ticks);
        long start=System.nanoTime();
        if(custody.drain(5)!=n)throw new AssertionError();
        System.out.printf("PROBE reservations=%d allocatedEach=%d approximateRetainedEach=%d shutdownWaitBudgetMs=5 drainUs=%d%n",
                 n,extra/n,retained/n,(System.nanoTime()-start)/1000);

        var delayed=new Route(disk);
        var pending=new CompletableFuture<SendResult<String,Object>>();
        doReturn(pending).when(delayed.kafka).send(any(ProducerRecord.class));
        var raw=pair().getFirst();
        var accepted=delayed.normalizer.normalizeAndRoute(raw);
        Files.delete(directory);
        Files.createFile(directory);
        pending.completeExceptionally(new TimeoutException());
        if(accepted.custody().toCompletableFuture().join()!=Outcome.UNRESOLVED) throw new AssertionError();
        delayed.ack();
        var retry=delayed.normalizer.normalizeAndRoute(raw);
        if(retry.custody().toCompletableFuture().join()!=Outcome.ACKNOWLEDGED || delayed.events.get()!=1)
            throw new AssertionError();
        System.out.println("PROBE delayedDoubleFailure=UNRESOLVED recovered=1 pending=0 local=1");
    }
}
