package com.marketdata.observation;

import com.marketdata.candle.builder.RollingCandleBuffer;
import com.marketdata.candle.model.*;
import com.marketdata.common.models.*;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.config.redis.RedisConfig;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.testcontainers.containers.GenericContainer;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;

import static com.marketdata.observation.R2ReviewTest.*;
import static com.marketdata.observation.ReviewDeliveryTest.*;
import static org.junit.jupiter.api.Assertions.*;

class R2BoundaryTest {
    private static boolean ingest(RollingCandleBuffer b, NormalizedTick tick) {
        var start = tick.exchangeTimestamp().truncatedTo(java.time.temporal.ChronoUnit.MINUTES);
        return b.recordTick(new CandleKey(257,start,TimeFrame.ONE_MINUTE),start.plusSeconds(60),
                start,tick.exchangeTimestamp(),tick);
    }

    @Test
    void sessionDeltaOracle() {
        var random = new Random(904207);
        for (int run=0; run<500; run++) {
            int open=random.nextInt(10000), value=open;
            var buffer = new RollingCandleBuffer();
            var inputs=new ArrayList<NormalizedTick>();
            for(int minute=0;minute<3;minute++){
                int start=value;
                inputs.addAll(frameAt(minute*60+59,start,value+=random.nextInt(51),value+=random.nextInt(51)));
            }
            inputs.add(inputs.get(random.nextInt(inputs.size())));
            Collections.shuffle(inputs,random);
            for(var tick:inputs) assertTrue(ingest(buffer,tick));
            long total=0;
            for(int minute=0;minute<3;minute++) total+=bucket(buffer,minute).toImmutable(false).volume();
            assertEquals(value-open,total,"seed 904207 iteration "+run);
        }
        System.out.println("PROBE deltaOracle seed=904207 sessions=500 minuteBuckets=1500 offered=5000");
    }

    @Test
    void lateBeforeAndAfterFinalization() throws Exception {
        var initial=frameAt(59,100,120,140);
        var next=frameAt(61,150).getFirst();
        var buffer=new RollingCandleBuffer();
        ingest(buffer,initial.getFirst());
        ingest(buffer,next);
        assertEquals(50,bucket(buffer,1).toImmutable(false).volume());
        try(var pool=Executors.newFixedThreadPool(3)){
            var gate=new CyclicBarrier(3);
            var jobs=new ArrayList<Future<Boolean>>();
            for(int i:List.of(1,2,0)) jobs.add(pool.submit(()->{
                gate.await(5,TimeUnit.SECONDS);
                return ingest(buffer,initial.get(i));
            }));
            for(var job:jobs)assertTrue(job.get());
        }
        var agg=aggregator(buffer,Clock.fixed(T.plusSeconds(62),ZoneOffset.UTC));
        assertEquals(40,agg.finalizeClosedBuckets(T.plusSeconds(60),TimeFrame.ONE_MINUTE).getFirst().volume());
        assertFalse(ingest(buffer,initial.get(2)));
        assertEquals(10,bucket(buffer,1).toImmutable(false).volume());
    }

    private static NormalizedTick change(NormalizedTick t, Long quantity, WireObservation wire, int nano){
        return new NormalizedTick(t.instrumentToken(),t.systemIngressTimestamp().plusNanos(nano),
                t.lastPrice(),t.lastTradedQuantity(),quantity,t.averagePrice(),t.openInterest(),t.oiDayHigh(),
                t.oiDayLow(),t.exchangeTimestamp(),t.timestampSource(),t.marketDepth(),t.totalBuyQuantity(),
                t.totalSellQuantity(),t.lastTradedTimestamp(),wire);
    }

    @Test
    void volumeAuthorityAndMissingIntervals(){
        var first=frameAt(59,0,100);
        var mid=frameAt(61,115).getFirst();
        var last=frameAt(121,150).getFirst();
        var b=new RollingCandleBuffer();
        ingest(b,first.getFirst());
        ingest(b,change(mid,null,mid.wireObservation(),0));
        ingest(b,last);
        ingest(b,first.getLast());
        assertEquals(100,bucket(b,0).toImmutable(false).volume());
        assertFalse(bucket(b,1).hasObservedVolume());
        assertEquals(50,bucket(b,2).toImmutable(false).volume());
        var w=mid.wireObservation();
        var d=w.delivery();
        for(var replacement:List.of(
                new WireObservation(w.protocol(),UUID.randomUUID(),0,w.fields(),d),
                new WireObservation(w.protocol(),w.masterVersion(),0,w.fields(),new Delivery("DHAN",d.generation(),d.frame(),0,0)),
                new WireObservation(w.protocol(),w.masterVersion(),0,w.fields(),new Delivery("KITE",UUID.randomUUID(),d.frame(),0,0)))){
            var isolated=new RollingCandleBuffer();
            ingest(isolated,first.getLast());
            ingest(isolated,change(mid,115L,replacement,0));
            assertEquals(0,bucket(isolated,1).toImmutable(false).volume());
            assertThrows(IllegalStateException.class,()->ingest(isolated,mid));
        }
        var nextDay=frameAt(86461,150).getFirst();
        ingest(b,nextDay);
        assertEquals(0,bucket(b,1441).toImmutable(false).volume());
    }

    @Test
    void differentFramesAndNanoseconds(){
        var a=frameAt(59,100).getFirst();
        var b=frameAt(59,140).getFirst();
        var c=frameAt(61,150).getFirst();
        for(int nano:List.of(0,1)){
            var buffer=new RollingCandleBuffer();
            ingest(buffer,change(b,140L,b.wireObservation(),nano));
            ingest(buffer,a);
            ingest(buffer,c);
            assertEquals(10,bucket(buffer,1).toImmutable(false).volume());
        }
    }

    @Test
    void redisBindingSurvivesRestart() throws Exception {
        var quote=STORE.toQuoteSnapshot(mapped(pair().getFirst())).withCanonicalInstrumentId(CANONICAL);
        var scope=scope(quote,"NFO","NFO-OPT");
        var json=new JacksonConfig().objectMapper();
        try(var redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379)){
            redis.start();
            var id=redis.getContainerId();
            for(int phase=0;phase<2;phase++){
                if(phase==1){
                    assertEquals("OK",redis.execInContainer("redis-cli","SAVE").getStdout().trim());
                    redis.getDockerClient().restartContainerCmd(id).exec();
                    boolean ready=false;
                    for(int j=0;j<50&&!ready;j++){
                        Thread.sleep(100);
                        ready="PONG".equals(redis.execInContainer("redis-cli","PING").getStdout().trim());
                    }
                    assertTrue(ready);
                }
                var port=redis.getDockerClient().inspectContainerCmd(id).exec().getNetworkSettings()
                        .getPorts().getBindings().get(com.github.dockerjava.api.model.ExposedPort.tcp(6379))[0];
                var f=new LettuceConnectionFactory(redis.getHost(),Integer.parseInt(port.getHostPortSpec()));
                f.afterPropertiesSet();
                try{
                    var rt=new RedisConfig().redisTemplate(f,json);
                    if(phase==0) writer(rt).updateQuoteCache(quote);
                    var cold=writer(rt);
                    assertTrue(cold.getBoundQuote(scope).isPresent());
                    for(var key:List.of("provider","generation","master","canonical","session","securityId","role","venue","segment")){
                        var node=(com.fasterxml.jackson.databind.node.ObjectNode)json.valueToTree(scope);
                        switch(key){
                            case "generation","master","canonical" -> node.put(key,UUID.randomUUID().toString());
                            case "session" -> node.put(key,"2025-06-16");
                            case "securityId" -> node.put(key,258);
                            case "role" -> {
                                node.put(key,"SHADOW");
                                assertTrue(cold.getBoundQuote(json.treeToValue(node,MarketObservation.Scope.class)).isEmpty());
                                node.put(key,"HISTORICAL");
                            }
                            default -> node.put(key,"OTHER");
                        }
                        assertTrue(cold.getBoundQuote(json.treeToValue(node,MarketObservation.Scope.class)).isEmpty(),key);
                    }
                }finally{f.destroy();}
            }
            System.out.println("PROBE redis phases=cold,restart matched=2 denied=20");
        }
    }

    @Test
    void cutoffPolicy(){
        var m=ObservationStateTest.timeline().getFirst();
        var u=ObservationStateTest.assigned().apply(m);
        var at=m.clocks().knownAt();
        var age=Duration.between(m.clocks().economic(),at);
        assertFalse(u.contributesPrice(null,age));
        assertFalse(u.contributesPrice(at,null));
        assertFalse(u.contributesPrice(at.minusNanos(1),age));
        assertThrows(IllegalArgumentException.class,()->u.contributesPrice(at,Duration.ofNanos(-1)));
        assertTrue(u.contributesPrice(at,age));
        assertFalse(u.contributesPrice(at.plusNanos(1),age));
        assertFalse(u.contributesPrice(at,Duration.ZERO));
        var zeroAge=new MarketObservation(m.scope(),m.delivery(),m.kind(),"synthetic/1",
                new MarketObservation.Clocks(at,at,at,null,null),m.fields(),null);
        assertTrue(ObservationStateTest.assigned().apply(zeroAge).contributesPrice(at,Duration.ZERO));
    }
}
