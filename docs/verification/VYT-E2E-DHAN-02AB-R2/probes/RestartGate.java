import java.time.Instant;
import java.math.BigDecimal;
import com.marketdata.observation.*;
import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.normalization.model.TimestampSource;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

public class RestartGate {

 static final UUID ORIGIN=new UUID(1,1), MASTER=new UUID(2,2);
 static final Instant AT=Instant.ofEpochSecond(1750000000,123456789);
 static QuoteSnapshot q(String provider,UUID generation,UUID master,long frame,int packet,int price,int receiptShift,int eventShift){
    var d=new Delivery(provider,generation,frame,packet,0);
    return new QuoteSnapshot(257,BigDecimal.valueOf(price,2),null,null,null,null,null,null,null,AT.plusSeconds(receiptShift),
            null,new QuoteSnapshot.Evidence(master,AT.minusSeconds(5).plusSeconds(eventShift),TimestampSource.EXCHANGE_WIRE,d,11,null,false,"NFO","NFO-OPT"),null);
 }

    static QuoteSnapshot price(int i) {
        return q("KITE",ORIGIN,MASTER,i,0,10000+i,i,0);
    }
    public static void main(String[] args){
        try(var redis=new org.testcontainers.containers.GenericContainer<>("redis:7-alpine").withExposedPorts(6379)){
            redis.start();
            var id=redis.getContainerId();
            var canonical=new UUID(4,5).toString();
            try {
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
                    var f=new LettuceConnectionFactory(redis.getHost(),Integer.parseInt(redis.getDockerClient().inspectContainerCmd(id).exec().getNetworkSettings().getPorts().getBindings().get(com.github.dockerjava.api.model.ExposedPort.tcp(6379))[0].getHostPortSpec()));
                    f.afterPropertiesSet();
                    try{
                        var rt=new com.marketdata.config.redis.RedisConfig().redisTemplate(f,new com.marketdata.config.application.JacksonConfig().objectMapper());
                        var cache=new RedisQuoteCacheWriter(rt,Runnable::run,mock(MarketDataMetricsFacade.class));
                        if(phase==0){
                            cache.updateQuoteCache(price(1));
                            cache.updateQuoteCache(price(2).withCanonicalInstrumentId(canonical));
                            var n=price(3);
                            var missing=new QuoteSnapshot(257,n.lastPrice(),null,null,null,null,null,null,null,n.lastUpdated(),canonical,
                                new QuoteSnapshot.Evidence(MASTER,null,TimestampSource.MISSING,n.evidence().delivery(),null,null,false,"NFO","NFO-OPT"),null);
                            cache.updateQuoteCache(missing);
                        } else {
                            cache.updateQuoteCache(q("KITE",ORIGIN,MASTER,4,0,9999,4,-1).withCanonicalInstrumentId(canonical));
                        }
                        var scope=new MarketObservation.Scope("KITE",ORIGIN,"NFO","NFO-OPT",257,UUID.fromString(canonical),
                                MASTER,java.time.LocalDate.of(2025,6,15),MarketObservation.Role.LIVE);
                        var quote=cache.getBoundQuote(scope).orElseThrow();
                        assertEquals(3,quote.evidence().delivery().frame());
                        assertNull(quote.evidence().exchangeTime());
                        assertEquals(AT.minusSeconds(5),quote.evidence().exchangeFloor());
                        assertEquals(canonical,quote.canonicalInstrumentId());
                        if(phase==1){
                            try(var pool=java.util.concurrent.Executors.newFixedThreadPool(6)){
                                var tasks=new ArrayList<java.util.concurrent.Future<?>>();
                                for(int i=5;i<=104;i++){
                                    int j=i;
                                    tasks.add(pool.submit(()->{
                                        cache.updateQuoteCache(price(j).withCanonicalInstrumentId(canonical));
                                        cache.getBoundQuote(scope).ifPresent(q->assertEquals(canonical,q.canonicalInstrumentId()));
                                    }));
                                }
                                for(var future:tasks)future.get();
                            }
                            var cold=new RedisQuoteCacheWriter(rt,Runnable::run,mock(MarketDataMetricsFacade.class));
                            assertEquals(104,cold.getBoundQuote(scope).orElseThrow().evidence().delivery().frame());
                            assertEquals(104,cache.getBoundQuote(scope).orElseThrow().evidence().delivery().frame());
                            System.out.println("PROBE redis savedRestart=3 floor=preserved delayed=blocked concurrent=100 winnerHotCold=104");
                        }
                    }finally{f.destroy();}
                }
            }catch(Exception e){throw new IllegalStateException(e);}
        }
    }
}
