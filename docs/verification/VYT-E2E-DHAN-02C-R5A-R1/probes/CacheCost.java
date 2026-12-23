package com.marketdata.connectivity.ownership;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.config.application.*;
import com.marketdata.observation.Delivery;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import com.marketdata.normalization.model.TimestampSource;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.test.util.ReflectionTestUtils;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.LockSupport;
import static org.mockito.Mockito.*;

public final class CacheCost {
    static final UUID MASTER=new UUID(1,1), ORIGIN=new UUID(2,2);
    static final Instant AT=Instant.ofEpochSecond(1750000000);
    static QuoteSnapshot quote(long scope,int sequence) {
        var d=new Delivery("KITE",ORIGIN,sequence,0,0);
        var stamp=AT.plusMillis(sequence);
        return new QuoteSnapshot(scope,BigDecimal.valueOf(10000L+sequence,2),null,null,null,null,null,null,null,
                stamp,new UUID(1,scope).toString(),
                new QuoteSnapshot.Evidence(MASTER,stamp,TimestampSource.EXCHANGE_WIRE,d,null,null,false,"X","S"),null);
    }
    static class Distribution {
        final long[] values;
        final AtomicInteger index=new AtomicInteger();
        Distribution(int cap){values=new long[cap];}
        void add(long value){values[index.getAndIncrement()]=value;}
        void show(String id,String operation){
            var a=Arrays.copyOf(values,index.get());
            Arrays.sort(a);
            System.out.println("COST "+id+" "+operation+" "+a.length+" "+Arrays.stream(a).sum()+" "+
                a[(a.length-1)/2]+" "+a[(99*a.length+99)/100-1]+" "+a[a.length-1]);
        }
    }
    static final ThreadLocal<Distribution> COMMAND=new ThreadLocal<>();
    static final class MeasuredTemplate extends RedisTemplate<String,Object> {
        MeasuredTemplate(RedisTemplate<String,Object> t){
            setConnectionFactory(t.getConnectionFactory());
            setKeySerializer(t.getKeySerializer());
            setValueSerializer(t.getValueSerializer());
            setHashKeySerializer(t.getHashKeySerializer());
            setHashValueSerializer(t.getHashValueSerializer());
            afterPropertiesSet();
        }
        @Override public <T> T execute(org.springframework.data.redis.core.RedisCallback<T> callback){
            var d=COMMAND.get();
            if(d==null)return super.execute(callback);
            long t=System.nanoTime();
            try{return super.execute(callback);}
            finally{d.add(System.nanoTime()-t);}
        }
    }
    static final class Pool extends HikariDataSource {
        volatile Distribution acquire;
        @Override public java.sql.Connection getConnection() throws java.sql.SQLException {
            long now=System.nanoTime();
            var c=super.getConnection();
            var d=acquire;
            if(d!=null)d.add(System.nanoTime()-now);
            return c;
        }
    }
    static final class Sql extends JdbcTemplate {
        volatile Distribution guard;
        Sql(Pool p){super(p);}
        @Override public <T> T query(String s,ResultSetExtractor<T> r,Object... args){
            long now=System.nanoTime();
            try{return super.query(s,r,args);}
            finally {
                var d=guard;
                if(d!=null && s.contains("live_gateway_ownership"))d.add(System.nanoTime()-now);
            }
        }
    }
    static class MeasuredOwner extends LiveGatewayOwnership {
        volatile Distribution check;
        MeasuredOwner(Sql sql,ApplicationProperties settings){super(sql,Role.GATEWAY,settings,false);}
        @Override public void checkBatch() {
            long t=System.nanoTime();
            try{super.checkBatch();}
            finally{
                var d=check;
                if(d!=null)d.add(System.nanoTime()-t);
            }
        }
    }
    static void require(boolean b,String msg){if(!b)throw new AssertionError(msg);}
    static long heap(){return Runtime.getRuntime().totalMemory()-Runtime.getRuntime().freeMemory();}
    static RedisQuoteCacheWriter cache(RedisTemplate<String,Object> template,Executor workers,
                                      MarketDataMetricsFacade metrics,LiveGatewayOwnership gateway){
        var cache=new RedisQuoteCacheWriter(template,workers,metrics);
        ReflectionTestUtils.setField(cache,"gateway",gateway);
        return cache;
    }
    static void round(int number,int rate,int seconds,boolean warm,Pool pool,Sql sql,MeasuredOwner gateway,
                      RedisTemplate<String,Object> template) throws Exception {
        int count=rate*seconds,scopes=48;
        long base=number*100L;
        String id=(warm?"warm":"cold")+rate;
        var metrics=mock(MarketDataMetricsFacade.class,withSettings().stubOnly());
        var bad=new AtomicInteger();
        var stale=new AtomicInteger();
        var ok=new AtomicInteger();
        doAnswer(i->bad.incrementAndGet()).when(metrics).incrementRedisQuoteWriteFailures();
        doAnswer(i->stale.incrementAndGet()).when(metrics).incrementRedisQuoteStaleRejected();
        doAnswer(i->ok.incrementAndGet()).when(metrics).incrementRedisQuoteWrites();
        gateway.checkRegistration();
        var seed=cache(template,Runnable::run,metrics,gateway);
        for(int k=0;k<scopes;k++)seed.updateQuoteCache(quote(base+k,1));
        require(ok.getAndSet(0)==scopes,"seed");
        var queue=new Distribution(count);
        var commands=new Distribution(count);
        var complete=new Distribution(count);
        var offers=new Distribution(count);
        var poolCost=new Distribution(count);
        var pins=new Distribution(count);
        var checks=new Distribution(count);
        var reader=new Distribution(scopes);
        var latch=new CountDownLatch(count);
        var active=new AtomicInteger();
        var peak=new AtomicInteger();
        var skew=new Distribution(count);
        long memory=heap();
        try(var tasks=Executors.newVirtualThreadPerTaskExecutor()){
            Executor measured=command->{
                long t=System.nanoTime();
                peak.accumulateAndGet(active.incrementAndGet(),Math::max);
                tasks.execute(()->{
                    queue.add(System.nanoTime()-t);
                    COMMAND.set(commands);
                    try{command.run();}
                    finally{COMMAND.remove();complete.add(System.nanoTime()-t);active.decrementAndGet();latch.countDown();}
                });
            };
            var live=cache(template,measured,metrics,gateway);
            if(warm)for(int k=0;k<scopes;k++)require(live.getLatestQuote(base+k).isPresent(),"warm");
            pool.acquire=poolCost;
            gateway.check=checks;
            sql.guard=pins;
            long begin=System.nanoTime();
            System.out.println("RANGE "+id+" "+begin);
            for(int i=0;i<count;i++){
                var q=quote(base+i%scopes,i+2);
                long due=begin+(long)i*1_000_000_000/rate;
                for(long wait;(wait=due-System.nanoTime())>0;)LockSupport.parkNanos(wait);
                long t=System.nanoTime();
                skew.add(t-due);
                live.updateQuoteCache(q);
                offers.add(System.nanoTime()-t);
            }
            require(latch.await(30,TimeUnit.SECONDS),"delivery incomplete "+latch.getCount());
            long end=System.nanoTime();
            System.out.println("END "+id+" "+end);
            sql.guard=null;
            gateway.check=null;
            pool.acquire=null;
            var fresh=cache(template,Runnable::run,metrics,gateway);
            for(int k=0;k<scopes;k++){
                long token=base+k;
                var expected=quote(token,count+1-(count-1-k)%scopes);
                long t=System.nanoTime();
                var loaded=(warm?live:fresh).getLatestQuote(token).orElseThrow();
                reader.add(System.nanoTime()-t);
                for(var value:List.of(loaded,live.getLatestQuote(token).orElseThrow(),
                        fresh.getLatestQuote(token).orElseThrow())){
                    require(value.lastPrice().compareTo(expected.lastPrice())==0 &&
                        value.lastUpdated().equals(expected.lastUpdated()) &&
                        value.evidence().delivery().equals(expected.evidence().delivery()) &&
                        value.canonicalInstrumentId().equals(expected.canonicalInstrumentId()),"L1/L2 convergence");
                }
                live.updateQuoteCache(quote(token,1));
            }
            System.out.printf("CACHE %s %d %d %d %d %d %d %d %d %d %d%n",
                id,rate,count,checks.index.get(),pins.index.get(),ok.get(),stale.get()-scopes,bad.get(),
                peak.get(),end-begin,heap()-memory);
            require(count==checks.index.get() && count==pins.index.get() && count==poolCost.index.get()
                    && ok.get()+stale.get()==count+scopes && bad.get()==0,"counts");
            require(commands.index.get()==count,"commands");
            commands.show(id,"redis");queue.show(id,"queue");complete.show(id,"dispatchToReturn");offers.show(id,"L1");
            checks.show(id,"checkBatch");pins.show(id,"registration");poolCost.show(id,"connection");
            skew.show(id,"offerSkew");reader.show(id,"read");
        }
    }
    public static void main(String[] args)throws Exception{
        try(var redis=new org.testcontainers.containers.GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
            var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").setServerConfig("synchronous_commit","on")
                    .setServerConfig("full_page_writes","on").start();
            var pool=new Pool()){
            redis.start();
            pool.setDataSource(pg.getPostgresDatabase());
            var sql=new Sql(pool);
            for(String f:List.of("V45__live_gateway_ownership","V54__gateway_generation"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+f+".sql")));
            var conf=mock(ApplicationProperties.class);
            when(conf.provider()).thenReturn(mock(ApplicationProperties.Provider.class));
            var gateway=new MeasuredOwner(sql,conf);
            gateway.initialize();
            var id=sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
            require(Boolean.TRUE.equals(sql.queryForObject("select current_setting('fsync')='on' and "+
                "current_setting('full_page_writes')='on' and current_setting('synchronous_commit')='on'",Boolean.class)),"durability");
            var factory=new LettuceConnectionFactory(redis.getHost(),redis.getMappedPort(6379));
            factory.afterPropertiesSet();
            try{
                var template=new MeasuredTemplate(new com.marketdata.config.redis.RedisConfig().redisTemplate(factory,new JacksonConfig().objectMapper()));
                int number=1;
                for(int rate:new int[]{240,500,1000,1030})for(boolean warm:new boolean[]{false,true})
                    round(number++,rate,Integer.parseInt(args[0]),warm,pool,sql,gateway,template);
                var queued=new ArrayBlockingQueue<Runnable>(50);
                var writer=cache(template,queued::add,mock(MarketDataMetricsFacade.class),gateway);
                for(int i=0;i<48;i++)writer.updateQuoteCache(quote(5000+i,i+2));
                for(int i=0;i<24;i++)queued.remove().run();
                require(GatewayGenerationTest.fence(sql,id,gateway.generation())==1,"fence");
                while(!queued.isEmpty())queued.remove().run();
                var reader=cache(template,Runnable::run,mock(MarketDataMetricsFacade.class),gateway);
                for(int i=0;i<48;i++)require(reader.getLatestQuote(5000+i).isPresent()==(i<24),"stale Redis effect");
                require(!gateway.acceptsLiveWork(),"fenced");
                System.out.println("FENCED 48 24 24 "+writer.getAllL1Quotes().size());
            } finally {factory.destroy();}
        }
    }
}
