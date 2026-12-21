package com.marketdata.observation;

import java.util.*;
import java.nio.file.*;
import java.time.*;
import java.util.concurrent.locks.LockSupport;
import java.lang.management.ManagementFactory;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.springframework.jdbc.core.JdbcTemplate;
import com.marketdata.config.application.JacksonConfig;
import com.zaxxer.hikari.HikariDataSource;
import static com.marketdata.observation.ObservationStateTest.*;

public class RateProbe {
    static void waitUntil(long deadline){
        for(long left;(left=deadline-System.nanoTime())>0;)LockSupport.parkNanos(left);
    }
    public static void main(String[] args)throws Exception{
        try(var pg=EmbeddedPostgres.builder().start(); var pool=new HikariDataSource()){
            pool.setDataSource(pg.getPostgresDatabase());
            pool.setMaximumPoolSize(2);
            var sql=new JdbcTemplate(pool);
            sql.execute(Files.readString(Path.of("src/main/resources/db/migration/V51__typed_market_observations.sql")));
            var j=new ObservationJournal(sql,new JacksonConfig().objectMapper());
            var state=assigned();
            int i=0;
            while(i<100)state.accept(j,StateCost.make(++i));
            var meter=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
            long tid=Thread.currentThread().threadId();
            for(int rate:new int[]{100,250,500,1000,1030,1200}){
                long[] times=new long[rate];
                int ok=0,eligible=0,late=0;
                long start=System.nanoTime();
                long allocation=meter.getThreadAllocatedBytes(tid);
                for(int k=0;k<rate;k++){
                    waitUntil(start+k*1000000000L/rate);
                    long t=System.nanoTime();
                    var m=StateCost.make(++i);
                    var u=state.accept(j,m);
                    if(u.result()==TemporalMarketState.Result.APPLIED)ok++;
                    if(m.fields().containsKey(MarketObservation.Field.PRICE) &&
                       u.state().get(MarketObservation.Field.PRICE).eligibility(m.clocks().knownAt(),Duration.ofSeconds(1))
                              == TemporalMarketState.Eligibility.ELIGIBLE)eligible++;
                    long end=System.nanoTime();
                    times[k]=end-t;
                    if(end>start+1000000000L)late++;
                }
                long elapsed=System.nanoTime()-start;
                allocation=meter.getThreadAllocatedBytes(tid)-allocation;
                int rows=sql.queryForObject("SELECT count(*) FROM typed_market_observations",Integer.class);
                if(rows!=i || ok!=rate)throw new AssertionError();
                Arrays.sort(times);
                System.out.printf("PROBE target=%d offered=%d applied=%d persisted=%d priceEligible=%d rejected=0 pendingAfterDrain=0 pastDeadline=%d elapsedMs=%d allocBytes=%d usP50=%d usP95=%d usP99=%d%n",
                  rate,rate,ok,rows-i+rate,eligible,late,elapsed/1000000,allocation/rate,
                  times[rate/2-1]/1000,times[(int)Math.ceil(rate*.95)-1]/1000,times[(int)Math.ceil(rate*.99)-1]/1000);
            }
            long t=System.nanoTime();
            var recovered=new TemporalMarketState(1);
            recovered.restore(j,S,START.plusSeconds(i+1));
            if(!state.latest(S).equals(recovered.latest(S)))throw new AssertionError();
            System.out.printf("PROBE recoveredFrom=%d replayMs=%d relationBytes=%d%n",i,(System.nanoTime()-t)/1000000,
                sql.queryForObject("SELECT pg_total_relation_size('typed_market_observations')",Long.class));
            t=System.nanoTime();
            for(int k=0;k<100000;k++){state.retire(S);state.assign(S);state.apply(StateCost.make(k+1));}
            System.out.printf("PROBE retireAssignApply=100000 activeScopes=1 elapsedMs=%d%n",(System.nanoTime()-t)/1000000);
        }
    }
}
