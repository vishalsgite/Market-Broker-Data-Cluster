package com.marketdata.observation;
import java.lang.management.ManagementFactory;
import java.util.*;
import static com.marketdata.observation.ObservationStateTest.*;
import static com.marketdata.observation.MarketObservation.Field.*;
import static com.marketdata.observation.MarketObservation.Kind.*;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import com.marketdata.config.application.JacksonConfig;
import org.springframework.jdbc.core.JdbcTemplate;
import java.nio.file.*;

public class StateCost {
    static volatile Object sink;
    static MarketObservation make(int n){
        return switch(n%4){
            case 0 -> msg(n,FULL,Map.of(PRICE,v(125),VOLUME,v(n),OI,v(n),BIDS,book(124),ASKS,book(126)));
            case 1 -> msg(n,OI_ONLY,Map.of(OI,v(n)));
            case 2 -> msg(n,LAST_PRICE,Map.of(PRICE,v(126)));
            default -> msg(n,QUOTE,Map.of(PRICE,v(127),VOLUME,v(n)));
        };
    }
    public static void main(String[] args)throws Exception{
        var meter=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        long tid=Thread.currentThread().threadId();
        for(int phase=0;phase<2;phase++){
            var state=assigned();
            var timings=new long[200];long allocated=0;int offered=0;
            for(int i=-100;i<200;i++){
                long start=meter.getThreadAllocatedBytes(tid), t=System.nanoTime();
                for(int j=0;j<100;j++){
                    var event=make(++offered);
                    if(phase==0)sink=event;
                    else{
                        var result=state.apply(event);
                        if(result.result()!=TemporalMarketState.Result.APPLIED)throw new AssertionError();
                        sink=result;
                    }
                }
                if(i>=0){timings[i]=(System.nanoTime()-t)/100;allocated+=meter.getThreadAllocatedBytes(tid)-start;}
            }
            Arrays.sort(timings);
            System.out.printf("PROBE phase=%d offered=%d measured=20000 p50=%d p95=%d p99=%d allocation=%d%n",phase,offered,timings[99],timings[189],timings[197],allocated/20000);
        }
        try(var pg=EmbeddedPostgres.builder().start()){
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            sql.execute(Files.readString(Path.of("src/main/resources/db/migration/V51__typed_market_observations.sql")));
            var j=new ObservationJournal(sql,new JacksonConfig().objectMapper());
            var s=assigned();
            for(int i=1;i<=20;i++)s.accept(j,make(i));
            long t=System.nanoTime();
            for(int i=21;i<=120;i++)if(s.accept(j,make(i)).result()!=TemporalMarketState.Result.APPLIED)throw new AssertionError();
            long stored=System.nanoTime();
            for(int i=21;i<=120;i++)if(s.accept(j,make(i)).result()!=TemporalMarketState.Result.REDELIVERY)throw new AssertionError();
            long duplicate=System.nanoTime();
            for(int i=0;i<5;i++)if(!j.asOf(S,START.plusSeconds(121)).equals(s.latest(S)))throw new AssertionError();
            long replayed=System.nanoTime();
            System.out.printf("PROBE typed100 insertMs=%.2f duplicateMs=%.2f replay5x120Ms=%.2f %s%n",(stored-t)/1e6,(duplicate-stored)/1e6,(replayed-duplicate)/1e6,sql.queryForMap("select count(*) rows,avg(pg_column_size(t)) bytes from typed_market_observations t"));
        }
    }
}
