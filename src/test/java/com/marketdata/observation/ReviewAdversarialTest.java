package com.marketdata.observation;

import com.marketdata.observation.MarketObservation.*;
import com.marketdata.observation.TemporalMarketState.*;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.ingestion.parser.KiteObservationTest;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;

import java.nio.file.*;
import java.time.*;
import java.util.*;

import static com.marketdata.observation.MarketObservation.Field.*;
import static com.marketdata.observation.MarketObservation.Kind.*;
import static com.marketdata.observation.ObservationStateTest.*;
import static org.junit.jupiter.api.Assertions.*;

import static com.marketdata.observation.ReviewStateTest.*;
import static com.marketdata.observation.TemporalMarketState.Decision.*;

class ReviewAdversarialTest {
    @Test
    void cutoffBudgetAndIndependentClockFloors() {
        var state=assigned();
        var initial=msg(10,LAST_PRICE,Map.of(PRICE,v(100)));
        var first=state.apply(initial);
        var at=initial.clocks().knownAt();
        assertFalse(first.contributesPrice(at,null));
        assertFalse(first.contributesPrice(at.minusNanos(1),Duration.ofSeconds(1)));
        assertTrue(first.contributesPrice(at,Duration.ofSeconds(1)));
        assertFalse(first.contributesPrice(at.plusSeconds(1),Duration.ofSeconds(1)));
        for(int i=11;i<=15;i++){
            var event=msg(S,i,-1,LAST_PRICE,Map.of(PRICE,v(200)),null);
            var src=START.plusSeconds(i);
            var x=new MarketObservation(S,event.delivery(),event.kind(),event.shape(),
                    new Clocks(src,src,null,i==11?src:i==15?START:null,START),event.fields(),null);
            var u=state.apply(x);
            assertFalse(u.contributesPrice(src,Duration.ofSeconds(10)));
            assertEquals(i==11?APPLIED:i==15?LATE:UNKNOWN_AUTHORITY,u.decision(PRICE));
        }
        assertEquals(LATE,state.apply(msg(S,16,9,LAST_PRICE,Map.of(PRICE,v(80)),null)).decision(PRICE));
        assertEquals(APPLIED,state.apply(msg(S,17,10,LAST_PRICE,Map.of(PRICE,v(80)),null)).decision(PRICE));
        assertEquals(FUTURE,state.apply(msg(S,18,19,LAST_PRICE,Map.of(PRICE,v(81)),null)).decision(PRICE));
    }

    @Test
    void partialRejectionAndBookConsistency(){
        var s=assigned();
        s.apply(timeline().getFirst());
        var update=s.apply(msg(2,FULL,Map.of(PRICE,v(125),VOLUME,v(100),OI,v(0),BIDS,book(126),ASKS,book(125))));
        assertEquals(REJECTED_GROUP,update.decision(PRICE));
        assertEquals(VOLUME_DECREASE,update.decision(VOLUME));
        assertEquals(INVALID,update.decision(BIDS));
        assertEquals(APPLIED,update.decision(OI));
        var ranks=new Side(List.of(book(100).levels().getFirst(),book(101).levels().getFirst()));
        assertEquals(INVALID,s.apply(msg(3,DEPTH,Map.of(BIDS,ranks))).decision(BIDS));
        assertEquals(MISSING,s.apply(msg(4,DEPTH,Map.of(ASKS,book(131)))).decision(BIDS));
        assertTrue(s.latest(S).get(BIDS).carriedBy(s.latest(S).get(ASKS).origin()));
        var next=s.apply(msg(5,FULL,Map.of(PRICE,v(130),OI,v(-1),SETTLEMENT,v(110))));
        assertEquals(APPLIED,next.decision(PRICE));
        assertEquals(INVALID,next.decision(OI));
        assertEquals(v(0),next.state().get(OI).value());
        assertEquals(v(110),next.state().get(SETTLEMENT).value());
    }

    @Test
    void seededScalarOracle() {
        // Independent integer model. The only coupled fields generated here are revisions of one cell.
        long seed=8371182;
        Random random=new Random(seed);
        int[] floors={-1,-1}, values={0,0}, origins={0,0};
        Field[] fields={PRICE,OI};
        var s=assigned();
        int late=0,duplicates=0,revisions=0,unknown=0;
        for(int i=1;i<=12000;i++){
            int op=random.nextInt(6);
            boolean revision=op==5 && origins[1]!=0;
            int source=random.nextInt(4)==0?-1:Math.max(0,i-random.nextInt(12));
            if(source<0)unknown++;
            Delivery target=revision?new Delivery(S.provider(),GEN,origins[1],0,0):null;
            if(revision)revisions++;
            var map=new EnumMap<Field,Value>(Field.class);
            boolean changed=false;
            for(int k=0;k<2;k++){
                if(k==0 && (op==1 || op==5) || k==1 && op==0)continue;
                int amount=random.nextInt(20)+(k==0?1:0);
                map.put(fields[k],v(amount));
                if(!revision && source>=0 && source<floors[k]){late++;continue;}
                values[k]=amount;
                origins[k]=i;
                floors[k]=Math.max(floors[k],source);
                changed=true;
            }
            var kind=revision?CORRECTION:map.size()==2?FULL:map.containsKey(OI)?OI_ONLY:LAST_PRICE;
            var event=msg(S,i,source,kind,map,target);
            var result=s.apply(event);
            assertEquals(changed?Result.APPLIED:Result.LATE,result.result(),"seed "+seed+" step "+i);
            if(changed && i%3==0){
                assertEquals(Result.REDELIVERY,s.apply(event).result());
                duplicates++;
            }
            for(int k=0;k<2;k++)if(origins[k]>0){
                var cell=s.latest(S).get(fields[k]);
                assertEquals(v(values[k]),cell.value());
                assertEquals(origins[k],cell.origin().delivery().frame());
                assertEquals(floors[k]<0?null:START.plusSeconds(floors[k]),cell.exchangeFloor());
            }
        }
        System.out.printf("PROBE oracle seed=%d steps=12000 lateFields=%d clockless=%d corrections=%d retries=%d%n",
                seed,late,unknown,revisions,duplicates);
    }

    @Test
    void restartFenceAndKnownAtNanoseconds() throws Exception {
        try(var db=EmbeddedPostgres.builder().start()){
            var sql=new JdbcTemplate(db.getPostgresDatabase());
            migrate(sql,51);
            try(var ctx=context(sql)){
                var j=ctx.getBean(ObservationJournal.class);
                var live=assigned();
                var stale=assigned();
                var a=timed(1,10,1,100);
                var b=timed(2,10,2,200);
                var c=timed(3,10,2,300);
                var cut=START.plusSeconds(10);
                live.accept(j,a);
                assertThrows(IllegalStateException.class,()->stale.accept(j,b));
                live.accept(j,b);
                assertTrue(j.append(c)); // crash before projection
                assertThrows(IllegalStateException.class,()->live.accept(j,timed(4,11,0,400)));
                assertTrue(j.asOf(S,cut).isEmpty());
                var partial=new TemporalMarketState(1);
                partial.restore(j,S,cut.plusNanos(1));
                assertEquals(v(100),partial.latest(S).get(OI).value());
                assertThrows(IllegalStateException.class,()->partial.accept(j,c));
                var restart=new TemporalMarketState(1);
                restart.restore(j,S,cut.plusNanos(2));
                assertEquals(v(300),restart.latest(S).get(OI).value());
                assertEquals(Result.REDELIVERY,restart.accept(j,a).result());
                assertThrows(IllegalStateException.class,()->restart.accept(j,timed(1,10,1,999)));
                var wrong=msg(S,11,11,CORRECTION,Map.of(OI,v(1)),a.delivery());
                assertEquals(Result.REVISION_MISMATCH,restart.accept(j,wrong).result());
                var withdrawal=msg(S,12,12,WITHDRAWAL,Map.of(OI,new Missing(Presence.WITHDRAWN,"removed")),c.delivery());
                restart.accept(j,withdrawal);
                assertEquals(Presence.WITHDRAWN,j.asOf(S,withdrawal.clocks().knownAt()).get(OI).value().presence());
                restart.accept(j,timed(13,14,0,0));
                assertEquals(restart.latest(S),j.asOf(S,START.plusSeconds(14)));
                var tx=new org.springframework.transaction.support.TransactionTemplate(ctx.getBean(DataSourceTransactionManager.class));
                tx.executeWithoutResult(t->{j.append(timed(14,15,0,66));t.setRollbackOnly();});
                assertEquals(restart.latest(S),j.asOf(S,START.plusSeconds(16)));
                var competing=new TemporalMarketState(1);
                competing.restore(j,S,START.plusSeconds(16));
                var gate=new java.util.concurrent.CyclicBarrier(2);
                try(var workers=java.util.concurrent.Executors.newFixedThreadPool(2)){
                    var results=new ArrayList<java.util.concurrent.Future<Boolean>>();
                    for(var writer:List.of(restart,competing)){
                        results.add(workers.submit(()->{
                            gate.await(10,java.util.concurrent.TimeUnit.SECONDS);
                            try{
                                writer.accept(j,timed(writer==restart?16:17,18,0,55));
                                return true;
                            }catch(IllegalStateException staleWriter){return false;}
                        }));
                    }
                    assertNotEquals(results.getFirst().get(),results.getLast().get());
                    assertEquals(v(55),j.asOf(S,START.plusSeconds(18)).get(OI).value());
                }
                System.out.println("PROBE journal tied=300 first=100 staleWriter=blocked rollback=0");
            }
        }
    }

    @Test
    void strandedProjectionRecoveryAndConflict() throws Exception {
        try(var db=EmbeddedPostgres.builder().start()){
            var sql=new JdbcTemplate(db.getPostgresDatabase());
            legacy(sql);
            migrate(sql,50);
            var row=new DefaultPersistenceEntityMapper().toTickEntity(KiteObservationTest.tick(KiteObservationTest.frame(32)));
            assertEquals(1,repository(sql).batchInsertTicks(List.of(row)));
            sql.execute("ALTER TABLE market_tick_deliveries RENAME TO previous_registry");
            assertThrows(IllegalStateException.class,()->repository(sql).batchInsertTicks(List.of(row)));
            sql.execute("ALTER VIEW market_tick_observations RENAME TO previous_view");
            sql.execute("ALTER INDEX delivery_token_window RENAME TO previous_token_window");
            sql.execute("ALTER INDEX delivery_archive_window RENAME TO previous_archive_window");
            migrate(sql,50);
            assertEquals(0,sql.queryForObject("SELECT count(*) FROM market_tick_observations",Integer.class));
            migrate(sql,52);
            migrate(sql,52);
            assertEquals(1,sql.queryForObject("SELECT count(*) FROM market_tick_observations",Integer.class));
            assertEquals(0,sql.queryForObject("SELECT count(*) FROM (TABLE previous_registry EXCEPT TABLE market_tick_deliveries) x",Integer.class));
            var t=KiteObservationTest.RECEIPT;
            var one=KiteObservationTest.frame(8);
            var mapper=new DefaultPersistenceEntityMapper();
            var repo=repository(sql);
            for(int i=0;i<3;i++)repo.batchInsertTicks(List.of(mapper.toTickEntity(KiteObservationTest.event(one,t.plusNanos(i)).tick())));
            assertEquals(1,repo.streamTicksByTimeRange(t,t.plusNanos(1),x->assertEquals(t,x.time())));
            assertEquals(1,repo.findTicksByTokenAndTimeRange(257,t,t,100).size());
            assertEquals(2,repo.replay(257,t,t.plusNanos(1),x->{}));
            sql.execute("UPDATE market_ticks SET last_price=last_price+1");
            assertThrows(org.springframework.dao.DataAccessException.class,()->migrate(sql,52));
            System.out.println("PROBE V52 stranded=1 restored=1 equivalent=1 conflict=blocked partial=blocked");
        }
    }
}
