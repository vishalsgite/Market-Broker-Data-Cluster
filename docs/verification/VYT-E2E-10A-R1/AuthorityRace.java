package com.marketdata.historical.archive;

import com.marketdata.candle.reconstruction.ReviewStore;
import com.marketdata.historical.model.*;
import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.*;
import static com.marketdata.historical.archive.ArchiveVintageTest.*;
import static com.marketdata.historical.archive.MarketReviewTest.*;
import static org.junit.jupiter.api.Assertions.*;

public class AuthorityRace {
    private HistoricalCandleRecord bar(int close) {
        return new HistoricalCandleRecord(TOKEN,START,START.plusSeconds(60),HistoricalInterval.MINUTE,
                BigDecimal.valueOf(100),BigDecimal.valueOf(110),BigDecimal.valueOf(90),BigDecimal.valueOf(close),
                1000,0L,"KITE");
    }
    @Test void competingDecisionsHaveOnePredecessorAndOneSuccessor() throws Exception {
        try (var rig=new Rig();var executor=Executors.newFixedThreadPool(2)) {
            rig.publisher.publishCandleOrThrow(bar(102),JOB,CHUNK);
            var db=rig.db;
            var root=db.queryForObject("SELECT logical_event_id FROM historical_archive_outbox",UUID.class);
            var gate=new CyclicBarrier(2);
            var results=new java.util.ArrayList<Future<Integer>>();
            for(int value:new int[]{105,106}) {
                assertThrows(IllegalStateException.class,()->rig.publisher.publishCandleOrThrow(bar(value),JOB,CHUNK));
                var conflict=db.queryForObject("SELECT max(conflict_id) FROM historical_archive_conflict",Long.class);
                var p=rig.proposal(root,root,conflict);
                var bad=new ReviewStore.Proposal(UUID.randomUUID(),p.purpose(),root,root,"mistimed-"+value,
                        p.source(),p.published(),p.received(),ID,TOKEN,START.plusSeconds(60),conflict,null,null,null);
                rig.store().propose(bad);
                rig.approve(bad,"APPROVE");
                assertThrows(IllegalStateException.class,()->rig.tx.execute(s->rig.store().apply(bad.id())));
                var reject=rig.proposal(root,root,conflict);
                rig.store().propose(reject);
                rig.approve(reject,"REJECT");
                assertThrows(org.springframework.dao.DataAccessException.class,
                        ()->rig.tx.execute(s->rig.store().apply(reject.id())));
                rig.store().propose(p);
                rig.approve(p,"APPROVE");
                results.add(executor.submit(()->{
                    gate.await(30,TimeUnit.SECONDS);
                    try {
                        var result=rig.tx.execute(s->rig.store().apply(p.id()));
                        assertEquals(value,result.at("/bar/close").asInt());
                        return value;
                    } catch(IllegalStateException e) {
                        assertEquals("Ineligible, conflicting or superseded review",e.getMessage());
                        return 0;
                    }
                }));
            }
            int sum=0;
            for(var result:results) sum+=result.get(30,TimeUnit.SECONDS);
            assertTrue(sum==105 || sum==106);
            assertEquals(1,db.queryForObject("SELECT count(*) FROM market_revision",Integer.class));
            assertEquals(1,db.queryForObject("SELECT count(*) FROM market_notice",Integer.class));
            assertEquals(sum,rig.store().asOf(root,java.time.Instant.now()).at("/bar/close").asInt());
        }
    }
}
