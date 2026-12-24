package com.marketdata.connectivity.ownership;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.connectivity.ownership.QuoteOrder.Capability;
import com.marketdata.connectivity.ownership.QuoteOrder.Outcome;
import com.marketdata.observation.Delivery;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static com.marketdata.connectivity.ownership.QuoteOrderingTest.*;
import static org.junit.jupiter.api.Assertions.*;

class QuoteTransitionTest {
    // A controlled destination. No database authority is inferred from a model decision.
    private static final class Destination {
        final QuoteOrder queue=new QuoteOrder(3);
        QuoteSnapshot latest;
        Outcome submit(QuoteSnapshot input,Outcome fault) {
            var actual=new AtomicReference<Outcome>();
            queue.submitPublication(input,Runnable::run,(q,gap)->{
                Outcome result;
                if (gap!=null && !gap.repairs(q,Capability.DERIVATIVE,true)) result=Outcome.UNRESOLVED_PREDECESSOR;
                else if (fault!=null) result=fault;
                else if (latest!=null && latest.evidence().delivery().equals(q.evidence().delivery()))
                    result=Outcome.DUPLICATE;
                else if (latest!=null && q.lastUpdated().isBefore(latest.lastUpdated())) result=Outcome.STALE;
                else {
                    latest=gap!=null || latest==null || !latest.evidence().masterVersion().equals(q.evidence().masterVersion())
                            || !latest.evidence().delivery().generation().equals(q.evidence().delivery().generation())
                            ? q : q.advance(latest);
                    result=Outcome.COMMITTED;
                }
                actual.set(result);
                return result;
            }, ignored->{});
            return actual.get();
        }
    }

    @Test void mixedObligations() throws Exception {
        Random random=new Random(230031);
        var hash=MessageDigest.getInstance("SHA-256");
        var counts=new EnumMap<Outcome,Integer>(Outcome.class);
        int checks=0;
        for(int series=1;series<=400;series++) {
            int token=50000+series;
            var destination=new Destination();
            var oracle=new Serial();
            QuoteSnapshot first=null, last=null;
            UUID version=MASTER, generation=SOURCE;
            String id=canonical(token);
            boolean uncertain=false;
            for(int i=1;i<=30;i++) {
                int mode=switch(i) {
                    case 1,2,6,10,15,19,20,23,25,26,27,30 -> 184;
                    case 3,7,11,16,28 -> 8;
                    case 4,8,12,17 -> 44;
                    default -> new int[]{8,44,184}[random.nextInt(3)];
                };
                var fault=switch(i) {
                    case 2 -> Outcome.MAPPING_UNAVAILABLE;
                    case 6 -> Outcome.INDETERMINATE;
                    case 10 -> Outcome.DEPENDENCY_UNAVAILABLE;
                    case 15 -> Outcome.RETRYABLE;
                    case 19,20,26 -> Outcome.IDENTITY_CONFLICT;
                    default -> (Outcome)null;
                };
                if (i==23) { version=new UUID(122,series); id=canonical(token+10000); }
                if (i==25) { version=MASTER; id=canonical(token); }
                if (i==27) generation=Delivery.generationInProcess();
                int step=i+50;
                Long volume=mode==8?null:Long.valueOf(random.nextInt(4)==0?0:100L*i);
                Long oi=mode==184?Long.valueOf(random.nextInt(4)==0?0:500L*i):null;
                var capture=new Delivery("KITE",generation,(step/2)*9L,step%2,0);
                var q=variant(expected(token,step,mode),capture,receipt(step/2+60+(i>=23?1:0)+(i>=27?1:0)),
                        version,id,"NFO","NFO-OPT",volume,oi);
                if(i==1) first=q;
                if(i==21) q=new QuoteSnapshot(token,q.lastPrice(),null,null,null,px(105),null,
                        null,null,q.lastUpdated(),id,q.evidence(),null);
                Outcome expected;
                if(i==29) {q=first; expected=Outcome.STALE;}
                else if(i==24) {q=last;expected=Outcome.DUPLICATE;}
                else if(uncertain && (mode!=184 || i==21)) expected=Outcome.UNRESOLVED_PREDECESSOR;
                else if(fault!=null) {uncertain=true;expected=fault;}
                else {
                    if(uncertain || i==23 || i==25 || i==27) oracle=new Serial();
                    uncertain=false;
                    oracle.add(q);
                    last=q;
                    expected=Outcome.COMMITTED;
                }
                Outcome observed=destination.submit(q,fault);
                String context=series+"/"+i;
                assertEquals(expected,observed,context);
                assertEquals(!uncertain,destination.queue.readable(token),context);
                assertEquals(oracle.latest,destination.latest,context);
                assertEquals(0,destination.queue.outstanding());
                counts.merge(observed,1,Integer::sum);
                hash.update((context+"|"+mode+"|"+volume+"|"+oi+"|"+observed+"|"+uncertain+"\n")
                        .getBytes(StandardCharsets.US_ASCII));
                checks++;
            }
        }
        assertEquals(12000,checks);
        System.out.printf("R23 ORACLE 230031,%d,%s%n",checks,HexFormat.of().formatHex(hash.digest()));
        counts.forEach((k,v)->System.out.printf("R23 TRANSITION %s,%d%n",k,v));
    }
}
