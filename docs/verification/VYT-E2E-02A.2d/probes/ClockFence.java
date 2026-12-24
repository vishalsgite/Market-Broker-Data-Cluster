package com.marketdata.connectivity.ownership;

import com.marketdata.instrument.service.MasterOverlapTest;
import java.util.List;
import org.springframework.test.util.ReflectionTestUtils;
import static org.junit.jupiter.api.Assertions.*;

/** Expire all visible state and exercise the surviving canonical economic bound. */
public final class ClockFence {
    public static void main(String[] args) throws Exception {
        try (var f=new QuoteRecoveryTest.Lab()) {
            f.db.execute("UPDATE kite_master_activation SET requested_at='2025-06-12 04:23Z', mapped_at='2025-06-12 04:24Z', applied_at='2025-06-12 04:25Z'");
            f.dated=true;
            int token=QuoteRecoveryTest.TOKEN;
            f.write(f.at(1,2,184));
            assertEquals(102,f.get().lastPrice().intValueExact());
            QuoteAuthorityTest.revoke(f.db,f.owner);
            f.db.execute("UPDATE gateway_quote_head SET valid_until=clock_timestamp()-interval '1 s'");
            f.db.execute("UPDATE kite_quote_clock SET valid_until=clock_timestamp()-interval '1 s'");
            for (String key:List.of("mds:quote:token:"+token,"mds:quote:"+MasterOverlapTest.expected(1)))
                assertEquals(3L,f.template.delete(List.of(key,key+":ts",key+":authority")));
            var successor=GatewayGenerationTest.gateway(f.db);
            successor.initialize();
            var w=QuoteAuthorityTest.cache(f.template,Runnable::run,successor);
            ReflectionTestUtils.setField(w,"mapping",f.m.authority);
            w.updateQuoteCache(f.at(1,4,184));
            assertTrue(w.getLatestQuote(token).isEmpty());
            assertEquals(1L,successor.quoteOrder().outcomes().get(QuoteOrder.Outcome.STALE));
            w.updateQuoteCache(f.at(1,5,184));
            var q=w.getLatestQuote(token).orElseThrow();
            assertEquals(105,q.lastPrice().intValueExact());
            assertNull(q.prior());
            assertEquals(2500L,q.openInterest());
            assertEquals(500L,q.volume());
            System.out.println("D2 CLOCK evicted=6 expiredHead=true expiredClock=true rejected=99 price=105 oi=2500 vol=500 prior=null");
        }
    }
}
