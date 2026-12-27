"""Derive an additional market-day interruption case in a new scratch directory."""
from pathlib import Path
import sys
source = Path("src/test/java/com/marketdata/MarketDayIT.java")
day = source.read_text("utf-8")
out = Path(sys.argv[1]).resolve()
assert out.is_dir() and out != source.parent.resolve()

def change(old, new):
    global day
    if day.count(old)!=1:
        raise ValueError(old)
    day = day.replace(old, new)

change('import com.marketdata.dhan.DhanGateway;', """import com.marketdata.dhan.DhanGateway;
import com.marketdata.dhan.DhanStore;
import com.marketdata.subscription.model.*;
import com.marketdata.subscription.service.SubscriptionService;
import com.marketdata.instrument.resolver.InstrumentResolver;""")
change('HybridGatewayTest.provisionBrokers(registry,1800);',"""registry.add("marketdata.provider.dhan.pro.publish-delay-ms",()->"3600000");
        registry.add("marketdata.provider.kite.max-websocket-connections",()->"1");
        HybridGatewayTest.provisionBrokers(registry,1800);""")
change('expected.put("D/11/LAST_PRICE/25000",2);','expected.put("D/11/LAST_PRICE/25000",3);')
change('expected.put("D/21/FULL/112.5",1);',"""expected.put("D/21/FULL/112.5",1);
        expected.put("D/21/FULL/101.75",1);""")
change("""        for(int i=0;i<6;i++){
            subscriptions.upsert(dispatched(mappings,i,id));
        }""","""        var store=app.getBean(DhanStore.class);
        var api=app.getBean(SubscriptionService.class);
        var master=app.getBean(InstrumentResolver.class);
        var targets=new LinkedHashSet<SubscriptionTarget>();
        for(int token:TOKENS)
            targets.add(SubscriptionTarget.fromInstrument(master.resolveByToken(token).orElseThrow(),
                    SubscriptionMode.FULL,SubscriptionPriority.MANUAL_AD_HOC,"test",null));
        api.subscribeManual(targets);
        for(int token:TOKENS) {
            var row=subscriptions.findByToken(token).orElseThrow();
            assertEquals(SubscriptionStatus.DISPATCHED,row.status());
            assertEquals(SubscriptionMode.FULL,row.currentMode());
            assertEquals(id,row.allocatedConnectionId());
        }
        await().atMost(TIMEOUT).until(()->peers.kite.getLast().messages().stream().anyMatch(m->m.contains("full")));
        System.out.println("DAY10 dispatched=6 mode=FULL");""")
change("        counts(db,6,8);","""        String pending="SELECT count(*) FROM dhan_acquisition WHERE topic IS NOT NULL AND acknowledged_at IS NULL";
        await().atMost(TIMEOUT).until(()->db.queryForObject(pending,Integer.class)==8);
        counts(db,6,0);""")
change("        sessions.restart();","""        assertEquals(8,db.queryForObject(pending,Integer.class));
        store.publish();
        counts(db,6,8);
        System.out.println("DAY10 published after change in volume authority=8");
        sessions.restart();""")
change("        sessions.issue(2);","""        var before=peers.dhan.getLast();
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(gateway,"requestMaster");
        await().atMost(TIMEOUT).until(()->peers.dhan.getLast()!=before && gateway.canConnect()
                && !peers.dhan.getLast().messages().isEmpty());
        var renewed=peers.dhan.getLast();
        renewed.binary(dhan(2,16,0,11).putFloat(25000).putInt(now()).array());
        renewed.binary(full(2,21,now(),101.75f).array());
        await().atMost(TIMEOUT).until(()->db.queryForObject(pending,Integer.class)==2);
        assertEquals(2,db.queryForObject("SELECT count(DISTINCT master) FROM dhan_acquisition WHERE topic IS NOT NULL",Integer.class));
        assertTrue(client.isUsable(1));
        System.out.println("DAY10 renewed master while Kite active G1 pending=2");
        sessions.issue(2);""")
change("peers.dhan.size()>=2","peers.dhan.getLast()!=renewed")
change("        counts(db,12,10);","""        await().atMost(TIMEOUT).until(()->db.queryForObject(pending,Integer.class)==4);
        store.publish();
        counts(db,12,12);""")
change('Map.of("1",8,"2",2)','Map.of("1",10,"2",2)')
change("counts(db,18,10);","counts(db,18,12);")
change("assertEquals(28,ids.size());","assertEquals(30,ids.size());")
change("PASS unique=28","PASS unique=30")
with (out/"MarketDayIT.java").open("x",encoding="utf-8") as f:
    f.write(day)
