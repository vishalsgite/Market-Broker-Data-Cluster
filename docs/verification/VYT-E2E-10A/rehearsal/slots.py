"""Add a 375-slot market schedule to the interruption rehearsal in a disposable folder."""
from pathlib import Path
import subprocess, sys
out=Path(sys.argv[1]).resolve()
subprocess.run([sys.executable,str(Path(__file__).with_name("boundary.py")),str(out)],check=True)
file=out/"MarketDayIT.java"
day=file.read_text("utf-8")

def change(before, after):
    global day
    if day.count(before)!=1:
        raise ValueError(before)
    day=day.replace(before,after)

change('        System.out.println("DAY10 manifest "+expected);',"""        // The volume counter binds a virtual minute to each source. Real clocks remain live.
        for (int minute=1;minute<=375;minute++) {
            int volume=1000000+45*minute;
            expected.put("K/1026/100.25/"+volume,1);
            expected.put("D/21/FULL/100.5/"+volume,1);
        }
        System.out.println("DAY10 manifest keys="+expected.size());""")
change('        counts(db,18,12);',"""        counts(db,18,12);
        var kitePeer=peers.kite.getLast();
        var dhanPeer=peers.dhan.getLast();
        assertTrue(client.isUsable(2));
        assertTrue(dhanAuth.current().filter(a->a.generation()==2 && gateway.authorized(a)).isPresent());
        var opening=LocalTime.of(9,15);
        int quantity=1000000;
        int i=0;
        for (var slot=opening;slot.isBefore(LocalTime.of(15,30));slot=slot.plusMinutes(1)) {
            int tickTime=now();
            quantity+=45;
            // Extract the 4th packet of the six-member synthetic Kite basket, with the length prefix.
            var packet=java.nio.ByteBuffer.allocate(188).putShort((short)1)
                    .put(kite(tickTime),256,186).putInt(20,quantity);
            assertEquals(1026,packet.getInt(4));
            var second=full(2,21,tickTime,100.5f).putInt(22,quantity);
            kitePeer.binary(packet.array());
            dhanPeer.binary(second.array());
            i++;
            if (i%75==0) {
                int sent=i;
                await().atMost(TIMEOUT).until(()->db.queryForObject(pending,Integer.class)==sent);
                counts(db,18+sent,12);
                System.out.printf("DAY10 through %s accepted per feed=%d%n",slot,sent);
            }
        }
        assertEquals(375,i);
        store.publish();
        counts(db,393,387);
        assertEquals(0,db.queryForObject(pending,Integer.class));
        await().atMost(TIMEOUT).until(()->cache.getLatestQuote(1026)
                .filter(q->Long.valueOf(1016875L).equals(q.volume())).isPresent());
        var finalView=authority.current(1026,k).at("/decision/selection/selected");
        assertEquals(1016875L,finalView.at("/VOLUME/fields/VOLUME/number").longValue());
        assertEquals(100.25,finalView.at("/PRICE/fields/PRICE/number").asDouble());
        assertEquals("KITE",finalView.at("/PRICE/source").asText());
        assertEquals("DHAN",finalView.at("/OI/source").asText());
        assertEquals(5000000L,finalView.at("/OI/fields/OI/number").longValue());""")
change('                    observed.merge(key,1,Integer::sum);',"""                    var count=record.topic().startsWith("fixture.")
                            ? e.at("/observations/0/fields/VOLUME/number")
                            : e.at("/payload/totalVolume");
                    if (count.isNumber() && count.longValue()>1000000) {
                        assertEquals(5000000L,(record.topic().startsWith("fixture.")
                                ? e.at("/observations/0/fields/OI/number")
                                : e.at("/payload/openInterest")).longValue());
                        key+="/"+count.longValue();
                    }
                    observed.merge(key,1,Integer::sum);""")
change('System.out.println("DAY10 observed "+observed);','System.out.println("DAY10 observed keys="+observed.size());')
change('assertEquals(30,ids.size());','assertEquals(780,ids.size());')
change('PASS unique=30','PASS unique=780')
file.write_text(day,encoding="utf-8")
