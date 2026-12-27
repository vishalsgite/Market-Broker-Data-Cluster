package com.marketdata.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.io.ByteArrayOutputStream;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** Opt in with -Dtest=DhanLoopbackIT. A finite correctness workload, no live endpoints. */
class DhanLoopbackIT {
    @TempDir Path receipts;

    private record Planned(String symbol, int security, int quarters, boolean full, byte[] raw) {}
    private record Group(DhanRig.Feed feed, byte[] payload, List<String> ids) {}

    @Test void reconcile() throws Exception {
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
        broker.afterPropertiesSet();
        try (var pg=EmbeddedPostgres.builder().start();
             var rig=new DhanRig(pg,receipts,broker);
             var reader=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                     "isolation.level","read_committed","enable.auto.commit",false),
                     new StringDeserializer(),new StringDeserializer())) {
            var part=new TopicPartition(TOPIC,0);
            reader.assign(List.of(part));
            reader.seek(part,0);
            // All inputs are independent of the SQL and Kafka outputs. The reconnect
            // between windows reuses frame numbers from one with a new source UUID.
            int windows=Integer.getInteger("qualification.windows",9);
            for(int rate:new int[]{240,300,500,700,1000,1030,1000,300,500}) {
                if (windows--==0) break;
                int seconds=Integer.getInteger("qualification.seconds",60);
                boolean hot=rate==1000 && baseline;
                boolean soak=rate==300 && baseline;
                boolean burst=rate==500 && baseline;
                if (soak) seconds*=2;
                if (burst) seconds=Math.min(seconds,15);
                if (rate==1030) baseline=true;
                long startOffset=reader.position(part);
                run(rig,reader,rate,seconds,hot,soak,burst);
                assertEquals(reader.position(part),reader.endOffsets(List.of(part)).get(part).longValue());
                assertTrue(reader.position(part)>startOffset);
            }
        } finally { broker.destroy(); }
    }
    private boolean baseline;

    private void run(DhanRig rig, KafkaConsumer<String,String> reader, int rate, int seconds,
                     boolean hot, boolean soak, boolean burst) throws Exception {
        try (var a=rig.new Feed(0,"ROOT-FUT","ROOT-CALL","ROOT-PUT");
             var b=rig.new Feed(1,"STOCK","SPOT","VIX");
             var workers=Executors.newVirtualThreadPerTaskExecutor()) {
            int[] security={21,31,32,11,11,12};
            int[] segment={2,2,2,1,0,0};
            String[] symbols={"ROOT-FUT","ROOT-CALL","ROOT-PUT","STOCK","SPOT","VIX"};
            var plan=new LinkedHashMap<String,Planned>();
            var groups=new ArrayList<Group>();
            long[] positions=new long[2];
            for (int tick=0;tick<10*seconds;tick++) {
                int lane=hot?0:tick%2;
                var feed=lane==0?a:b;
                int n=rate/10+(burst && tick==0?250:0);
                long frame=++positions[lane];
                var ids=new ArrayList<String>();
                var payload=new ByteArrayOutputStream();
                for (int i=0;i<n;i++) {
                    int k=hot?0:lane*3+Math.floorMod(tick+(lane==0?i:-i),3);
                    int q=400+plan.size()%15;
                    boolean full=k==0 && (burst || i%4==0);
                    byte[] raw=full ? prices(8,21).putFloat(8,q/4f).array()
                            :packet(2,16,segment[k],security[k]).putFloat(q/4f).putInt(TRADE).array();
                    String id="v1:DHAN:"+feed.source+":"+frame+":"+i+":0";
                    assertNull(plan.put(id,new Planned(symbols[k],security[k],q,full,raw)));
                    ids.add(id);
                    payload.writeBytes(raw);
                }
                groups.add(new Group(feed,payload.toByteArray(),ids));
            }

            var sent=new ConcurrentHashMap<String,Long>();
            var outstanding=new AtomicInteger();
            var peak=new AtomicInteger();
            var cpu=(com.sun.management.OperatingSystemMXBean)ManagementFactory.getOperatingSystemMXBean();
            long cpuBefore=cpu.getProcessCpuTime();
            long start=System.nanoTime();
            long deadline=start+seconds*1_000_000_000L;
            var checkpoint=workers.submit(() -> {
                if (soak) {
                    Thread.sleep(seconds*500L);
                    rig.db.execute("CHECKPOINT");
                }
                return true;
            });
            var sender=workers.submit(() -> {
                int slot=0,within=0;
                for (var group:groups) {
                    long due=start+slot++*100_000_000L;
                    while (System.nanoTime()<due) LockSupport.parkNanos(Math.max(0,due-System.nanoTime()));
                    long began=System.nanoTime();
                    for (String id:group.ids) sent.put(id,began);
                    peak.accumulateAndGet(outstanding.addAndGet(group.ids.size()),Math::max);
                    group.feed.peer.binary(group.payload);
                    if (System.nanoTime()<=deadline) within+=group.ids.size();
                }
                return within;
            });
            var done = new java.util.concurrent.atomic.AtomicBoolean();
            var publisher=workers.submit(() -> {
                if (burst) Thread.sleep(2500); // hold outbox drain during opening
                while (!done.get()) {
                    rig.store.publish();
                    Thread.sleep(100);
                }
                return true;
            });
            long[] delay=new long[plan.size()];
            int within=0,count=0;
            var seen=new HashSet<String>();
            long maxHeap=0;
            try {
                while (count<plan.size()) {
                    if (sender.isDone()) sender.get();
                    if (publisher.isDone()) publisher.get();
                    if (System.nanoTime()>deadline+TimeUnit.MINUTES.toNanos(20))
                        fail("pending after bounded drain "+(plan.size()-count));
                    var records=reader.poll(Duration.ofMillis(250));
                    long read=System.nanoTime();
                    maxHeap=Math.max(maxHeap,ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
                    for (var event:records) {
                        var doc=JSON.readTree(event.value());
                        String key=doc.path("delivery").asText();
                        var p=plan.get(key);
                        assertNotNull(p,key);
                        assertTrue(seen.add(key),key);
                        var canonical=rig.roster.symbols.get(p.symbol).canonical().toString();
                        assertEquals(canonical,event.key());
                        verify(doc,p,canonical);
                        delay[count++]=(read-sent.get(key))/1000;
                        outstanding.decrementAndGet();
                        if (read<=deadline) within++;
                    }
                }
            } finally {
                done.set(true);
                publisher.get(90,TimeUnit.SECONDS);
            }
            long end=Math.max(System.nanoTime(),deadline);
            long cpuMs=(cpu.getProcessCpuTime()-cpuBefore)/1_000_000;
            int transmitted=sender.get();
            checkpoint.get();
            assertEquals(plan.keySet(),seen);
            assertEquals(0,outstanding.get());
            assertEquals(positions[0],a.connection.getTotalFramesReceived());
            assertEquals(positions[1],b.connection.getTotalFramesReceived());
            assertEquals(0,rig.store.pendingReceipts());
            assertEquals(0,rig.db.queryForObject("select count(*) from dhan_acquisition where product='QUARANTINE'",Integer.class));
            var checked=new HashSet<String>();
            rig.db.query("""
                    SELECT delivery,original,canonical,price,acknowledged_at,evidence->>'product' product
                    FROM dhan_acquisition WHERE source_id IN (?,?)
                    """,rs->{
                String key=rs.getString("delivery");
                assertTrue(checked.add(key));
                var p=plan.get(key);
                assertNotNull(p,key);
                assertArrayEquals(p.raw,rs.getBytes("original"));
                assertEquals(p.quarters/4d,rs.getDouble("price"));
                assertEquals(p.full?"FULL":"LAST_PRICE",rs.getString("product"));
                assertEquals(rig.roster.symbols.get(p.symbol).canonical(),rs.getObject("canonical"));
                assertNotNull(rs.getTimestamp("acknowledged_at"));
            },a.source,b.source);
            assertEquals(seen,checked);
            assertEquals(plan.size(),rig.db.queryForObject("""
                    SELECT count(*) FROM dhan_acquisition a JOIN typed_market_observations j
                    ON j.delivery_id=a.delivery AND j.evidence=a.evidence->'observations'->0
                    WHERE source_id IN (?,?)
                    """,Integer.class,a.source,b.source));
            Arrays.sort(delay);
            System.out.printf(Locale.ROOT,
                    "E10LOAD rate=%d mode=%s seconds=%d planned=%d frames=%d transmittedByDeadline=%d committedByDeadline=%d committed=%d drainMs=%d peak=%d cpuMs=%d heapMiB=%d p50us=%d p95us=%d p99us=%d p999us=%d maxus=%d over250=%d%n",
                    rate,hot?"hot":burst?"burst":soak?"soak":"broad",seconds,count,groups.size(),transmitted,within,count,
                    (end-deadline)/1_000_000,peak.get(),cpuMs,maxHeap/1048576,percentile(delay,500),percentile(delay,950),
                    percentile(delay,990),percentile(delay,999),delay[count-1],Arrays.stream(delay).filter(d -> d>250000).count());
        }
    }
    private long percentile(long[] sorted,int permille) {return sorted[(sorted.length*permille+999)/1000-1];}

    private static void verify(JsonNode doc,Planned p,String canonical) {
        assertEquals("DHAN",doc.path("provider").asText());
        assertFalse(doc.path("analyticsEligible").asBoolean(true));
        assertArrayEquals(p.raw,Base64.getDecoder().decode(doc.at("/data/raw").asText()));
        var obs=doc.at("/observations/0");
        assertEquals(p.security,obs.at("/scope/securityId").asInt());
        assertEquals(canonical,obs.at("/scope/canonical").asText());
        assertEquals(doc.path("receipt"),obs.at("/clocks/knownAt"));
        assertEquals(p.quarters/4d,obs.at("/fields/PRICE/number").asDouble());
        if (p.full) {
            assertEquals(0,obs.at("/fields/OI/number").asInt(-1));
            assertEquals(21000,obs.at("/fields/VOLUME/number").asInt());
            assertEquals(2,obs.at("/fields/LAST_QUANTITY/number").asInt());
            assertEquals(99.5,obs.at("/fields/AVERAGE/number").asDouble());
            for (int i=0;i<5;i++) {
                assertEquals(10+i,obs.at("/fields/BIDS/levels/"+i+"/quantity").asInt());
                assertEquals(20+i,obs.at("/fields/ASKS/levels/"+i+"/quantity").asInt());
            }
        } else assertFalse(obs.path("fields").has("OI"));
    }
}
