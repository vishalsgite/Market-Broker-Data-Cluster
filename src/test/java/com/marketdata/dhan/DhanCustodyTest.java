package com.marketdata.dhan;

import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.observation.ObservationJournal;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.env.MockEnvironment;

import java.nio.ByteBuffer;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static org.junit.jupiter.api.Assertions.*;

class DhanCustodyTest {
    @TempDir Path dir;

    private static DhanCustody.Batch fixture() {
        var id=UUID.randomUUID();
        return new DhanCustody.Batch(1,7,id,LocalDate.of(2026,1,8),"a","a","b",
                List.of(new DhanStore.Sample("original",id,Instant.ofEpochSecond(500,987654321),
                        "RESPONSE",null,Map.of("origin","fixture"),new byte[]{4,3,2,1},List.of())));
    }
    public static class InterruptedWriter {
        public static void main(String[] args) throws Exception {
            try(var spool=new DhanCustody(Path.of(args[0]),65536,JSON)) {
                if (args[1].equals("admit")) spool.deliver(fixture(),b -> Runtime.getRuntime().halt(78));
                else spool.recover(b -> Runtime.getRuntime().halt(79));
            }
        }
    }
    private void halt(String step,int expected) throws Exception {
        var process=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-cp",System.getProperty("java.class.path"),InterruptedWriter.class.getName(),dir.toString(),step)
                .inheritIO().start();
        try {
            assertTrue(process.waitFor(40,TimeUnit.SECONDS));
            assertEquals(expected,process.exitValue());
        } finally { if (process.isAlive()) process.destroyForcibly(); }
    }
    @Test void abruptExitAndInterruptedReplayDoNotRetireReceipts() throws Exception {
        halt("admit",78);
        halt("recover",79);
        try (var spool=new DhanCustody(dir,65536,JSON)) {
            assertEquals(1,spool.pending());
            spool.recover(batch -> {
                var s=batch.entries().getFirst();
                assertArrayEquals(new byte[]{4,3,2,1},s.wire());
                assertEquals(987654321,s.receipt().getNano());
            });
            assertEquals(1,spool.recovered());
            assertTrue(spool.ready());
        }
    }

    @Test void boundedBudgetAndDamagedNeighbourCannotCertifyRecovery() throws Exception {
        var obstructed=Files.writeString(dir.resolve("unavailable"),"fixture");
        assertThrows(java.io.IOException.class,()->new DhanCustody(obstructed,65536,JSON));
        var base=dir.resolve("admissions");
        try(var spool=new DhanCustody(base,1,JSON)) {
            assertThrows(IllegalStateException.class,()->spool.deliver(fixture(),b -> fail()));
            assertFalse(spool.ready());
            assertThrows(RuntimeException.class,()->new DhanCustody(base,65536,JSON));
        }
        try(var spool=new DhanCustody(base,65536,JSON)) {
            assertThrows(IllegalStateException.class,()->spool.deliver(fixture(),b -> {throw new IllegalStateException();}));
        }
        var torn=Files.writeString(base.resolve("0000000000000000002-"+"0".repeat(64)+".receipt"),"partial");
        try(var spool=new DhanCustody(base,65536,JSON)) {
            assertThrows(IllegalStateException.class,()->spool.recover(b->assertEquals(7,b.gateway())));
            assertEquals(1,spool.recovered());
            assertEquals(1,spool.pending());
            assertEquals("partial",Files.readString(torn));
            assertFalse(spool.ready());
        }
    }

    // A bounded offered workload. Each frame has 50 independently numbered OI snapshots.
    static void exercise(Path dir,JdbcTemplate db,LiveGatewayOwnership owner,DhanStore store,
                         DhanGateway gateway,DhanRoster roster,String connection,
                         KafkaTemplate<String,Object> producer,String brokers) throws Exception {
        var source=UUID.randomUUID();
        var jobs=new ArrayList<Future<?>>();
        var completed=new AtomicInteger();
        var received=new AtomicInteger();
        int window;
        owner.checkRegistration();
        try (var queue=new ThreadPoolExecutor(1,1,0,TimeUnit.SECONDS,new ArrayBlockingQueue<>(24))) {
            long start=System.nanoTime();
            for (int frame=1;frame<=20;frame++) {
                int n=frame;
                long due=start+(frame-1)*50_000_000L;
                TimeUnit.NANOSECONDS.sleep(Math.max(0,due-System.nanoTime()));
                jobs.add(queue.submit(()-> {
                    var wire=ByteBuffer.allocate(50*12);
                    for (int i=0;i<50;i++) wire.put(packet(5,12,2,21).putInt((n-1)*50+i).flip());
                    received.addAndGet(50);
                    gateway.receive(connection,source,n,Instant.now(),System.nanoTime(),wire.array());
                    if (System.nanoTime()-start<=1_000_000_000L) completed.addAndGet(50);
                }));
            }
            TimeUnit.NANOSECONDS.sleep(Math.max(0,start+1_000_000_000L-System.nanoTime()));
            window=completed.get();
            for (var task:jobs) task.get(60,TimeUnit.SECONDS);
        }
        assertEquals(1000,received.get());
        assertEquals(1000,db.queryForObject("SELECT count(*) FROM dhan_acquisition WHERE product='OI_ONLY'",Integer.class));
        // A short burst and a real SQL rollback. The complete frame must be independently recoverable.
        var wire=ByteBuffer.allocate(162+12+16).put(prices(8,21)).put(packet(5,12,2,21).putInt(1500).flip())
                .put(packet(6,16,2,21).putFloat(94).putInt(88).flip()).array();
        db.execute("ALTER TABLE dhan_acquisition ADD CONSTRAINT fault CHECK(product<>'REFERENCE') NOT VALID");
        var time=Instant.now().plusNanos(123);
        assertThrows(IllegalStateException.class,()->gateway.receive(connection,source,21,time,1,wire));
        assertEquals(1,store.pendingReceipts());
        assertFalse(gateway.canConnect());
        assertEquals(0,db.queryForObject("SELECT count(*) FROM dhan_acquisition WHERE product IN ('FULL','QUARANTINE')",Integer.class));
        db.execute("ALTER TABLE dhan_acquisition DROP CONSTRAINT fault");
        var path=dir.resolve("jvm-receipts");
        Path receipt;
        try(var files=Files.newDirectoryStream(path,"*.receipt")) { receipt=files.iterator().next(); }
        var bytes=Files.readAllBytes(receipt);
        assertEquals(1,GatewayGenerationTest.fence(db,owner.executionId(),owner.generation()));
        assertThrows(IllegalStateException.class,store::recover);
        store.closeCustody();
        var next=GatewayGenerationTest.gateway(db);
        next.initialize();
        var replacement=new DhanStore(next,new ObservationJournal(db,JSON),JSON,db,producer,settings());
        org.springframework.test.util.ReflectionTestUtils.setField(replacement,"wideDepthTopic","mbdc.dhan.observations.v2");
        var env=new MockEnvironment().withProperty("marketdata.provider.dhan.pro.receipt-directory",dir.toString());
        replacement.openCustody(env);
        try {
            replacement.recover();
            assertEquals(1,replacement.recoveredReceipts());
            assertEquals(0,replacement.pendingReceipts());
            replacement.closeCustody();
            // Lost retirement acknowledgement. The original, already committed receipt survives again.
            Files.write(receipt,bytes,StandardOpenOption.CREATE_NEW);
            replacement.openCustody(env);
            replacement.recover();
            assertTrue(replacement.ready());
            assertEquals("UNRESOLVED",next.health().getDetails().get("marketCoverage"));
            assertEquals(1004,db.queryForObject("SELECT count(*) FROM typed_market_observations",Integer.class));
            assertEquals(1003,db.queryForObject("""
                    SELECT count(*) FROM dhan_acquisition WHERE gateway=? AND master=? AND source_id=?
                    AND product<>'ROSTER' AND acknowledged_at IS NULL
                    """,Integer.class,owner.generation(),roster.master,source));
            assertEquals("BACKLOG",replacement.publicationHealth().getDetails().get("publication"));
            @SuppressWarnings("unchecked")
            KafkaTemplate<String,Object> unavailable=org.mockito.Mockito.mock(KafkaTemplate.class);
            org.mockito.Mockito.doThrow(new org.apache.kafka.common.errors.TimeoutException("injected"))
                    .when(unavailable).send(org.mockito.Mockito.eq(TOPIC),org.mockito.Mockito.anyString(),org.mockito.Mockito.any());
            var outage=new DhanStore(next,new ObservationJournal(db,JSON),JSON,db,unavailable,settings());
            assertThrows(IllegalStateException.class,outage::publish);
            assertEquals("ACK_UNCONFIRMED",outage.publicationHealth().getDetails().get("publication"));
            assertEquals(1003L,outage.publicationHealth().getDetails().get("pendingPublications"));
            var backlog=outage.publicationHealth().getDetails();
            assertEquals(db.queryForObject("select min(created_at) from dhan_acquisition where topic is not null and acknowledged_at is null",
                    java.sql.Timestamp.class).toInstant().toString(),backlog.get("oldestPendingCreatedAt"));
            assertTrue((long)backlog.get("oldestPendingMillis")>=0);
            for (int attempt=0;attempt<3;attempt++) replacement.publish();
            assertEquals("NO_PENDING",replacement.publicationHealth().getDetails().get("publication"));
            assertFalse(replacement.publicationHealth().getDetails().containsKey("oldestPendingMillis"));
            assertEquals(1003,db.queryForObject("SELECT count(*) FROM dhan_acquisition WHERE acknowledged_at IS NOT NULL",Integer.class));
            var ids=new HashSet<String>();
            try(var consumer=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",brokers,"enable.auto.commit",false,
                    "isolation.level","read_committed"),new StringDeserializer(),new StringDeserializer())) {
                var part=new TopicPartition(TOPIC,0);
                consumer.assign(List.of(part));
                consumer.seek(part,0);
                assertEquals(1003L,consumer.endOffsets(List.of(part)).get(part));
                long deadline=System.nanoTime()+Duration.ofSeconds(30).toNanos();
                while (ids.size()<1003) {
                    assertTrue(System.nanoTime()<deadline);
                    for (var row:consumer.poll(Duration.ofMillis(500))) {
                        var doc=JSON.readTree(row.value());
                        int index=(int)row.offset();
                        int frame=index<1000 ? index/50+1 : 21;
                        int packet=index<1000 ? index%50 : index-1000;
                        var id=doc.path("delivery").asText();
                        assertTrue(ids.add(id));
                        assertEquals("v1:DHAN:"+source+":"+frame+":"+packet+":0",id);
                        assertEquals(roster.symbols.get("ROOT-FUT").canonical().toString(),row.key());
                        if (index<1000) assertEquals(index,doc.at("/observations/0/fields/OI/number").asInt(-1));
                        else {
                            assertEquals(time.toString(),doc.path("receipt").asText());
                            if (index==1000 || index==1002) checkDerivative(doc,roster,db);
                            if (index==1000) assertEquals(100.25,doc.at("/observations/0/fields/PRICE/number").asDouble());
                            if (index==1001) assertEquals(1500,doc.at("/observations/0/fields/OI/number").asInt());
                            if (index==1002) assertEquals(2,doc.path("observations").size());
                        }
                    }
                }
            }
            var bytesBack=new java.io.ByteArrayOutputStream();
            db.queryForList("SELECT original FROM dhan_acquisition WHERE product<>'ROSTER' ORDER BY admission OFFSET 1000",byte[].class)
                    .forEach(bytesBack::writeBytes);
            assertArrayEquals(wire,bytesBack.toByteArray());
            System.out.printf("E08 LOAD offered=1000 received=%d window=%d drain=1000 restart=3 committed=%d typed=1004 pending=0%n",
                    received.get(),window,ids.size());
        } finally { replacement.closeCustody(); }
    }

    static void opening(java.net.http.WebSocket.Listener listener,java.net.http.WebSocket ws,JdbcTemplate db,
                        DhanGateway gateway,DhanStore store,String brokers) throws Exception {
        listener.onBinary(ws,packet(2,16,0,11).putFloat(25000.25f).putInt(0).flip(),true);
        gateway.reconcile();
        int[] security={11,12,11,21,22,31,32,33,34,41,42,43,44};
        String[] symbol={"SPOT","VIX","STOCK","ROOT-FUT","ROOT-NEXT","ROOT-CALL","ROOT-PUT","ROOT-CALL2",
                "ROOT-PUT2","ROOT-NEXT-CALL","ROOT-NEXT-PUT","ROOT-NEXT-CALL2","ROOT-NEXT-PUT2"};
        for (int frame=0;frame<8;frame++) {
            var bytes=ByteBuffer.allocate(32+11*162);
            bytes.put(packet(2,16,0,11).putFloat(25000.25f).putInt(0).flip());
            bytes.put(packet(2,16,0,12).putFloat(14.5f).putInt(0).flip());
            for (int p=2;p<security.length;p++) {
                var member=prices(8,security[p]).putFloat(8,100.25f+p).putInt(34,p==2 ? 0 : 5000+frame);
                if (p==2) member.put(3,(byte)1);
                bytes.put(member);
            }
            listener.onBinary(ws,bytes.flip(),true);
        }
        assertEquals(105,db.queryForObject("SELECT count(*) FROM typed_market_observations",Integer.class));
        assertEquals(13,db.queryForObject("SELECT count(DISTINCT canonical) FROM dhan_acquisition",Integer.class));
        store.publish();
        var seen=new HashSet<String>();
        try (var reader=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",brokers,"enable.auto.commit",false,
                "isolation.level","read_committed"),new StringDeserializer(),new StringDeserializer())) {
            var part=new TopicPartition(TOPIC,0);
            reader.assign(List.of(part));
            reader.seek(part,0);
            assertEquals(105L,reader.endOffsets(List.of(part)).get(part));
            long until=System.nanoTime()+Duration.ofSeconds(20).toNanos();
            while (seen.size()<105) {
                assertTrue(System.nanoTime()<until);
                for (var row:reader.poll(Duration.ofMillis(500))) {
                    var doc=JSON.readTree(row.value());
                    int frame=row.offset()==0 ? 1 : 2+(int)(row.offset()-1)/13;
                    int p=row.offset()==0 ? 0 : (int)(row.offset()-1)%13;
                    var id="v1:DHAN:"+doc.path("sourceId").asText()+":"+frame+":"+p+":0";
                    assertEquals(id,doc.path("delivery").asText());
                    assertTrue(seen.add(id));
                    var binding=doc.at("/binding/instrument");
                    assertEquals(symbol[p],binding.path("tradingSymbol").asText());
                    if (p>=3) assertEquals((p==4 || p>=9 ? EXPIRY.plusDays(7) : EXPIRY).toString(),
                            binding.path("expiryDate").asText());
                    if (p>=5) {
                        assertEquals(p%2==1 ? "CE" : "PE",binding.path("optionType").asText());
                        assertEquals((p-5)%4<2 ? 25000 : 25050,binding.path("strikePrice").asInt());
                    }
                    var o=doc.at("/observations/0");
                    assertEquals(security[p],o.at("/scope/securityId").asInt());
                    assertEquals(row.key(),o.at("/scope/canonical").asText());
                    assertEquals(p<2 ? "IDX_I" : p==2 ? "NSE_EQ" : "NSE_FNO",o.at("/scope/segment").asText());
                    assertEquals(p==0 ? 25000.25 : p==1 ? 14.5 : 100.25+p,o.at("/fields/PRICE/number").asDouble());
                    if (p>1) assertEquals(p==2 ? 0 : 5000+frame-2,o.at("/fields/OI/number").asInt(-1));
                    else assertFalse(o.path("fields").has("OI"));
                    assertFalse(doc.path("analyticsEligible").asBoolean(true));
                }
            }
        }
        assertEquals(105,db.queryForObject("SELECT count(*) FROM dhan_acquisition WHERE acknowledged_at IS NOT NULL",Integer.class));
        System.out.println("E08 OPENING spotSeed=1 frames=8 packets=104 instruments=13 committed=105");
    }
}
