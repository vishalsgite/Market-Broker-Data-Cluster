package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.ObservationJournal;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.nio.file.*;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.*;

import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static com.marketdata.rustsidecar.nativefeed.NativeContractTest.*;
import static org.junit.jupiter.api.Assertions.*;

class SegmentReviewTest {
    @TempDir Path dir;
    private final ObjectMapper json=new ObjectMapper().findAndRegisterModules();

    private NativeSettings config() {
        return new NativeSettings(dir,"native-test","isolated",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,CANON,"X","S",0)),
                1024,4096,32,131072,0,16,100,20,100,500,3000);
    }

    private Frame capture(int i) { return frame(config(),i,oi(i)); }

    private Packet packet(Frame f) {
        int units=java.nio.ByteBuffer.wrap(Base64.getDecoder().decode(f.payload()))
                .order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt(8);
        return new Packet(3,f.capture(),0,f.capture().id(0,0).key(),1,2,CANON,"OI_ONLY",5,12,f.payload(),
                json.createObjectNode().put("OI",units),"OBSERVED");
    }

    private SidecarMessage.Observed ack(Frame f) {
        return new SidecarMessage.Observed("test",List.of(new SidecarMessage.Outcome(packet(f),"ACKNOWLEDGED")),1,2);
    }

    @Test void originalPendingAndGroupRecoverInOrderAfterLostReply() throws Exception {
        var cfg=config().grouped(4,0,8);
        try(var old=new NativeSpool(config())) { assertTrue(old.admit(capture(1))); }
        try(var spool=new NativeSpool(cfg)) {
            assertArrayEquals(new boolean[]{true,true,false},
                    spool.seal(List.of(capture(3),capture(2),capture(2))));
            assertEquals(1,spool.flushes());
            assertFalse(spool.admit(capture(2)));
            assertThrows(IllegalStateException.class,()->spool.admit(frame(config(),2,oi(4))));
            assertThrows(IOException.class,()->spool.stepGroup(batch->List.of(ack(batch.getFirst()))));
            assertThrows(IOException.class,()->spool.stepGroup(batch->
                    batch.reversed().stream().map(this::ack).toList()));
            assertThrows(IOException.class,()->spool.stepGroup(batch->{
                assertEquals(List.of(capture(1),capture(2),capture(3)),batch);
                throw new IOException("lost");
            }));
            assertEquals(3,spool.pending());
            assertEquals(0,spool.acknowledgements());
        }
        try(var reopened=new NativeSpool(cfg)){
            assertEquals(3,reopened.pending());
            assertEquals(3,reopened.stepGroup(batch->batch.stream().map(this::ack).toList()));
            assertEquals(0,reopened.pending());
            assertEquals(0,reopened.bytes());
        }
    }

    @ParameterizedTest
    @ValueSource(ints={0,1,3,4,66,69,150,-1,-2})
    void tornGroupNeverHidesTheNextSegment(int prefix) throws Exception {
        var cfg=config().grouped(4,0,8);
        try(var spool=new NativeSpool(cfg)) {
            spool.seal(List.of(capture(1),capture(2)));
            assertTrue(spool.admit(capture(3)));
        }
        Path group;
        try(var stream=Files.newDirectoryStream(dir,"*.group.ready")){
            group=stream.iterator().next();
        }
        var bytes=Files.readAllBytes(group);
        if(prefix==-1) bytes[90]^=1;
        else if(prefix==-2) bytes[0]^=1;
        else bytes=Arrays.copyOf(bytes,prefix);
        Files.write(group,bytes);
        try(var spool=new NativeSpool(cfg)) {
            assertEquals(1,spool.quarantineCount());
            assertEquals(1,spool.pending());
            assertTrue(spool.step(f->{assertEquals(capture(3),f);return ack(f);}));
            assertArrayEquals(bytes,Files.readAllBytes(Path.of(group+".bad")));
        }
    }

    @Test void boundedFlushConcurrentWaitersAndRepeatedRestart() throws Exception {
        var cfg=config().grouped(8,200000,16);
        var barrier=new CyclicBarrier(8);
        try(var spool=new NativeSpool(cfg);var pool=Executors.newFixedThreadPool(8)) {
            var results=new ArrayList<Future<Boolean>>();
            for(int i=1;i<=8;i++) {
                var frame=capture(i);
                results.add(pool.submit(()->{barrier.await(5,TimeUnit.SECONDS);return spool.admit(frame);}));
            }
            for(var result:results)assertTrue(result.get(5,TimeUnit.SECONDS));
            assertEquals(8,spool.pending());
            assertTrue(spool.flushes()>=1 && spool.flushes()<8);
            assertThrows(Exception.class,()->new NativeSpool(cfg));
        }
        for(int i=0;i<2;i++)try(var spool=new NativeSpool(cfg)){
            assertEquals(8,spool.pending());
        }
    }

    @Test void forcedWriteFailureAndAbandonedTemporaryDoNotSignalCustody() throws Exception {
        var cfg=config().grouped(4,0,8);
        var abandoned=dir.resolve("capture-"+capture(1).capture().generation()+"-0000000000000000001.group.ready.writing");
        Files.write(abandoned,new byte[]{1});
        try(var spool=new NativeSpool(cfg)) {
            assertThrows(IOException.class,()->spool.seal(List.of(capture(1),capture(2))));
            assertEquals(0,spool.flushes());
            assertEquals(0,spool.pending());
            assertEquals(1,spool.quarantineCount());
        }
        assertEquals(1,Files.size(abandoned));
    }

    @Test void changedInterpretationCannotReplayRecoveredGroup() throws Exception {
        var cfg=config().grouped(4,0,8);
        try(var spool=new NativeSpool(cfg)) { spool.seal(List.of(capture(1),capture(2))); }
        var changed=new NativeSettings(dir,cfg.topic(),cfg.group(),cfg.master(),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,CANON,"OTHER","S",0)),
                1024,4096,32,131072,0,16,100,20,100,500,3000).grouped(4,0,8);
        try(var reopened=new NativeSpool(changed)) {
            assertThrows(IOException.class,()->reopened.stepGroup(g->{throw new AssertionError();}));
            assertEquals(2,reopened.pending());
        }
    }

    private ConsumerRecord<String,String> record(Frame f,long offset)throws Exception {
        var p=packet(f);
        return new ConsumerRecord<>(config().topic(),0,offset,p.key(),json.writeValueAsString(p));
    }

    @ParameterizedTest
    @ValueSource(booleans={true,false})
    void batchConflictOrInvalidMiddleRollsBackWholePoll(boolean rewrite) throws Exception {
        try(var db=EmbeddedPostgres.builder().start()){
            var ds=new org.postgresql.ds.PGSimpleDataSource();
            ds.setUrl(db.getJdbcUrl("postgres","postgres"));
            ds.setReWriteBatchedInserts(rewrite);
            var sql=new JdbcTemplate(ds);
            for(String file:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+file+".sql")));
            var inbox=new NativeInbox(sql,new ObservationJournal(sql,json),config(),Clock.systemUTC());
            var a=record(capture(1),0);
            var b=record(capture(2),1);
            var conflict=record(frame(config(),1,oi(777)),2);
            assertThrows(IllegalStateException.class,()->inbox.acceptBatch(List.of(a,b,conflict)));
            assertThrows(IllegalStateException.class,()->inbox.acceptBatch(List.of(a,
                    new ConsumerRecord<>(config().topic(),0,3,a.key(),"{"),b)));
            assertEquals(0,sql.queryForObject("select count(*) from native_market_evidence",Integer.class));
            assertEquals(List.of(NativeInbox.Result.JOURNALED,NativeInbox.Result.JOURNALED,NativeInbox.Result.DUPLICATE),
                    inbox.acceptBatch(List.of(a,b,record(capture(1),2))));
            assertThrows(IllegalStateException.class,()->inbox.acceptBatch(List.of(record(capture(4),4),conflict)));
            assertEquals(2,sql.queryForObject("select count(*) from typed_market_observations",Integer.class));
            assertEquals(2,sql.queryForObject("select count(*) from native_market_evidence",Integer.class));
        }
    }

    @Test void missingConfirmationHoldsWholeGroupAndConcurrentReplayHasOneWinner() throws Exception {
        var cfg=config().grouped(4,0,8);
        try(var spool=new NativeSpool(cfg);var pool=Executors.newFixedThreadPool(2)) {
            spool.seal(List.of(capture(1),capture(2)));
            var uncertain=new SidecarMessage.Observed("test",List.of(
                    new SidecarMessage.Outcome(packet(capture(2)),"ACK_UNKNOWN")),1,2);
            assertThrows(IOException.class,()->spool.stepGroup(g->List.of(ack(g.getFirst()),uncertain)));
            assertEquals(2,spool.pending());
            CountDownLatch entered=new CountDownLatch(1),release=new CountDownLatch(1);
            var a=pool.submit(()->spool.stepGroup(batch->{
                entered.countDown();
                assertTrue(release.await(5,TimeUnit.SECONDS));
                return batch.stream().map(this::ack).toList();
            }));
            assertTrue(entered.await(5,TimeUnit.SECONDS));
            var b=pool.submit(()->spool.stepGroup(batch->{throw new AssertionError();}));
            release.countDown();
            assertEquals(2,a.get(5,TimeUnit.SECONDS));
            assertEquals(0,b.get(5,TimeUnit.SECONDS));
        }
    }

    @Test void writerQueueDeniesExcessBeforeDurability() throws Exception {
        var cfg=config().grouped(2,0,2);
        try(var spool=new NativeSpool(cfg);var workers=Executors.newFixedThreadPool(3)){
            var results=new ArrayList<Future<Boolean>>();
            synchronized(spool) {
                // The writer may dequeue but cannot cross the durable seal boundary.
                for(int i=1;i<=3;i++) {
                    var frame=capture(i);
                    results.add(workers.submit(()->spool.admit(frame)));
                    int expected=i-1;
                    if(i>1) org.awaitility.Awaitility.await().atMost(5,TimeUnit.SECONDS)
                            .until(()->spool.queued()==expected);
                    else org.awaitility.Awaitility.await().atMost(5,TimeUnit.SECONDS)
                            .until(()->Thread.getAllStackTraces().keySet().stream().anyMatch(t->
                                    t.getName().equals("native-group-writer") && t.getState()==Thread.State.BLOCKED));
                }
                assertThrows(IOException.class,()->spool.admit(capture(4)));
                assertEquals(0,spool.pending());
                assertTrue(results.stream().noneMatch(Future::isDone));
            }
            for(var future:results) assertTrue(future.get(5,TimeUnit.SECONDS));
            assertEquals(3,spool.pending());
        }
    }
}
