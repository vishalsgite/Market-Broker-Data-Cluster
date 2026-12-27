package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.rustsidecar.protocol.SidecarMessage;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static com.marketdata.rustsidecar.nativefeed.NativeRestore.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.util.ReflectionTestUtils.invokeMethod;

public class NativeRotate {
    static List<String> segments(Path dir) throws Exception {
        try(var entries=Files.list(dir)){
            return entries.map(p->p.getFileName().toString()).filter(p->p.endsWith(".group.ready")).sorted().toList();
        }
    }
    static List<SidecarMessage.Observed> observed(SegmentReviewTest fixture,List<Frame> subset,List<Frame> actual){
        var result=new ArrayList<SidecarMessage.Observed>();
        for(var frame:subset) {
            int id=actual.size()+1;
            assertEquals(id,frame.capture().frame());
            var bytes=Base64.getDecoder().decode(frame.payload());
            assertEquals(12,bytes.length);
            assertEquals(id,bytes[8]&255);
            assertEquals(0,(bytes[9]|bytes[10]|bytes[11])&255);
            actual.add(frame);
            result.add(invokeMethod(fixture,"ack",frame));
        }
        return result;
    }
    public static void main(String[] args) throws Exception {
        var dir=Files.createTempDirectory(Path.of("..").toRealPath(),"rotate-");
        var fixture=setup(dir);
        var frames=new ArrayList<Frame>();
        var seen=new ArrayList<Frame>();
        for(int i=1;i<=8;i++)frames.add(invokeMethod(fixture,"capture",i));
        var paused=new CountDownLatch(1);
        var release=new CountDownLatch(1);
        try(var spool=new NativeSpool(config(fixture));var executor=Executors.newVirtualThreadPerTaskExecutor()){
            assertArrayEquals(new boolean[]{true,true,true},spool.seal(frames.subList(0,3)));
            assertEquals(1,segments(dir).size());
            var inflight=executor.submit(()->spool.stepGroup(group->{
                assertEquals(frames.subList(0,3),group);
                paused.countDown();
                assertTrue(release.await(30,TimeUnit.SECONDS));
                return observed(fixture,group,seen);
            }));
            try {
                assertTrue(paused.await(15,TimeUnit.SECONDS));
                assertArrayEquals(new boolean[]{true,true},spool.seal(frames.subList(3,5)));
                assertArrayEquals(new boolean[]{true,true,true},spool.seal(frames.subList(5,8)));
                assertEquals(3,segments(dir).size());
                assertEquals(8,spool.pending());
                assertEquals(0,spool.acknowledgements());
                assertFalse(spool.admit(frames.get(2)));
            } finally {release.countDown();}
            assertEquals(3,inflight.get(30,TimeUnit.SECONDS));
            assertEquals(5,spool.pending());
            assertEquals(2,segments(dir).size());
            assertEquals(4,spool.stepGroup(batch->observed(fixture,batch,seen)));
            assertEquals(frames.subList(0,7),seen);
            assertEquals(7,spool.acknowledgements());
            assertEquals(1,spool.pending());
            assertEquals(1,segments(dir).size());
            assertTrue(segments(dir).getFirst().contains(".p2-"));
        }
        try(var spool=new NativeSpool(config(fixture))){
            assertEquals(1,spool.pending());
            assertEquals(1,spool.stepGroup(batch->observed(fixture,batch,seen)));
            assertEquals(0,spool.stepGroup(batch->{throw new AssertionError("unexpected replay");}));
            assertEquals(frames,seen);
            assertEquals(0,spool.pending());
            assertEquals(1,spool.acknowledgements());
            assertEquals(0,spool.quarantineCount());
            assertEquals(List.of(),segments(dir));
            System.out.println("PASS LAKE-05 sealed 4..5 and 6..8 during paused 1..3 replay. One duplicate suppressed. 3/4/1 acknowledgements, last after cursor reopen. OI and identities 1..8 exact. Zero pending.");
        }
    }
}
