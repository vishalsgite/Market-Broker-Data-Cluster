package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.ObservationJournal;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import java.nio.file.*;
import java.time.Clock;
import java.util.*;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static org.springframework.test.util.ReflectionTestUtils.*;
import static org.junit.jupiter.api.Assertions.*;

public class NativeRestore {
    static SegmentReviewTest setup(Path path){
        var x=new SegmentReviewTest(); x.dir=path; return x;
    }
    static NativeSettings config(SegmentReviewTest f){
        NativeSettings c=invokeMethod(f,"config");
        // Replay limit is independent of the sealed write-group limit.
        return new NativeSettings(c.directory(),c.topic(),c.group(),c.master(),c.mapping(),c.bindings(),
            c.maxFrameBytes(),c.maxFileBytes(),c.maxPending(),c.maxBytes(),c.reserveBytes(),
            4,c.replayPerSecond(),c.retryMillis(),c.maxRetryMillis(),c.drainMillis(),c.ackMillis()).grouped(4,0,8);
    }
    static void copy(Path src,Path dst) throws Exception{
        try(var stream=Files.newDirectoryStream(src,"*.ready")){
            for(var file:stream){
                Path to=dst.resolve(file.getFileName());
                if(!Files.exists(to))Files.copy(file,to);
                assertEquals(-1,Files.mismatch(file,to));
            }
        }
    }
    public static void main(String[]args)throws Exception{
        var root=Files.createTempDirectory(Path.of("..").toRealPath(),"journal-");
        var source=Files.createDirectory(root.resolve("source"));
        var backup=Files.createDirectory(root.resolve("backup"));
        var restored=Files.createDirectory(root.resolve("restored"));
        var f=setup(source);
        var want=new ArrayList<Frame>();
        for(int i=1;i<=6;i++)want.add(invokeMethod(f,"capture",i));
        try(var spool=new NativeSpool(config(f))){
            spool.seal(want.subList(0,2));
            assertEquals(2,spool.pending());
        }
        copy(source,backup);
        try(var spool=new NativeSpool(config(f))){
            spool.seal(want.subList(2,4));
            spool.seal(want.subList(4,6));
            assertEquals(6,spool.pending());
        }
        copy(backup,restored);
        var g=setup(restored);
        try(var spool=new NativeSpool(config(g))){assertEquals(2,spool.pending());}
        copy(source,restored);
        try(var db=EmbeddedPostgres.builder().start()){
            var jdbc=new JdbcTemplate(db.getPostgresDatabase());
            for(String file:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+file+".sql")));
            var json=new ObjectMapper().findAndRegisterModules();
            var inbox=new NativeInbox(jdbc,new ObservationJournal(jdbc,json),config(g),Clock.systemUTC());
            var actual=new ArrayList<Frame>();
            try(var spool=new NativeSpool(config(g))){
                assertEquals(6,spool.pending());
                for(int i=0;i<2;i++){
                    int step=spool.stepGroup(batch->{
                        var ack=new ArrayList<SidecarMessage.Observed>();
                        for(var item:batch){
                            ConsumerRecord<String,String> kafka=invokeMethod(g,"record",item,(long)actual.size());
                            assertEquals(List.of(NativeInbox.Result.JOURNALED),inbox.acceptBatch(List.of(kafka)));
                            actual.add(item);
                            ack.add(invokeMethod(g,"ack",item));
                        }
                        return ack;
                    });
                    assertEquals(i==0?4:2,step);
                }
                assertEquals(0,spool.pending());
            }
            assertEquals(want,actual);
            ConsumerRecord<String,String> replay=invokeMethod(g,"record",want.get(0),6L);
            assertEquals(List.of(NativeInbox.Result.DUPLICATE),inbox.acceptBatch(List.of(replay)));
            assertEquals(List.of(1,2,3,4,5,6),jdbc.queryForList(
                "select (evidence->'fields'->>'OI')::int from native_market_evidence order by kafka_offset",Integer.class));
            assertEquals(6,jdbc.queryForObject("select count(*) from typed_market_observations",Integer.class));
            System.out.println("PASS LAKE-05 LAKE-17 restored 2 plus 4 OI values over 3 spool segments, 6 SQL shadow receipts and 1 duplicate, 0 pending");
        }
    }
}
