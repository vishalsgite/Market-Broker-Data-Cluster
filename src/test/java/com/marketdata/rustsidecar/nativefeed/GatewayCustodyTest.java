package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.ObservationJournal;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;

import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import java.nio.file.*;
import java.time.Clock;
import java.util.*;

import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static com.marketdata.rustsidecar.nativefeed.NativeContractTest.*;
import static org.junit.jupiter.api.Assertions.*;

public class GatewayCustodyTest {
    @TempDir Path dir;
    private final ObjectMapper json=new ObjectMapper().findAndRegisterModules();

    private NativeSettings config() { return config(dir); }
    private static NativeSettings config(Path dir) {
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

    public static void hold(Path dir, LiveGatewayOwnership a) throws Exception {
        try(var spool=new NativeSpool(config(dir))) {
            a.checkBatch();
            assertTrue(spool.admit(frame(config(dir),1,oi(1))));
            a.observeCustody(() -> new LiveGatewayOwnership.Custody(spool.pending(),0,
                    spool.quarantineCount(),spool.coverageGap()));
            a.checkRegistration();
            Files.writeString(dir.resolve("ready"),Long.toString(a.generation()));
            System.in.read();
        }
    }

    public static void recover(Path dir, LiveGatewayOwnership owner) throws Exception {
        owner.checkBatch();
        try(var other=new NativeSpool(config(dir.resolve("privateB")))) {
            assertEquals(0,other.pending());
        }
        try(var original=new NativeSpool(config(dir))) {
            assertEquals(1,original.pending());
            assertTrue(original.coverageGap());
            assertThrows(java.io.IOException.class,()->original.stepGroup(frames->{
                assertEquals(List.of(frame(config(dir),1,oi(1))),frames);
                throw new java.io.IOException("publication unknown");
            }));
            assertEquals(1,original.pending());
        }
    }

    @Test void queuedFramesNeedASealDecisionEvenAfterLocalAdmission() throws Exception {
        try(var pg=EmbeddedPostgres.builder().start()){
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            for(String file:List.of("V45__live_gateway_ownership","V54__gateway_generation"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+file+".sql")));
            var a=GatewayGenerationTest.gateway(sql);
            a.initialize();
            var claim=sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
            var cfg=config().grouped(2,0,4);
            try(var spool=new NativeSpool(cfg,a::checkBatch)){
                assertTrue(spool.admit(capture(1)));
                var waiting=List.of(capture(2),capture(3));
                a.requireLiveWork();
                assertEquals(1,GatewayGenerationTest.fence(sql,claim,a.generation()));
                var b=GatewayGenerationTest.gateway(sql);
                b.initialize();
                assertThrows(IllegalStateException.class,()->spool.seal(waiting));
                assertEquals(1,spool.pending());
                assertThrows(IllegalStateException.class,()->a.persist(()->fail("stale batch")));
                assertEquals(1,b.persist(()->1));
            }
        }
    }

    @Test void fencedPollCannotInsertButReplacementCanReconcileOldDelivery() throws Exception {
        try(var pg=EmbeddedPostgres.builder().start()){
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            for(String file:List.of("V45__live_gateway_ownership","V51__typed_market_observations",
                    "V53__native_market_evidence","V54__gateway_generation"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+file+".sql")));
            var a=GatewayGenerationTest.gateway(sql);
            a.initialize();
            var claim=sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
            var journal=new ObservationJournal(sql,json);
            var inbox=new NativeInbox(sql,journal,config(),Clock.systemUTC(),a);
            var p=packet(capture(1));
            var record=new ConsumerRecord<>(config().topic(),0,0,p.key(),json.writeValueAsString(p));
            a.requireLiveWork();
            assertEquals(1,GatewayGenerationTest.fence(sql,claim,a.generation()));
            var b=GatewayGenerationTest.gateway(sql);
            b.initialize();
            assertThrows(IllegalStateException.class,()->inbox.accept(record));
            assertEquals(0,sql.queryForObject("select count(*) from native_market_evidence",Integer.class));
            var replacement=new NativeInbox(sql,journal,config(),Clock.systemUTC(),b);
            assertEquals(NativeInbox.Result.JOURNALED,replacement.accept(record));
            assertEquals(NativeInbox.Result.DUPLICATE,replacement.accept(record));
            assertEquals(1,sql.queryForObject("select count(*) from typed_market_observations",Integer.class));
        }
    }
}
