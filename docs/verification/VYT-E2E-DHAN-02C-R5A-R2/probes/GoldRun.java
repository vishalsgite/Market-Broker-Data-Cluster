package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.observation.Delivery;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;
import org.apache.kafka.clients.admin.Admin;
import org.postgresql.PGConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import static com.marketdata.rustsidecar.nativefeed.TimedPath.*;

/** Fixture-only SQL export. Keep high-volume intermediate archives outside Git. */
final class GoldRun {
    static void export(JdbcTemplate sql,NativeSettings cfg) throws Exception {
        System.out.println("ROSTER "+cfg.authority());
        try(var connection=Objects.requireNonNull(sql.getDataSource()).getConnection();
            var out=new GZIPOutputStream(new BufferedOutputStream(Files.newOutputStream(file("proof.gz"))))) {
            var copy=connection.unwrap(PGConnection.class).getCopyAPI();
            long rows=copy.copyOut("""
                    COPY (SELECT json_build_array(n.kafka_offset,n.topic,n.partition_id,n.delivery_id,n.known_seconds,
                        n.known_nanos,n.evidence,t.evidence,u.evidence,t.admission,u.admission,
                        t.scope=t.evidence->'scope' AND t.known_seconds=n.known_seconds AND t.known_nanos=n.known_nanos,
                        u.scope=u.evidence->'scope' AND u.known_seconds=n.known_seconds AND u.known_nanos=n.known_nanos)
                        FROM native_market_evidence n
                        LEFT JOIN typed_market_observations t USING(delivery_id)
                        LEFT JOIN typed_market_observations u ON u.delivery_id=left(n.delivery_id,-1)||'1'
                        ORDER BY n.kafka_offset) TO STDOUT
                    """,out);
            System.out.println("EXPORTED "+rows);
        }
    }

    static void run(NativeSettings cfg,NativeSpool disk,JdbcTemplate sql,RustSidecarLifecycleManager manager,Admin broker)
            throws Exception {
        int seq=0;
        for(String line:Files.readAllLines(Path.of(System.getProperty("golden")))){
            var parts=line.split(",");
            var f=NativeWire.Frame.of(cfg,parts[0],"synthetic",HexFormat.of().parseHex(parts[1]),
                    new Delivery.Capture(new UUID(3,4),++seq),Instant.ofEpochSecond(1750000000,123456789),seq);
            require(disk.admit(f),"admission");
            try {
                disk.step(frame->{
                    require(frame.equals(f),"custody");
                    manager.observe(frame);
                    throw new IOException("reply withheld");
                });
                throw new AssertionError("retired uncertain publication");
            } catch(IOException expected) { require("reply withheld".equals(expected.getMessage()),"unexpected error "+expected); }
            require(disk.pending()==1,"pending");
            require(disk.step(manager::observe),"retry");
        }
        org.awaitility.Awaitility.await().atMost(35,TimeUnit.SECONDS).until(()->offset(broker,cfg)==26);
        var raw=sql.queryForObject("SELECT count(*) FROM native_market_evidence",Integer.class);
        var typed=sql.queryForObject("SELECT count(*) FROM typed_market_observations",Integer.class);
        long physical=RecoveryProof.physical(broker,cfg);
        System.out.printf("GOLDEN frames=%d logical=%d typed=%d physical=%d offset=%d pending=%d retired=%d%n",
                seq,raw,typed,physical,offset(broker,cfg),disk.pending(),disk.acknowledgements());
        require(seq==2 && raw==13 && typed==12 && physical==26 && disk.pending()==0
                && disk.acknowledgements()==13 && disk.quarantineCount()==0,"duplicate");
        export(sql,cfg);
    }
}
