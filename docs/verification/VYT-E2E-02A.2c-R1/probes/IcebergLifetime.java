package com.marketdata.datalake.iceberg;

import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.List;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import static org.junit.jupiter.api.Assertions.*;

/** Independent writer lifetimes. Use only with the newly created directory supplied by lifetime.ps1. */
public final class IcebergLifetime {
    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args[0]).toAbsolutePath();
        String jdbc = "jdbc:h2:file:"+dir.resolve("catalog").toString().replace((char)92,'/')+";DATABASE_TO_UPPER=FALSE";
        var config = new IcebergBootstrapConfig(jdbc,"sa","",dir.toUri().toString(),null,null,null);
        var hadoop = new org.apache.hadoop.conf.Configuration();
        hadoop.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());
        try (var catalog = IcebergCatalogBootstrap.createCatalog(config,hadoop)) {
            var table=IcebergCatalogBootstrap.bootstrapTable(catalog);
            var row=GenericRecord.create(table.schema());
            var start=OffsetDateTime.parse("2026-11-11T04:30:00Z");
            row.setField("record_id","original");
            row.setField("canonical_instrument_id","test");
            row.setField("provider","KITE");
            row.setField("provider_instrument_token",50001L);
            row.setField("exchange","NFO");
            row.setField("segment","NFO-OPT");
            row.setField("trading_symbol","25000CE-E1");
            row.setField("candle_interval","1m");
            row.setField("bucket_start_time",start);
            row.setField("bucket_end_time",start.plusMinutes(1));
            for (String field:List.of("open","high","low","close")) row.setField(field,new BigDecimal("100.0000"));
            row.setField("volume",0L);
            row.setField("open_interest",null);
            row.setField("source_job_id","job");
            row.setField("source_chunk_id","chunk");
            row.setField("ingested_at",start.plusMinutes(6));
            row.setField("schema_version",2);
            row.setField("source_system","S1-LIVE-NORMAL");
            row.setField("known_at_iso","2026-11-11T04:31:02.123456789Z");
            row.setField("archive_sequence",0);
            if (args[1].equals("create")) {
                assertNull(table.currentSnapshot());
                IcebergRowDeltaWriter.replace(table,List.of(row),"original-operation");
                System.out.println("C1 LIFETIME initial,1");
            } else {
                long before=table.currentSnapshot().snapshotId();
                IcebergRowDeltaWriter.replace(table,List.of(row),"independent-retry");
                for (String key:List.of("known_at_iso","source_system","close","provider","provider_instrument_token")) {
                    var changed=row.copy();
                    Object v=switch(key) {
                        case "known_at_iso" -> "2026-11-11T04:31:02.123456790Z";
                        case "close" -> new BigDecimal("99.0000");
                        case "provider" -> "DHAN";
                        case "provider_instrument_token" -> 50002L;
                        default -> "OTHER";
                    };
                    changed.setField(key,v);
                    assertThrows(AuthoritativeCandleAmbiguityException.class,()->IcebergRowDeltaWriter.replace(table,List.of(changed)));
                }
                table.refresh();
                assertEquals(before,table.currentSnapshot().snapshotId());
                try (var rows=IcebergGenerics.read(table).build()) {
                    var it=rows.iterator();
                    assertEquals(row,it.next());
                    assertFalse(it.hasNext());
                }
                System.out.println("C1 LIFETIME reopened,1,rejected,5,duplicate,1,unchanged");
            }
        }
    }
}
