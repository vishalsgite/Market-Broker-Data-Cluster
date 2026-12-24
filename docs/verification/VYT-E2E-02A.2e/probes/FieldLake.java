package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.*;
import com.marketdata.datalake.sink.*;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import static org.assertj.core.api.Assertions.assertThat;

/** Standalone bounded Flink source with the archive job's production operators. */
public class FieldLake {
    public static void main(String[] args) throws Exception {
        Path folder=Files.createDirectory(Path.of(args[2]));
        String url="jdbc:h2:mem:"+UUID.randomUUID()+";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        var config=new IcebergBootstrapConfig(url,"sa","",folder.toUri().toString(),null,null,null);
        var hadoop=new org.apache.hadoop.conf.Configuration();
        hadoop.set("fs.file.impl",WindowsSafeLocalFileSystem.class.getName());
        var bootstrap=IcebergCatalogBootstrap.createCatalog(config,hadoop);
        IcebergCatalogBootstrap.bootstrapTable(bootstrap);
        var env=StreamExecutionEnvironment.createLocalEnvironment(1);
        env.setParallelism(1);
        env.enableCheckpointing(250);
        var source=DataLakeArchiveJob.archiveSource(args[0],args[1],"field-audit")
                .setBounded(org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer.latest()).build();
        var valid=env.fromSource(source,WatermarkStrategy.noWatermarks(),"field-replay").process(new RecordRouter());
        var rows=valid.map(ArchiveRecordRowConverter::toRow).returns(ArchiveRowTableSchema.ROW_TYPE_INFO);
        var identifier=TableIdentifier.of(HistoricalCandleIcebergSchema.NAMESPACE,HistoricalCandleIcebergSchema.TABLE_NAME);
        var loader=IcebergCatalogBootstrap.createCatalogLoader(config,hadoop);
        FlinkSink.forRow(rows,ArchiveRowTableSchema.SCHEMA)
                .tableLoader(TableLoader.fromCatalog(loader,identifier)).upsert(false).append();
        env.execute("field-replay");
        var table=IcebergCatalogBootstrap.createCatalog(config,hadoop).loadTable(identifier);
        var json=new com.fasterxml.jackson.databind.ObjectMapper();
        int count=0;
        try (var scan=IcebergGenerics.read(table).build()){
            for (var row:scan) {
                var sorted=new TreeMap<String,String>();
                for(var field:table.schema().columns()){
                    Object item=row.getField(field.name());
                    sorted.put(field.name(),item==null ? null : item.toString());
                }
                System.out.println("E ICE "+json.writeValueAsString(sorted));
                count++;
            }
        }
        assertThat(count).isEqualTo(4);
        var from=Instant.parse("2026-12-15T04:31:00Z");
        var window=new IcebergHistoricalQueryReader.QuerySpec(new UUID(55,72).toString(),"ONE_MINUTE",
                from,from.plusSeconds(60),"KITE",null,10);
        var result=IcebergHistoricalQueryReader.query(table,window);
        assertThat(result.rows()).hasSize(1);
        var bar=result.rows().get(0);
        assertThat(bar.high()).isEqualByComparingTo("115");
        assertThat(bar.close()).isEqualByComparingTo("104");
        System.out.println("E SELECT "+json.writeValueAsString(bar));
    }
}
