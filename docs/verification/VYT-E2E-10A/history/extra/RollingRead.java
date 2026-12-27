package com.marketdata.datalake.job;

import java.nio.file.*;
import java.util.*;
import java.time.*;
import java.math.*;
import com.marketdata.datalake.serde.*;
import com.marketdata.datalake.sink.ArchiveRollingOptionRecordRowConverter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.util.Collector;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.Table;
import static org.junit.jupiter.api.Assertions.*;

public class RollingRead {
    public static void main(String[] args) throws Exception {
        var schema=new RollingOptionArchiveRecordDeserializationSchema();
        var records=new ArrayList<RollingOptionParsedEnvelope>();
        schema.deserialize(new ConsumerRecord<byte[],byte[]>("marketdata.historical.rolling-option-archive",
            0,0L,null,Files.readAllBytes(Path.of("../rolling-record.json"))),new Collector<RollingOptionParsedEnvelope>() {
            public void collect(RollingOptionParsedEnvelope s){records.add(s);}
            public void close(){}
        });
        assertEquals(1,records.size());
        assertTrue(records.get(0).isValid(),()->String.valueOf(records.get(0).dlqEvent()));
        var original=records.get(0).record();
        var row=ArchiveRollingOptionRecordRowConverter.toRow(original);
        var harness=new IcebergRollingOptionHistoricalQueryReaderTest();
        harness.tempDir=Files.createTempDirectory(Path.of("..").toAbsolutePath(),"iceberg");
        var setup=harness.getClass().getDeclaredMethod("bootstrapTable");
        setup.setAccessible(true);
        var table=(Table)setup.invoke(harness);
        var names=table.schema().columns();
        assertEquals(names.size(),row.getArity());
        var data=GenericRecord.create(table.schema());
        for(int i=0;i<names.size();i++){
            var v=row.getField(i);
            if(v instanceof Instant instant) v=OffsetDateTime.ofInstant(instant,ZoneOffset.UTC);
            if(v instanceof BigDecimal decimal) v=decimal.setScale(((org.apache.iceberg.types.Types.DecimalType)names.get(i).type()).scale());
            data.setField(names.get(i).name(),v);
        }
        var append=harness.getClass().getDeclaredMethod("append",Table.class,List.class);
        append.setAccessible(true);
        append.invoke(harness,table,List.of(data));
        table.refresh();
        var start=Instant.ofEpochSecond(1704081600);
        var query=new IcebergRollingOptionHistoricalQueryReader.QuerySpec(
            original.getRollingSeriesId(),start,start.plusSeconds(301),table.currentSnapshot().snapshotId(),50);
        var result=IcebergRollingOptionHistoricalQueryReader.query(table,query);
        assertEquals(1,result.rows().size());
        var r=result.rows().get(0);
        assertEquals("DHAN",r.sourceProvider());
        assertEquals("13",r.underlyingSecurityId());
        assertEquals("CE",r.optionType());
        assertEquals("ATM",r.strikeLabel());
        assertNull(r.actualStrike());
        assertEquals(5,r.intervalMinutes());
        assertEquals(start.toEpochMilli(),r.observationEpochMillis());
        assertEquals("126.25",r.close().stripTrailingZeros().toPlainString());
        assertEquals("18.1234",r.impliedVolatility().stripTrailingZeros().toPlainString());
        System.out.println("PASS ROLL-10 read_committed bytes -> Flink serde + row converter -> test Iceberg append -> pinned snapshot "+result.resolvedSnapshotId()+" CE ATM 126.25 IV 18.1234");
    }
}