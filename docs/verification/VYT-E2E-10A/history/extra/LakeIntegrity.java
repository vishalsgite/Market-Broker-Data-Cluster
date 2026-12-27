package com.marketdata.datalake.job;

import java.math.*;
import java.time.*;
import java.nio.file.*;
import java.util.*;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.parquet.Parquet;
import static org.junit.jupiter.api.Assertions.*;

public class LakeIntegrity {
    static final OffsetDateTime START=OffsetDateTime.parse("2024-01-02T03:45:00Z");
    static final String ID="CANON-SYNTH";
    static final String[] PRICES={"100.1234","105.2500","98.0001","102.2555"};

    static DataFile write(Table table,List<Record> rows) throws Exception {
        var spec=table.spec();
        var key=new PartitionKey(spec,table.schema());
        key.partition(new org.apache.iceberg.data.InternalRecordWrapper(table.schema().asStruct()).wrap(rows.getFirst()));
        var out=table.io().newOutputFile(table.location()+"/data/"+UUID.randomUUID()+".parquet");
        DataWriter<Record> writer=Parquet.writeData(out).schema(table.schema())
            .metricsConfig(org.apache.iceberg.MetricsConfig.forTable(table))
            .createWriterFunc(GenericParquetWriter::create).withSpec(spec).withPartition(key).build();
        try(writer){ for(var r:rows)writer.write(r); }
        return writer.toDataFile();
    }
    static List<IcebergHistoricalQueryReader.QueryRow> read(Table t,Long snapshot) {
        var result=IcebergHistoricalQueryReader.query(t,new IcebergHistoricalQueryReader.QuerySpec(
            ID,"1m",START.toInstant(),START.plusMinutes(2).toInstant(),"KITE",snapshot,10));
        assertFalse(result.truncated());
        if(snapshot!=null)assertEquals(snapshot,result.resolvedSnapshotId());
        return result.rows();
    }
    static void verifyRaw(Table table,List<Record> input) throws Exception {
        int count=0;
        var found=new HashSet<String>();
        try(var reader=org.apache.iceberg.data.IcebergGenerics.read(table).build()){
            for(var row:reader){
                var id=(String)row.getField("record_id");
                assertTrue(found.add(id));
                var expected=input.stream().filter(r->id.equals(r.getField("record_id"))).findFirst().orElseThrow();
                for(var field:table.schema().columns()){
                    String name=field.name();
                    if(expected.getField(name) instanceof BigDecimal d)
                        assertEquals(0,d.compareTo((BigDecimal)row.getField(name)),name);
                    else assertEquals(expected.getField(name),row.getField(name),name);
                }
                count++;
            }
        }
        assertEquals(input.size(),count);
    }
    @SuppressWarnings("unchecked")
    public static void main(String[] args) throws Exception {
        var harness=new IcebergHistoricalQueryReaderTest();
        harness.tempDir=Files.createTempDirectory(Path.of("..").toRealPath(),"isolated-table-");
        var setup=harness.getClass().getDeclaredMethod("bootstrapTable");
        setup.setAccessible(true);
        var table=(Table)setup.invoke(harness);
        var row=harness.getClass().getDeclaredMethod("row",org.apache.iceberg.Schema.class,String.class,
            String.class,OffsetDateTime.class,BigDecimal.class,long.class);
        row.setAccessible(true);
        var source=new ArrayList<Record>();
        for(int i=0;i<2;i++){
            var record=(Record)row.invoke(null,table.schema(),ID,"KITE",START.plusMinutes(i),BigDecimal.valueOf(100),i*45L);
            int p=0;
            for(var f:List.of("open","high","low","close"))record.setField(f,new BigDecimal(PRICES[p++]));
            record.setField("open_interest",i==0?0L:null);
            record.setField("ingested_at",START.plusMinutes(i+1));
            source.add(record);
        }
        var first=write(table,List.of(source.getFirst()));
        table.newAppend().appendFile(first).commit();
        table.refresh();
        long prior=table.currentSnapshot().snapshotId();
        var second=write(table,List.of(source.getLast()));
        assertThrows(java.io.IOException.class,()->{
            var transaction=table.newTransaction();
            transaction.newAppend().appendFile(second).commit();
            throw new java.io.IOException("synthetic fault before commitTransaction");
        });
        table.refresh();
        assertEquals(prior,table.currentSnapshot().snapshotId());
        assertEquals(1,read(table,null).size());
        table.newAppend().appendFile(second).commit();
        table.refresh();
        long full=table.currentSnapshot().snapshotId();
        assertEquals(1,read(table,prior).size());
        var before=read(table,full);
        assertEquals(2,before.size());
        verifyRaw(table,source);
        System.out.println("PASS LAKE-08 LAKE-13 uncommitted append hidden, snapshot pins return one then two");
        var merged=write(table,source);
        table.newRewrite().rewriteFiles(Set.of(first,second),Set.of(merged)).commit();
        table.refresh();
        IcebergCompactionJob.rewriteManifestsIfEnabled(table,true);
        table.refresh();
        assertEquals(before,read(table,null));
        assertEquals(1,read(table,prior).size());
        verifyRaw(table,source);
        System.out.println("PASS LAKE-10 two files replaced by one, original and current snapshots verified against raw inputs");
        var parquet=ParquetExportWriter.writeParquet(read(table,null),ID);
        var recover=ParquetExportWriterTest.class.getDeclaredMethod("readAll",Path.class);
        recover.setAccessible(true);
        var out=(List<Record>)recover.invoke(null,parquet);
        assertEquals(2,out.size());
        for(int i=0;i<2;i++){
            var x=out.get(i);
            assertEquals(ID,x.getField("canonical_instrument_id"));
            assertEquals("KITE",x.getField("provider"));
            assertEquals("1m",x.getField("timeframe"));
            assertEquals(1704167100000L+60000L*i,x.getField("bucket_start_time"));
            assertEquals(1704167160000L+60000L*i,x.getField("bucket_end_time"));
            int p=0;
            for(var f:List.of("open","high","low","close"))assertEquals(new BigDecimal(PRICES[p++]),x.getField(f));
            assertEquals(i*45L,x.getField("volume"));
            assertEquals(i==0?0L:null,x.getField("open_interest"));
        }
        System.out.println("PASS LAKE-15 22 fields 11 per export row including zero and absent OI, OHLC 4 decimals");
        var path=Path.of(java.net.URI.create(merged.location())).toRealPath();
        assertTrue(path.startsWith(harness.tempDir.toRealPath()));
        Files.writeString(path,"synthetic-corruption",StandardOpenOption.TRUNCATE_EXISTING);
        var error=assertThrows(RuntimeException.class,()->read(table,null));
        assertEquals(before,read(table,full));
        System.out.println("PASS LAKE-09 corrupted merged parquet raises "+error.getClass().getSimpleName()+" while prior snapshot remains readable");
    }
}