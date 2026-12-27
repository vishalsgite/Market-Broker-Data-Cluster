package com.marketdata.historical.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.instrument.canonical.HistoricalContracts;
import com.marketdata.instrument.canonical.ProviderName;
import java.nio.file.*;
import java.sql.*;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.*;
import static com.marketdata.historical.archive.ArchiveVintageTest.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.util.ReflectionTestUtils.invokeMethod;

public class BulkInterrupted {
    static final String APPLY="SELECT import_dhan_charts(?::jsonb,true)::text";
    static void interrupt(Lab f,String payload) throws Exception {
        // Only row two can block on this private lock, and only after row one is visible to the importer.
        f.db.execute("""
            CREATE FUNCTION pause_midway() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.security_id=112 THEN
                    IF NOT EXISTS (SELECT FROM dhan_chart_approval WHERE security_id=111 AND instrument_token=50001) THEN
                        RAISE EXCEPTION 'Missing earlier row';
                    END IF;
                    PERFORM pg_advisory_xact_lock(61432);
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER pause_midway BEFORE INSERT ON dhan_chart_approval FOR EACH ROW EXECUTE FUNCTION pause_midway();
            """);
        try(var executor=Executors.newVirtualThreadPerTaskExecutor();
            var controller=f.db.getDataSource().getConnection();
            var write=f.db.getDataSource().getConnection();
            var hold=controller.createStatement();
            var cmd=write.prepareStatement(APPLY)){
            controller.setAutoCommit(false);
            write.setAutoCommit(false);
            hold.execute("select pg_advisory_xact_lock(61432)");
            int pid;
            try(var pidQuery=write.createStatement();var result=pidQuery.executeQuery("SELECT pg_backend_pid()")){
                assertTrue(result.next());
                pid=result.getInt(1);
            }
            cmd.setQueryTimeout(50);
            cmd.setString(1,payload);
            var importer=executor.submit(()->{
                try(var result=cmd.executeQuery()){
                    assertTrue(result.next());
                    return "Unexpected success "+result.getString(1);
                }catch(SQLException failure){ return failure.getSQLState(); }
            });
            try {
                long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(20);
                while(!f.db.queryForObject("""
                    SELECT EXISTS(SELECT FROM pg_locks WHERE pid=? AND locktype='advisory'
                                   AND objid=61432 AND NOT granted)
                    """,Boolean.class,pid)){
                    assertFalse(importer.isDone());
                    assertTrue(System.nanoTime()<deadline,"import did not reach the second row");
                    Thread.sleep(20);
                }
                assertEquals(0,f.db.queryForObject("SELECT count(*) FROM dhan_chart_approval",Integer.class));
                cmd.cancel();
                assertEquals("57014",importer.get(15,TimeUnit.SECONDS));
                write.rollback();
            } finally {
                controller.rollback();
            }
        }
        assertEquals(0,f.db.queryForObject("SELECT count(*) FROM dhan_chart_approval",Integer.class));
    }
    public static void main(String[] args)throws Exception {
        try(var f=new Lab()){
            HistoricalContracts history=invokeMethod(ArchiveVintageTest.class,"upgrade",f);
            for(String file:List.of("V61__dhan_acquisition","V64__hybrid_reference_and_chart_batch"))
                f.db.execute(Files.readString(Path.of("src/main/resources/db/migration/"+file+".sql")));
            UUID run=invokeMethod(ArchiveVintageTest.class,"snapshot",f,START.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate(),false);
            var payload=f.db.queryForObject("""
                SELECT jsonb_agg(to_jsonb(p) || jsonb_build_object('evidence_ref','reviewed-for-test',
                    'valid_from',greatest(valid_from,?::timestamptz),
                    'valid_to',least(valid_to,?::timestamptz)) ORDER BY activation)::text
                FROM prepare_dhan_charts(?) p WHERE instrument_token=50001 AND candidates=1
                    AND valid_from < ? AND valid_to > ?
                """,String.class,Timestamp.from(START),Timestamp.from(END),run,Timestamp.from(END),Timestamp.from(START));
            var mapper=new ObjectMapper();
            var inputs=mapper.readTree(payload);
            assertEquals(2,inputs.size());
            assertEquals(111,inputs.at("/0/security_id").asInt());
            assertEquals(112,inputs.at("/1/security_id").asInt());
            interrupt(f,payload);
            assertTrue(history.resolve(ProviderName.DHAN,TOKEN,START,SWITCH).isEmpty());
            assertTrue(history.resolve(ProviderName.DHAN,TOKEN,SWITCH,END).isEmpty());
            String projection="""
                SELECT instrument_token,security_id,exchange_segment,valid_from,valid_to,evidence_ref,dhan_run,approved_at
                FROM dhan_chart_approval ORDER BY valid_from
                """;
            var retry=mapper.readTree(f.db.queryForObject(APPLY,String.class,payload));
            assertTrue(retry.get("applied").asBoolean());
            assertEquals(2,retry.get("inserted").asInt());
            assertEquals(0,retry.get("duplicates").asInt());
            assertEquals(0,retry.get("errors").size());
            var rows=f.db.queryForList(projection);
            assertEquals(2,rows.size());
            for(int i=0;i<2;i++){
                var row=rows.get(i);
                assertEquals(50001L,row.get("instrument_token"));
                assertEquals(111L+i,row.get("security_id"));
                assertEquals("NSE_FNO",row.get("exchange_segment"));
                assertEquals(Timestamp.from(i==0?START:SWITCH),row.get("valid_from"));
                assertEquals(Timestamp.from(i==0?SWITCH:END),row.get("valid_to"));
                assertEquals("reviewed-for-test",row.get("evidence_ref"));
                assertEquals(run,row.get("dhan_run"));
                assertNotNull(row.get("approved_at"));
            }
            var duplicate=mapper.readTree(f.db.queryForObject(APPLY,String.class,payload));
            assertEquals(0,duplicate.get("inserted").asInt());
            assertEquals(2,duplicate.get("duplicates").asInt());
            assertEquals(rows,f.db.queryForList(projection));
            assertTrue(history.resolve(ProviderName.DHAN,TOKEN,START,SWITCH).isPresent());
            assertTrue(history.resolve(ProviderName.DHAN,TOKEN,SWITCH,END).isPresent());
            assertTrue(history.resolve(ProviderName.DHAN,TOKEN,START,END).isEmpty());
            System.out.println("PASS HIS-14 second-row lock witnessed first approval, external visibility 0. PostgreSQL cancel 57014. Rolled back 0 approvals. Retry 2 inserted then 2 duplicate-safe, exact 8 fields per approval. No cross-period grant.");
        }
    }
}
