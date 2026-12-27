package com.marketdata.historical.coverage;

import com.marketdata.historical.archive.*;
import com.marketdata.historical.backfill.BackfillWorker;
import com.marketdata.historical.client.*;
import com.marketdata.historical.model.*;
import com.marketdata.historical.repository.*;
import com.marketdata.instrument.canonical.*;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import javax.sql.DataSource;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.*;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import static org.junit.jupiter.api.Assertions.*;

public class BackfillReplay {
    static final Instant OPEN=Instant.parse("2026-01-05T03:45:00Z");
    static final UUID JOB=new UUID(1,1);
    static final HistoricalInterval MIN=HistoricalInterval.MINUTE;
    static final List<HistoricalChunkWindow> WINDOWS=List.of(
        new HistoricalChunkWindow(new UUID(2,1),0,OPEN,OPEN.plusSeconds(120)),
        new HistoricalChunkWindow(new UUID(2,2),1,OPEN.plusSeconds(120),OPEN.plusSeconds(240)));
    static final int[] prices={100,105,98,102};
    static HistoricalCandleRecord row(long key,int slot,int delta){
        var t=OPEN.plusSeconds(slot*60L);
        var px=BigDecimal.valueOf(prices[slot]+delta);
        return new HistoricalCandleRecord(key,t,t.plusSeconds(60),MIN,px,px,px,px,100+slot,0L,"KITE");
    }
    // Isolate the mapping boundary. ArchiveVintageTest independently covers dated mapping on real masters.
    static HistoricalBackfillRepository repository(DataSource source) {
        var bindings=(CanonicalInstrumentMappingService)Proxy.newProxyInstance(
                BackfillReplay.class.getClassLoader(),new Class<?>[]{CanonicalInstrumentMappingService.class},
                (proxy,method,args)->{
                    assertEquals("historicalCoverage",method.getName());
                    assertEquals(ProviderName.KITE,args[0]);
                    long token=(long)args[1];
                    assertTrue(token>=50001 && token<=50005);
                    var id=new UUID(100,token);
                    var approved=new CanonicalInstrument(id,InstrumentClass.EQUITY,"EQ"+token,null,null,null,
                        "NSE","EQ",1,new BigDecimal("0.05"),"EQ"+token,CanonicalInstrumentStatus.ACTIVE,
                        LocalDate.of(2025,1,1),null,OPEN,OPEN);
                    return new MappingCoverageResult(MappingCoverageStatus.FULLY_RESOLVED,id,List.of(id),
                        new HistoricalContracts.Selection(approved,null,List.of()));
                });
        var jdbc = new NamedParameterJdbcTemplate(source);
        var outbox = new JdbcHistoricalArchiveOutboxRepository(jdbc,
                new com.marketdata.config.application.JacksonConfig().objectMapper());
        var recorder = new HistoricalArchiveEventPublisher(bindings,null,null,outbox,null);
        var target = new JdbcHistoricalBackfillRepository(jdbc,bindings,null,null,recorder);
        var proxy = new ProxyFactory(target);
        proxy.addAdvice(new TransactionInterceptor(new DataSourceTransactionManager(source),
                new AnnotationTransactionAttributeSource()));
        return (HistoricalBackfillRepository)proxy.getProxy();
    }
    static BackfillJobProgress submit(HistoricalBackfillRepository store,int index,long key){
        var submission=new BackfillJobProgress(new UUID(1,index),key,"EQ"+key,false,MIN,OPEN,OPEN.plusSeconds(240),
                2,0,0,BackfillJobState.SUBMITTED,null,OPEN,OPEN,"KITE");
        store.createJob(submission);
        return submission;
    }
    static BackfillWorker worker(HistoricalBackfillRepository r,BackfillJobProgress j,HistoricalDataProvider p) {
        return new BackfillWorker(j,WINDOWS.stream().map(w->new HistoricalChunkWindow(
                UUID.randomUUID(),w.sequenceIndex(),w.fromTimestamp(),w.toTimestamp())).toList(),p,r,false,0);
    }
    static List<HistoricalCandleRecord> page(long key,Instant t){
        int first=t.equals(OPEN)?0:2;
        return List.of(row(key,first,0),row(key,first+1,0));
    }
    static void initialize(JdbcTemplate db,String id) throws Exception {
        db.execute("""
            CREATE TABLE market_candles_1m (
                bucket timestamptz, instrument_token bigint, timeframe text, open_price numeric, high_price numeric,
                low_price numeric, close_price numeric, volume bigint, open_interest bigint, tick_count bigint,
                is_closed boolean, is_synthetic boolean, data_source text, source_provider text,
                source_updated_at timestamptz, canonical_instrument_id uuid, PRIMARY KEY(bucket,instrument_token,timeframe));
            CREATE TABLE scratch_marker (id text PRIMARY KEY)
            """);
        db.update("INSERT INTO scratch_marker VALUES (?)",id);
        for(String mig:List.of("V6__historical_backfill_and_archive","V31__historical_backfill_job_provider",
                "V34__historical_backfill_archive_publication_counters","V38__historical_archive_outbox",
                "V58__archive_origin_and_conflict","V59__archive_claim_generation"))
            db.execute(Files.readString(Path.of("src/main/resources/db/migration/"+mig+".sql")));
        db.execute("""
            ALTER TABLE historical_backfill_jobs ADD COLUMN is_derivative BOOLEAN NOT NULL DEFAULT FALSE;
            CREATE UNIQUE INDEX historical_chunk_executions_job_window_uidx
            ON historical_chunk_executions(job_id,chunk_start_time,chunk_end_time)
            """);
    }
    public static void main(String[] args) throws Exception {
        if(args.length==2) {
            var source=new org.postgresql.ds.PGSimpleDataSource();
            source.setServerNames(new String[]{"127.0.0.1"});
            source.setPortNumbers(new int[]{Integer.parseInt(args[0])});
            source.setDatabaseName("postgres");
            source.setUser("postgres");
            assertEquals(args[1],new JdbcTemplate(source).queryForObject("SELECT id FROM scratch_marker",String.class));
            var r=repository(source);
            worker(r,r.findJobById(JOB).orElseThrow(),(k,t,z,i,c,o)->{
                if(t.isAfter(OPEN)) {
                    assertEquals(1,r.findSuccessfulChunks(JOB).size());
                    Runtime.getRuntime().halt(37);
                }
                return page(k,t);
            }).run();
            fail("Unreachable");
        }
        try(var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").start()){
            var source=pg.getPostgresDatabase();
            var db=new JdbcTemplate(source);
            var marker=UUID.randomUUID().toString();
            initialize(db,marker);
            submit(repository(source),1,50001);
            var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx102m","-XX:+UseSerialGC","@../cp.args",BackfillReplay.class.getName(),
                Integer.toString(pg.getPort()),marker).inheritIO().start();
            assertTrue(child.waitFor(70,TimeUnit.SECONDS));
            assertEquals(37,child.exitValue());
            var store=repository(source);
            var job=store.findJobById(JOB).orElseThrow();
            assertEquals(1,job.completedChunks());
            assertEquals(2,job.totalCandlesPersisted());
            assertEquals(2,db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
            var admitted=new ArrayList<Instant>();
            var resumer=worker(store,job,(k,t,z,i,c,o)->{admitted.add(t); return page(k,t);});
            resumer.run();
            resumer.run();
            assertEquals(List.of(OPEN.plusSeconds(120)),admitted);
            assertEquals(4,store.findJobById(JOB).orElseThrow().totalCandlesPersisted());
            var again=submit(store,2,50001);
            worker(store,again,(k,t,z,i,c,o)->page(k,t)).run();
            var archive=new JdbcCoverageLedgerRepository(new NamedParameterJdbcTemplate(source));
            for(var q:List.of(again,job))
                assertEquals(List.of(OPEN,OPEN.plusSeconds(60),OPEN.plusSeconds(120),OPEN.plusSeconds(180)),
                        archive.jobCoordinates(q).stream().sorted().toList());
            assertEquals(4,db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
            assertEquals(List.of(100,105,98,102),db.queryForList(
                "SELECT close_price FROM market_candles_1m ORDER BY bucket",Integer.class));
            System.out.println("PASS HIS-27 HIS-32 child halt after 2, resumed 2, re-run job origin links only. Four prices and four intents.");

            var ready=new CountDownLatch(1);
            var release=new CountDownLatch(1);
            var older=submit(store,3,50002);
            var newer=submit(store,4,50002);
            try(var pool=Executors.newVirtualThreadPerTaskExecutor()) {
                var run=pool.submit(worker(store,older,(k,t,z,i,c,o)->{
                    if(t.equals(OPEN)) {
                        ready.countDown();
                        try {assertTrue(release.await(30,TimeUnit.SECONDS));}
                        catch(InterruptedException e){throw new AssertionError(e);}
                        return List.of(row(k,0,7),row(k,1,0));
                    }
                    return page(k,t);
                }));
                try {
                    assertTrue(ready.await(10,TimeUnit.SECONDS));
                    worker(repository(source),newer,(k,t,z,i,c,o)->page(k,t)).run();
                } finally {release.countDown();}
                run.get(35,TimeUnit.SECONDS);
            }
            assertEquals(BackfillJobState.COMPLETED,store.findJobById(newer.jobId()).orElseThrow().state());
            assertEquals(BackfillJobState.PARTIALLY_FAILED,store.findJobById(older.jobId()).orElseThrow().state());
            assertEquals(List.of(100,105,98,102),db.queryForList(
                "SELECT close_price FROM market_candles_1m WHERE instrument_token=50002 ORDER BY bucket",Integer.class));
            assertEquals(1,db.queryForObject("SELECT count(*) FROM historical_archive_conflict",Integer.class));
            assertEquals(4,db.queryForObject("SELECT count(*) FROM historical_archive_outbox WHERE instrument_token=50002",Integer.class));
            System.out.println("PASS HIS-28 stale 107 denied after 100 at same bucket. One quarantined conflict. Remaining coordinates 105/98/102 intact.");

            var gap=submit(store,5,50003);
            worker(store,gap,(k,t,z,i,c,o)->t.equals(OPEN)?List.of(row(k,0,0)):page(k,t)).run();
            var coords=archive.jobCoordinates(gap).stream().sorted().toList();
            assertEquals(List.of(OPEN,OPEN.plusSeconds(120),OPEN.plusSeconds(180)),coords);
            var session=new com.marketdata.calendar.model.TradingSessionWindow(LocalDate.of(2026,1,5),
                    com.marketdata.calendar.model.MarketSegment.NSE_EQUITY,
                    com.marketdata.calendar.model.MarketSessionState.REGULAR_TRADING,
                    LocalTime.of(9,0),LocalTime.of(9,15),LocalTime.of(9,15),LocalTime.of(9,19),LocalTime.of(9,19),true);
            var grid=HistoricalCoverageGapDetectionService.compare(session,com.marketdata.candle.model.TimeFrame.ONE_MINUTE,
                    CandleDayCount.observed(coords));
            assertEquals(List.of(OPEN.plusSeconds(60)),grid.missing());
            assertFalse(grid.complete());
            System.out.println("PASS HIS-26 synthetic response omitted 09:16 IST. Three supplied rows all retained. Only missing coordinate 09:16.");

            var first=submit(store,6,50004);
            var second=submit(store,7,50005);
            worker(store,first,(k,t,z,i,c,o)->{throw new HistoricalClientException(t.equals(OPEN)?"429":"timeout",null,true);}).run();
            worker(store,second,(k,t,z,i,c,o)->page(k,t)).run();
            assertEquals(2,store.findFailedChunks(first.jobId()).size());
            assertEquals(BackfillJobState.FAILED,store.findJobById(first.jobId()).orElseThrow().state());
            assertEquals(BackfillJobState.COMPLETED,store.findJobById(second.jobId()).orElseThrow().state());
            assertEquals(4,archive.jobCoordinates(second).size());
            System.out.println("PASS HIS-29 429 + timeout on two chunks exhausted, independently authorized job completed.");
        }
    }
}
