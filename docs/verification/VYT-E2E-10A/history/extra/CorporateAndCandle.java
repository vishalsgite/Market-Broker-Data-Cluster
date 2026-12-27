package com.marketdata.historical.coverage;

import com.marketdata.candle.correction.GapImputationService;
import com.marketdata.candle.metrics.MicrometerCandleMetrics;
import com.marketdata.candle.model.*;
import com.marketdata.historical.archive.HistoricalArchiveRecord;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.contractspec.*;
import com.marketdata.referencedata.corporateaction.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.math.BigDecimal;
import java.nio.file.*;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.util.*;
import org.springframework.transaction.support.TransactionTemplate;
import static com.marketdata.historical.coverage.BackfillReplay.*;
import static org.junit.jupiter.api.Assertions.*;

public class CorporateAndCandle {
    static final long TOKEN=50001;
    static final UUID CONTRACT=new UUID(100,TOKEN);
    static final LocalDate TRADE=LocalDate.of(2026,1,5);
    static final TimeFrame MINUTE=TimeFrame.ONE_MINUTE;
    static BigDecimal money(String n){return new BigDecimal(n);}

    static void seed(JdbcTemplate db,CandleBar bar){
        db.update("""
            INSERT INTO market_candles_1m(bucket,instrument_token,timeframe,open_price,high_price,low_price,
                close_price,volume,open_interest,tick_count,is_closed,is_synthetic,data_source,source_provider,
                source_updated_at,canonical_instrument_id)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'LIVE','KITE',?,?)
            """,Timestamp.from(bar.bucketStartTime()),bar.instrumentToken(),bar.timeFrame().getCode(),
            bar.open(),bar.high(),bar.low(),bar.close(),bar.volume(),bar.openInterest(),bar.tickCount(),
            bar.isClosed(),bar.isSynthetic(),Timestamp.from(bar.generatedAt()),CONTRACT);
    }
    static void bars(JdbcTemplate db) throws Exception {
        var source=db.getDataSource();
        initialize(db,"fixture");
        var coverage=new JdbcCoverageLedgerRepository(new NamedParameterJdbcTemplate(source));
        var actual=new CandleBar(TOKEN,OPEN,OPEN.plusSeconds(60),MINUTE,money("104.15"),money("110.85"),
            money("99.95"),money("108.25"),45L,490L,4,true,false,OPEN.plusSeconds(61));
        seed(db,actual);
        var impute=new GapImputationService();
        var synthetic=impute.generateSyntheticGaps(TOKEN,actual,OPEN.plusSeconds(180),MINUTE);
        assertEquals(2,synthetic.size());
        assertTrue(impute.generateSyntheticGaps(TOKEN,actual,OPEN.plusSeconds(60),MINUTE).isEmpty());
        for(int i=0;i<2;i++){
            var b=synthetic.get(i);
            assertEquals(TOKEN,b.instrumentToken());
            assertEquals(MINUTE,b.timeFrame());
            assertTrue(b.isClosed());
            assertTrue(b.isSynthetic());
            assertEquals(OPEN.plusSeconds(60L*(i+1)),b.bucketStartTime());
            assertEquals(OPEN.plusSeconds(60L*(i+2)),b.bucketEndTime());
            assertEquals(0L,b.volume());
            assertEquals(490L,b.openInterest());
            assertEquals(0,b.tickCount());
            for(var px:List.of(b.open(),b.high(),b.low(),b.close()))assertEquals(money("108.25"),px);
            seed(db,b);
        }
        assertEquals(3,db.queryForObject("select count(*) from market_candles_1m",Integer.class));
        assertEquals(2,db.queryForObject("select count(*) from market_candles_1m where is_synthetic",Integer.class));
        assertEquals(List.of(OPEN),coverage.countCandlesForDay(TOKEN,MINUTE,TRADE).coordinates());
        System.out.println("PASS CND-19 service called directly, two synthetic gaps 09:16 and 09:17 IST. OHLC 108.25 OI 490 volume 0 ticks 0. Only 09:15 qualifies.");

        var metrics=new SimpleMeterRegistry();
        var store=repository(source);
        var jdbc=AopTestUtils.getTargetObject(store);
        ReflectionTestUtils.setField(jdbc,"metrics",new MicrometerCandleMetrics(metrics));
        String first="select * from market_candles_1m where bucket=?";
        var original=db.queryForMap(first,Timestamp.from(OPEN));
        assertEquals(16,original.size());
        for(int run=1;run<=2;run++){
            var job=submit(store,run,TOKEN);
            worker(store,job,(k,t,z,i,c,o)->page(k,t)).run();
            assertEquals(BackfillJobState.COMPLETED,store.findJobById(job.jobId()).orElseThrow().state());
            assertEquals(original,db.queryForMap(first,Timestamp.from(OPEN)));
            assertEquals(4,db.queryForObject("select count(*) from market_candles_1m",Integer.class));
            assertEquals(0,db.queryForObject("select count(*) from market_candles_1m where is_synthetic",Integer.class));
            assertEquals(List.of("LIVE","HISTORICAL","HISTORICAL","HISTORICAL"),
                db.queryForList("select data_source from market_candles_1m order by bucket",String.class));
            var quote=db.queryForList("select close_price from market_candles_1m order by bucket",BigDecimal.class);
            assertEquals(List.of(money("108.25"),money("105"),money("98"),money("102")),quote);
            var coords=List.of(OPEN,OPEN.plusSeconds(60),OPEN.plusSeconds(120),OPEN.plusSeconds(180));
            assertEquals(coords,coverage.jobCoordinates(job).stream().sorted().toList());
            assertEquals(coords,coverage.countCandlesForDay(TOKEN,MINUTE,TRADE).coordinates());
            var ledger=db.queryForList("select payload::text from historical_archive_outbox order by bucket_start_time",String.class);
            assertEquals(4,ledger.size());
            var codec=new com.marketdata.config.application.JacksonConfig().objectMapper();
            for(int i=0;i<4;i++){
                var r=codec.readValue(ledger.get(i),HistoricalArchiveRecord.class);
                assertEquals(CONTRACT.toString(),r.canonicalInstrumentId());
                assertEquals("KITE",r.provider());
                assertEquals(TOKEN,r.providerInstrumentToken());
                assertEquals("S1-HISTORICAL-BACKFILL",r.sourceSystem());
                assertEquals(0,r.archiveSequence());
                assertEquals(coords.get(i),r.bucketStartTime());
                assertEquals(coords.get(i).plusSeconds(60),r.bucketEndTime());
                for(var px:List.of(r.open(),r.high(),r.low(),r.close()))assertEquals(prices[i],px.intValueExact());
                assertEquals(100L+i,r.volume());
                assertEquals(0L,r.openInterest());
            }
        }
        assertEquals(2,metrics.get("marketdata.candle.identity.cross_provider_conflict").tag("path","historical").counter().count());
        System.out.println("PASS CND-18 one live row 16 fields unchanged including close 108.25 volume 45 OI 490. Historical 100 volume 100 OI 0 retained. Two former imputed rows replaced. Two jobs kept four archive intents.");
    }
    static void split(JdbcTemplate db) throws Exception {
        db.execute("CREATE TABLE canonical_instruments(canonical_instrument_id uuid PRIMARY KEY)");
        db.update("INSERT INTO canonical_instruments VALUES(?)",CONTRACT);
        for(var migration:List.of("V41__reference_data_foundation","V63__observed_specification_precision"))
            db.execute(Files.readString(Path.of("src/main/resources/db/migration/"+migration+".sql")));
        var named=new NamedParameterJdbcTemplate(db);
        var tx=new TransactionTemplate(new DataSourceTransactionManager(db.getDataSource()));
        var actions=new CorporateActionController(new JdbcCorporateActionRepository(named));
        var spec=new JdbcInstrumentContractSpecHistoryRepository(named);
        var publication=Instant.parse("2026-01-02T04:00:00.123456Z");
        var boundary=TRADE.atStartOfDay(ZoneId.of("Asia/Kolkata")).toInstant();
        var notice=new CorporateActionImportRequest(CONTRACT,CorporateActionType.STOCK_SPLIT,publication.minusSeconds(60),
            publication,TRADE,TRADE.plusDays(1),null,TRADE,null,null,2,1,"SYNTHETIC","fixture:split","reference-v1");
        var before=tx.execute(t->actions.importAction(notice).getBody());
        var again=tx.execute(t->actions.importAction(notice).getBody());
        assertEquals(before,again);
        assertEquals(1,before.revision());
        assertEquals(1,db.queryForObject("SELECT count(*) FROM corporate_actions",Integer.class));
        assertTrue(actions.findActiveAsOf(CONTRACT,publication.minusNanos(1000)).getBody().isEmpty());
        assertEquals(List.of(before),actions.findActiveAsOf(CONTRACT,publication).getBody());
        assertEquals(TRADE,before.effectiveDate());
        assertEquals(2,before.ratioNumerator());
        assertEquals(1,before.ratioDenominator());
        // Two independent, dated master witnesses. The broker does not compute a tick from the split ratio.
        tx.executeWithoutResult(t->{
            spec.appendIfChanged(CONTRACT,ProviderName.KITE,"50001",1,money("0.05"),ContractTradingStatus.ACTIVE,"INR",
                publication.minusSeconds(3600),"fixture:pre");
            spec.appendIfChanged(CONTRACT,ProviderName.KITE,"50001",1,money("0.10"),ContractTradingStatus.ACTIVE,"INR",
                boundary,"fixture:post");
            spec.appendIfChanged(CONTRACT,ProviderName.KITE,"50001",1,money("0.10"),ContractTradingStatus.ACTIVE,"INR",
                boundary.plusSeconds(1),"fixture:post");
        });
        assertEquals(2,spec.history(CONTRACT,ProviderName.KITE).size());
        for(var at:List.of(publication,boundary.minusNanos(1),boundary,boundary.plusSeconds(1))){
            var selected=spec.resolveAsOf(CONTRACT,ProviderName.KITE,at).orElseThrow();
            assertEquals(0,selected.tickSize().compareTo(at.isBefore(boundary)?money("0.05"):money("0.10")));
            assertEquals(at.isBefore(boundary)?1:2,selected.recordVersion());
            assertEquals(List.of(selected),spec.resolveObservedBatch(List.of(CONTRACT),ProviderName.KITE,at));
        }
        var early=actions.findActiveAsOf(CONTRACT,publication.minusNanos(1)).getBody();
        System.out.println("ID-28 split count 1 at publication, 0 at one microsecond before, dated specs 0.05/0.10, one nanosecond early rows="+early.size());
        assertTrue(early.isEmpty(),"Split must not be known 1 ns before publication");
    }
    public static void main(String[] args) throws Exception{
        try(var pg=EmbeddedPostgres.builder().start()){
            var db=new JdbcTemplate(pg.getPostgresDatabase());
            bars(db);
            split(db);
        }
    }
}
