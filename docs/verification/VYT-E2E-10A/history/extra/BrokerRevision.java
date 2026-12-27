package com.marketdata.historical.archive;

import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.canonical.HistoricalContracts;
import com.marketdata.instrument.service.MasterOverlapTest;
import com.marketdata.dhan.HybridHistory;
import java.math.BigDecimal;
import java.util.UUID;
import static com.marketdata.historical.archive.ArchiveVintageTest.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.util.ReflectionTestUtils.invokeMethod;

public class BrokerRevision {
    public static void main(String[] args) throws Exception {
        try (var f = new Lab()) {
            HistoricalContracts history = invokeMethod(ArchiveVintageTest.class, "upgrade", f);
            var codec = new com.marketdata.config.application.JacksonConfig().objectMapper();
            var charts = new HybridHistory(f.db, history, codec, com.marketdata.historical.HistoricalTestProperties.create());
            var ref = MasterOverlapTest.expected(1);
            var interval = HistoricalInterval.MINUTE;
            var initial = new HistoricalCandleRecord(TOKEN,START,START.plusSeconds(60),interval,
                BigDecimal.valueOf(100),BigDecimal.valueOf(110),BigDecimal.valueOf(90),BigDecimal.valueOf(102),5000,0L,"KITE");
            f.publisher.publishCandleOrThrow(initial, JOB, CHUNK);
            var old = charts.fixed(TOKEN,ref,interval,START,false,null).kite();
            assertEquals("AVAILABLE",old.status());
            var bar = old.original();
            assertEquals(102,bar.close().intValueExact());
            assertNull(bar.knownAt());
            var dayAfter = bar.ingestedAt().plusSeconds(86400);
            var amended = new HistoricalArchiveRecord(bar.schemaVersion(),UUID.randomUUID(),ref.toString(),"KITE",
                TOKEN,bar.exchange(),bar.segment(),bar.tradingSymbol(),interval.name(),START,START.plusSeconds(60),
                bar.open(),bar.high(),bar.low(),BigDecimal.valueOf(105),5000,0L,
                UUID.randomUUID(),UUID.randomUUID(),dayAfter.plusMillis(50),bar.sourceSystem(),1,dayAfter);
            var id = HistoricalArchiveRecord.computeLogicalEventId(ref.toString(),"KITE",interval.name(),START,bar.sourceSystem(),1);
            f.outbox.insertPending(amended);
            f.outbox.insertPending(amended);
            var rows = f.db.queryForList("SELECT payload::text FROM historical_archive_outbox ORDER BY revision",String.class);
            assertEquals(2,rows.size());
            var original = codec.readValue(rows.getFirst(),HistoricalArchiveRecord.class);
            var revision = codec.readValue(rows.getLast(),HistoricalArchiveRecord.class);
            assertEquals(102,original.close().intValueExact());
            assertEquals(105,revision.close().intValueExact());
            assertEquals(dayAfter,revision.knownAt());
            assertEquals(1,revision.archiveSequence());
            assertEquals(102,charts.fixed(TOKEN,ref,interval,START,false,old.event()).kite().original().close().intValueExact());
            assertEquals("UNRELATED_REVISION",charts.fixed(TOKEN,ref,interval,START,false,id).status());
            assertEquals(old.event(),charts.fixed(TOKEN,ref,interval,START,false,null).selectedEvent());
            var changed = new HistoricalCandleRecord(TOKEN,START,START.plusSeconds(60),interval,
                bar.open(),bar.high(),bar.low(),BigDecimal.valueOf(105),5000,0L,"KITE");
            var failure = assertThrows(IllegalStateException.class,()->f.publisher.publishCandleOrThrow(changed,JOB,CHUNK));
            assertTrue(failure.getMessage().contains("Archive financial or identity conflict"));
            assertEquals("CONFLICT",charts.fixed(TOKEN,ref,interval,START,false,old.event()).status());
            assertEquals(1, f.db.queryForObject("SELECT count(*) FROM historical_archive_conflict",Integer.class));
            System.out.println("HIS-30 SQL rev0/1 102/105, next-day knownAt only rev1, fixed read rev1 UNRELATED_REVISION, ordinary changed backfill rev0 CONFLICT. Explicit live corrections verified separately.");
        }
    }
}
