from pathlib import Path
target=Path(__file__).parent
def source(cls):
    return next(Path("src/test/java").rglob(cls+".java")).read_text("utf-8")
v=source("ArchiveVintageTest").replace("class ArchiveVintageTest {","class HistoricalChecks {")
anchor='snapshot(f,now,false,"REASSIGNED");'
assert v.count(anchor)==1
v=v.replace(anchor, """new HistoricalArchiveOutboxDispatcher(f.outbox, LedgerBridge.kafka, ArchiveGate.CONFIG,3,5,30).sweepPending();
                assertEquals("PUBLISHED",f.db.queryForObject("SELECT status FROM historical_archive_outbox",String.class));
                """+anchor)
r=source("RollingOptionIngestionPostgresTest").replace("class RollingOptionIngestionPostgresTest {","public class RelativeChecks {")
r=r[:r.rindex('}')]+"""
 public static void check() throws Exception {
     startPostgresAndMigrate();
     try {
         var x=new RelativeChecks();
         x.setUp();
         x.vendorEnvelopeFlowsThroughTheWorkerToStoredSeriesAndArchiveIntent();
         x.jdbc.update("UPDATE rolling_option_publication_outbox SET last_attempt_at=now()-interval '3 minutes'");
         new RollingOptionOutboxDispatcher(x.outboxRepository,com.marketdata.historical.archive.LedgerBridge.kafka,
             new com.marketdata.config.kafka.KafkaTopicProperties("t","m","d","e"),3,5,30).sweepPending();
         assertEquals("PUBLISHED",x.jdbc.queryForObject("SELECT status FROM rolling_option_publication_outbox",String.class));
     } finally {stopPostgres();}
 }
}
"""
for name,value in [("RelativeChecks",r),("HistoricalChecks",v)]:
    (target.parent/(name+".java")).write_text(value,encoding="utf-8")
