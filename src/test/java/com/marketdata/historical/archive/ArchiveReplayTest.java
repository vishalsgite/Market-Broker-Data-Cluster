package com.marketdata.historical.archive;

import com.marketdata.config.application.JacksonConfig;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ArchiveReplayTest {
    static final Instant EVENT=Instant.parse("2026-11-11T04:30:00Z");
    static final int SERIES=2500;
    static final long SEED=20261224L;
    static final String[] CONTRACTS={"NIFTY","INDIA VIX","EQUITY","FUT-E1","25000CE-E1",
            "25000PE-E1","25500PE-E2","25500CE-E2"};
    static final String[] SEGMENTS={"INDICES","INDICES","NSE","NFO-FUT","NFO-OPT","NFO-OPT","NFO-OPT","NFO-OPT"};
    static final String LIVE="S1-LIVE-NORMAL", CORRECTION="S1-LIVE-CORRECTION";

    static Instant bucket(int i) {
        return EVENT.plusSeconds(86400L*(i/240)+60L*(i%240));
    }

    record Fixture(int number,int slot,int base,long volume,Long oi,int nanos) {}
    static List<Fixture> fixtures() {
        var rng=new Random(SEED);
        var all=new ArrayList<Fixture>();
        for(int i=0;i<SERIES;i++) {
            int slot=i==0?4:rng.nextInt(8);
            all.add(new Fixture(i,slot,i==0?100:100+rng.nextInt(4096),i%13==0?0L:5000L+i,
                    slot<3?null:Long.valueOf(i%11==0?0:1000L+i),i==0?0:rng.nextInt(1000)));
        }
        return all;
    }

    static HistoricalArchiveRecord input(Fixture f,int rev) {
        int i=f.number();
        int slot=f.slot();
        Instant start=bucket(i);
        Instant known=start.plusSeconds(new int[]{1,300,600}[rev]).plusNanos(f.nanos());
        var price=BigDecimal.valueOf(f.base());
        var source=new UUID(4,3L*i+rev);
        return new HistoricalArchiveRecord(2,source,new UUID(2026,slot).toString(),"KITE",50000L+slot,
                slot<3?"NSE":"NFO",SEGMENTS[slot],CONTRACTS[slot],"ONE_MINUTE",start,start.plusSeconds(60),
                price,price.add(BigDecimal.TEN),price.subtract(BigDecimal.TEN),price.add(BigDecimal.valueOf(
                new int[]{0,2,1}[rev])),f.volume(),f.oi(),new UUID(9,rev==0?1:2),source,
                start.plusSeconds(900).plusNanos(i),rev==0?LIVE:CORRECTION,rev,known);
    }

    private static EmbeddedPostgres server(Path data) throws Exception {
        return EmbeddedPostgres.builder().setDataDirectory(data).setCleanDataDirectory(false)
                .setServerConfig("fsync","on").setServerConfig("synchronous_commit","on").start();
    }

    @Test void reopenAndReplayEveryRevisionAtOriginalCutoffs(@TempDir Path directory) throws Exception {
        var data=directory.resolve("vintage");
        var archive=directory.resolve("versions.jsonl");
        var json=new JacksonConfig().objectMapper();
        var fixtures=fixtures();
        try(var pg=server(data)) {
            var ds=pg.getPostgresDatabase();
            var jdbc=new JdbcTemplate(ds);
            var dao=new JdbcHistoricalArchiveOutboxRepository(new NamedParameterJdbcTemplate(ds),json);
            var migrations=Path.of("src/main/resources/db/migration");
            jdbc.execute(Files.readString(migrations.resolve("V38__historical_archive_outbox.sql")));
            // V38 data remains unknown at an original knowledge cutoff after upgrade.
            var old=input(fixtures.getFirst(),0);
            var legacy=new HistoricalArchiveRecord(1,old.recordId(),new UUID(91,1).toString(),"KITE",91,
                    "NSE","NSE","LEGACY","ONE_MINUTE",EVENT,EVENT.plusSeconds(60),
                    old.open(),old.high(),old.low(),old.close(),0,null,old.sourceJobId(),old.sourceChunkId(),
                    old.ingestedAt(),LIVE,0);
            dao.insertPending(legacy);
            jdbc.execute(Files.readString(migrations.resolve("V58__archive_origin_and_conflict.sql")));
            var view=new ArchiveRevisionHistory(jdbc,json);
            assertEquals(ArchiveRevisionHistory.Status.UNKNOWN_KNOWLEDGE,
                    view.liveAt(new UUID(91,1),"KITE","ONE_MINUTE",EVENT,EVENT.plusSeconds(2000)).status());
            var tx=new TransactionTemplate(new DataSourceTransactionManager(ds));
            tx.executeWithoutResult(status->{
                for(var f:fixtures) for(int rev:new int[]{0,2,1,1}) dao.insertPending(input(f,rev));
            });
            checkClock(view);
            var lines=jdbc.queryForList("SELECT payload::text FROM historical_archive_outbox WHERE instrument_token<>91 ORDER BY revision DESC",String.class);
            assertEquals(7500,lines.size());
            Files.write(archive,lines,StandardCharsets.UTF_8);
        }
        // Read independently after stopping and reopening PostgreSQL. Replay all physical versions again.
        try(var pg=server(data)) {
            var ds=pg.getPostgresDatabase();
            var jdbc=new JdbcTemplate(ds);
            var view=new ArchiveRevisionHistory(jdbc,json);
            checkClock(view);
            var dao=new JdbcHistoricalArchiveOutboxRepository(new NamedParameterJdbcTemplate(ds),json);
            var tx=new TransactionTemplate(new DataSourceTransactionManager(ds));
            var replay=new ArrayList<HistoricalArchiveRecord>();
            for(String line:Files.readAllLines(archive)) replay.add(json.readValue(line,HistoricalArchiveRecord.class));
            tx.executeWithoutResult(status->replay.forEach(dao::insertPending));
            checkClock(view);
            assertEquals(7501,jdbc.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
            var digest=MessageDigest.getInstance("SHA-256");
            tx.executeWithoutResult(status->{
                for(var f:fixtures) {
                    Instant b=bucket(f.number());
                    int slot=f.slot();
                    var id=new UUID(2026,slot);
                    for(int seconds:new int[]{0,120,360,660}) {
                        var result=view.liveAt(id,"KITE","ONE_MINUTE",b,b.plusSeconds(seconds));
                        var r=result.value();
                        if (seconds==0) {
                            assertNull(r);
                            assertEquals(ArchiveRevisionHistory.Status.BEFORE_KNOWLEDGE,result.status());
                            continue;
                        }
                        int revision=seconds/300;
                        int close=f.base()+(revision==1?2:revision==2?1:0);
                        assertEquals(ArchiveRevisionHistory.Status.AVAILABLE,result.status());
                        assertEquals(revision,r.archiveSequence());
                        assertEquals(id.toString(),r.canonicalInstrumentId());
                        assertEquals(50000+slot,r.providerInstrumentToken());
                        assertEquals(CONTRACTS[slot],r.tradingSymbol());
                        assertEquals(SEGMENTS[slot],r.segment());
                        assertEquals(slot<3?"NSE":"NFO",r.exchange());
                        assertEquals(revision==0?LIVE:CORRECTION,r.sourceSystem());
                        assertEquals(b,r.bucketStartTime());
                        assertEquals(b.plusSeconds(60),r.bucketEndTime());
                        assertEquals(new UUID(4,3L*f.number()+revision),r.recordId());
                        assertEquals(r.recordId(),r.sourceChunkId());
                        assertEquals(new UUID(9,revision==0?1:2),r.sourceJobId());
                        assertEquals(b.plusSeconds(900).plusNanos(f.number()),r.ingestedAt());
                        assertEquals(b.plusSeconds(revision==0?1:revision*300L).plusNanos(f.nanos()),r.knownAt());
                        assertEquals(close,r.close().intValueExact());
                        assertEquals(f.base(),r.open().intValueExact());
                        assertEquals(f.base()+10,r.high().intValueExact());
                        assertEquals(f.base()-10,r.low().intValueExact());
                        assertEquals(f.volume(),r.volume());
                        assertEquals(f.oi(),r.openInterest());
                        digest.update((f.number()+"|"+slot+"|"+revision+"|"+close+"|"+r.volume()+"|"
                                +r.openInterest()+"|"+r.knownAt().getNano()+"\n").getBytes(StandardCharsets.US_ASCII));
                    }
                }
            });
            System.out.println("A2 LEDGER "+SEED+",10000,7500,7500,10000,"+HexFormat.of().formatHex(digest.digest()));
        }
    }

    static void checkClock(ArchiveRevisionHistory view) {
        var id=new UUID(2026,4);
        var observed=new ArrayList<Integer>();
        for(int seconds : new int[]{0,120,360,660}) {
            var r=view.liveAt(id,"KITE","ONE_MINUTE",EVENT,EVENT.plusSeconds(seconds)).value();
            observed.add(r==null?null:r.close().intValueExact());
        }
        assertEquals(Arrays.asList(null,100,102,101),observed);
        for(int i=0;i<3;i++) for(int offset:new int[]{-1,0,1}) {
            Instant cut=EVENT.plusSeconds(new int[]{1,300,600}[i]).plusNanos(offset);
            var value=view.liveAt(id,"KITE","ONE_MINUTE",EVENT,cut).value();
            assertEquals(offset<0?i-1:i,value==null?-1:value.archiveSequence());
        }
        System.out.println("A2 CLOCK absent,100,102,101,9-BOUNDARIES");
    }
}
