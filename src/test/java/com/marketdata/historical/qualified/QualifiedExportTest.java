package com.marketdata.historical.qualified;

import com.fasterxml.jackson.databind.*;
import com.marketdata.candle.model.*;
import com.marketdata.candle.reconstruction.QualifiedCandleReader;
import com.marketdata.historical.archive.*;
import com.marketdata.historical.dataset.*;
import com.marketdata.historical.query.*;
import com.marketdata.observation.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import static com.marketdata.historical.qualified.AnalyticalJournal.*;
import static com.marketdata.historical.qualified.QualifiedExport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class QualifiedExportTest {
    @TempDir Path dir;
    static final Instant T=Instant.parse("2026-12-01T03:45:00Z");
    static UUID id(int n) { return new UUID(42,n); }
    static Decision decision(int n,Scope scope,Action action,UUID prior,Instant known,JsonNode terms,String generation) {
        return new Decision(id(n),prior,scope,action,known,T,T.plusSeconds(864000),"fixture","test-"+n,
                "offline",terms,id(500),"references",generation,LocalDate.parse("2026-12-01"),
                scope.field()==Field.HISTORY?"ARCHIVE":"EXCHANGE","CONTRACTS","INTERVAL","source",
                true,true,true,true,true,true,"reviewed");
    }
    @Test void denialSurvivesTakeover() throws Exception {
        var store=new AnalyticalJournal(dir,100000,Set.of("fixture"));
        var scope=new Scope("dhan","acct","standard",id(1),Field.OI);
        var terms=JSON.createObjectNode().put("canonicalId",id(1).toString());
        var grant=decision(1,scope,Action.GRANT,null,T,terms,"a");
        var first=store.append("INITIALIZE",List.of(grant));
        var denied=decision(2,scope,Action.DENIED_806,id(1),T.plusSeconds(1),terms,"a");
        var second=store.append(first,List.of(denied));
        var restart=new AnalyticalJournal(dir,100000,Set.of("fixture"));
        assertEquals(second,restart.append(second,List.of(denied)));
        assertThrows(IllegalArgumentException.class,()->restart.append(first,List.of(grant)));
        assertThrows(IllegalArgumentException.class,()->restart.append(second,List.of(
                decision(3,scope,Action.GRANT,id(2),T.plusSeconds(2),terms,"rotated"))));
        assertThrows(IllegalArgumentException.class,()->restart.append(second,List.of(
                decision(3,scope,Action.RESTORE,id(2),T,terms,"rotated"))));
        assertNotEquals(second,restart.append(second,List.of(
                decision(3,scope,Action.RESTORE,id(2),T.plusSeconds(2),terms,"rotated"))));
        assertEquals(3,store.read().decisions().size());
        assertEquals(1,JSON.readValue(dir.resolve(first+".json").toFile(),Snapshot.class).decisions().size());
    }
    @Test void financialContentAndPageIdentity() throws Exception {
        var row=new HistoricalCandleRow(T,T.plusSeconds(60),BigDecimal.ONE,BigDecimal.TEN,BigDecimal.ONE,
                BigDecimal.TEN,8,2L,"KITE","1m");
        var item=new Item(row,id(1),null,null,null);
        var page=new Page(id(9),1,2,0,List.of(item));
        var digest=seal(dir,4096,page);
        assertEquals(digest,seal(dir,4096,page));
        assertNotEquals(digest,seal(dir,4096,new Page(id(9),1,2,1,List.of(item))));
        var altered=JSON.valueToTree(page);
        ((com.fasterxml.jackson.databind.node.ObjectNode)altered.at("/items/0/observation")).put("close",9);
        assertNotEquals(digest,seal(dir,4096,altered));
        assertThrows(IllegalArgumentException.class,()->seal(dir,10,page));
        Files.writeString(dir.resolve(digest+".json"),"{}");
        assertThrows(IllegalArgumentException.class,()->seal(dir,4096,page));
    }

    @Test void derivativeTickAppliesToTheSelectedRevisionOnly() {
        var terms=JSON.createObjectNode().put("product","OPTION").put("tickSize",new java.math.BigDecimal("0.05"));
        var original=mock(com.marketdata.historical.archive.HistoricalArchiveRecord.class);
        when(original.open()).thenReturn(java.math.BigDecimal.TEN);
        when(original.high()).thenReturn(java.math.BigDecimal.TEN);
        when(original.low()).thenReturn(java.math.BigDecimal.ONE);
        when(original.close()).thenReturn(new java.math.BigDecimal("9.03"));
        assertThrows(IllegalArgumentException.class,()->QualifiedExport.validateGrid(terms,original,null));
        var review=JSON.createObjectNode().put("action","REPLACE");
        var replacement=review.putObject("bar");
        for (String field:List.of("open","high","low","close")) replacement.put(field,new java.math.BigDecimal("9.05"));
        QualifiedExport.validateGrid(terms,original,review);
        replacement.put("low",new java.math.BigDecimal("9.03"));
        assertThrows(IllegalArgumentException.class,()->QualifiedExport.validateGrid(terms,original,review));
        QualifiedExport.validateGrid(terms,original,JSON.createObjectNode().put("action","WITHDRAW"));
        QualifiedExport.validateGrid(terms.put("product","SPOT"),original,null);
    }

    /** Cross-build witness. Source doubles stand in for SQL, Iceberg and local coverage only. */
    public static void main(String[] args) throws Exception {
        var file=JSON.readTree(Path.of(args[0]).toFile());
        var out=Files.createDirectory(Path.of(args[1]));
        var revision=JSON.treeToValue(file.get("revision"),ResearchDatasetRevision.class);
        var repo=mock(ResearchDatasetRevisionRepository.class);
        var members=mock(ResearchDatasetConstituentRepository.class);
        var lake=mock(HistoricalDatasetQueryService.class);
        var candles=mock(QualifiedCandleReader.class);
        var db=mock(JdbcTemplate.class);
        var producer=new QualifiedExport(repo,members,lake,candles,db);
        when(repo.findById(revision.id())).thenReturn(Optional.of(revision));
        var parts=new ArrayList<ResearchDatasetConstituent>();
        var index=new TreeMap<Long,Inventory>();
        var events=new ArrayList<Decision>();
        var packets=new ArrayList<Observation>();
        var cutoff=revision.publishedAt().plusSeconds(4);
        for(var page:file.get("constituents")) for(var node:page.get("items")) {
            var entry=(com.fasterxml.jackson.databind.node.ObjectNode)node;
            entry.put("researchDatasetRevisionId",revision.id().toString());
            var c=JSON.treeToValue(entry,ResearchDatasetConstituent.class);
            parts.add(c);
            var slice=file.get("slices").get(parts.size()-1);
            var pin=slice.get("pin");
            var terms=pin.path("contract");
            var provider=terms.path("provider").asText();
            var from=Instant.parse(pin.path("opening").asText());
            var to=Instant.parse(pin.path("closing").asText());
            var rows=new ArrayList<HistoricalCandleRow>();
            for(var p:slice.get("pages")) {
                int ordinal=0;
                for(var record:p.path("response").path("page").path("items")) {
                    var row=JSON.treeToValue(record,HistoricalCandleRow.class);
                    rows.add(row);
                    var proof=p.path("proofs").get(ordinal++);
                    var raw=(com.fasterxml.jackson.databind.node.ObjectNode)proof.path("archive");
                    raw.put("archiveSequence",0);
                    var a=JSON.treeToValue(raw,HistoricalArchiveRecord.class);
                    var root=HistoricalArchiveRecord.computeLogicalEventId(a.canonicalInstrumentId(),a.provider(),
                            a.interval(),a.bucketStartTime(),a.sourceSystem(),0);
                    when(db.queryForObject(contains("historical_archive_outbox"),eq(String.class),eq(root),any(java.sql.Timestamp.class)))
                            .thenReturn(JSON.writeValueAsString(a));
                    when(candles.at(c.canonicalInstrumentId(),com.marketdata.instrument.canonical.ProviderName.valueOf(a.provider()),
                            TimeFrame.ONE_MINUTE,row.bucketStartTime(),cutoff)).thenReturn(
                            JSON.treeToValue(proof.get("decision"),QualifiedCandleReader.Decision.class));
                }
            }
            when(lake.query(revision.researchDatasetId(),revision.id(),c.canonicalInstrumentId(),c.timeframe(),from,to,
                    c.recordCount())).thenReturn(new HistoricalCandleQueryOutcome(rows,false,91L));
            index.put(c.id(),new Inventory(pin,"acct","history","feed","CONTRACTS","INTERVAL"));
            events.add(decision(2000+parts.size(),new Scope(provider,"acct","history",c.canonicalInstrumentId(),Field.HISTORY),
                    Action.GRANT,null,T,terms,"feed"));
            if(c.instrumentToken()==2) for(var venue:List.of("kite","dhan")) {
                boolean dhan=venue.equals("dhan");
                var nativeTerms=(com.fasterxml.jackson.databind.node.ObjectNode)terms.deepCopy();
                nativeTerms.put("provider",venue).put("providerToken",dhan?902:2);
                var generation=id(dhan?303:304);
                var code=venue.toUpperCase(Locale.ROOT);
                var scope=new MarketObservation.Scope(code,generation,"NSE","NFO",dhan?902:2,c.canonicalInstrumentId(),
                        id(500),LocalDate.parse("2026-12-01"),MarketObservation.Role.LIVE);
                var now=to.minusSeconds(1);
                var clocks=new MarketObservation.Clocks(now,now,now,null,now);
                var message=new MarketObservation(scope,new Delivery(code,generation,1,0,0),MarketObservation.Kind.FULL,
                        "full",clocks,Map.of(MarketObservation.Field.PRICE,new MarketObservation.Scalar(BigDecimal.valueOf(dhan?25030:25031)),
                        MarketObservation.Field.OI,new MarketObservation.Scalar(BigDecimal.valueOf(120))),null);
                packets.add(new Observation("acct","standard","references","source",message));
                for(var f:List.of(Field.PRICE,Field.OI))
                    events.add(decision(3000+events.size(),new Scope(venue,"acct","standard",c.canonicalInstrumentId(),f),
                            Action.GRANT,null,T,nativeTerms,generation.toString()));
            }
        }
        when(db.queryForObject(contains("research_dataset_constituents"),eq(Long.class),eq(revision.id()))).thenReturn((long)parts.size());
        when(members.findByRevision(revision.id())).thenReturn(parts);
        var plan=new Request(revision.id(),cutoff,cutoff.plusSeconds(1),"offline",null,index,10000,3,4000000);
        var digest=producer.publish(plan,out);
        assertEquals(digest,producer.publish(plan,out));
        var journal=new AnalyticalJournal(out,4000000,Set.of("fixture"));
        var head=journal.append("INITIALIZE",events);
        var fields=journal.capture(packets,20);
        var deny=new ArrayList<Decision>();
        for(var e:events) if(e.scope().provider().equals("dhan") && e.scope().field()==Field.PRICE
                || e.scope().field()==Field.HISTORY && e.scope().canonical().equals(id(1)))
            deny.add(decision(5000+deny.size(),e.scope(),Action.REVOKE,e.id(),cutoff.plusSeconds(7),e.contract(),e.generation()));
        var revoked=journal.append(head,deny);
        System.out.println("BUNDLE "+digest+" "+head+" "+fields+" "+revoked);
    }
}
