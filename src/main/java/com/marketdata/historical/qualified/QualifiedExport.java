package com.marketdata.historical.qualified;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.reconstruction.QualifiedCandleReader;
import com.marketdata.historical.archive.HistoricalArchiveRecord;
import com.marketdata.historical.dataset.*;
import com.marketdata.historical.query.*;
import com.marketdata.instrument.canonical.ProviderName;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.*;
import java.io.IOException;
import java.nio.file.*;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import static com.marketdata.historical.qualified.AnalyticalJournal.*;

/** Offline publisher. The approved inventory supplies dated mappings, never candle values. */
@Service
@ConditionalOnProperty(name="marketdata.qualified-export.enabled",havingValue="true")
public class QualifiedExport {
    public record Inventory(JsonNode pin,String account,String product,String generation,String unit,String counter) {}
    public record Request(UUID revision,Instant cutoff,Instant approved,String approval,String previous,
                          Map<Long,Inventory> inventory,int maxRows,int pageRows,int maxBytes) {}
    public record Item(HistoricalCandleRow observation,UUID root,HistoricalArchiveRecord original,
                       JsonNode amendment,QualifiedCandleReader.Decision decision) {}
    public record Page(UUID revision,long constituent,long snapshot,int number,List<Item> items) {}
    public record Part(ResearchDatasetConstituent constituent,Inventory inventory,List<String> pages) {}
    public record Manifest(String schema,ResearchDatasetRevision revision,Instant cutoff,Instant approved,
                           String approval,String previous,List<Part> parts) {}

    private final ResearchDatasetRevisionRepository revisions;
    private final ResearchDatasetConstituentRepository constituents;
    private final HistoricalDatasetQueryService lake;
    private final QualifiedCandleReader candles;
    private final JdbcTemplate db;

    public QualifiedExport(ResearchDatasetRevisionRepository revisions,ResearchDatasetConstituentRepository constituents,
                           HistoricalDatasetQueryService lake,QualifiedCandleReader candles,JdbcTemplate db) {
        this.revisions=revisions;
        this.constituents=constituents;
        this.lake=lake;
        this.candles=candles;
        this.db=db;
    }

    @Transactional(readOnly=true,isolation=Isolation.REPEATABLE_READ)
    public String publish(Request request,Path directory) throws IOException {
        require(Files.isDirectory(directory) && !request.approval.isBlank() && request.maxRows>0
                && request.pageRows>0 && request.pageRows<=request.maxRows && request.maxBytes>0
                && request.maxBytes<Integer.MAX_VALUE && !request.cutoff.isAfter(request.approved)
                && (request.previous==null || request.previous.matches("[a-f0-9]{64}")),"EXPORT_POLICY");
        var revision=revisions.findById(request.revision).orElseThrow();
        require(revision.status()==RevisionStatus.PUBLISHED && !revision.publishedAt().isAfter(request.cutoff)
                && revision.completenessStatus()==RevisionCompletenessStatus.COMPLETE,"UNPUBLISHED");
        var count=db.queryForObject("""
                SELECT count(*) FROM research_dataset_constituents WHERE research_dataset_revision_id=?
                """,Long.class,request.revision);
        require(count!=null && count>0 && count<=request.maxRows && count==request.inventory.size(),"INVENTORY");
        var members=new ArrayList<>(constituents.findByRevision(request.revision));
        members.sort(Comparator.comparingLong(ResearchDatasetConstituent::id));
        require(members.size()==count,"CONSTITUENTS");
        int remaining=request.maxRows;
        var parts=new ArrayList<Part>();
        for(var c:members) {
            var source=Objects.requireNonNull(request.inventory.get(c.id()));
            require(c.recordCount()>0 && c.recordCount()<=remaining
                    && c.availabilityStatus()==ConstituentAvailabilityStatus.AVAILABLE,"ROW_BUDGET");
            remaining-=c.recordCount();
            var binding=source.pin.path("contract");
            var open=Instant.parse(source.pin.path("opening").asText());
            var close=Instant.parse(source.pin.path("closing").asText());
            require(open.isBefore(close) && !open.isBefore(revision.coveredFrom()) && !close.isAfter(revision.coveredTo())
                    && !close.isAfter(request.cutoff) && c.canonicalInstrumentId().toString().equals(binding.path("canonicalId").asText())
                    && c.instrumentToken()==binding.path("providerToken").asLong()
                    && c.tradingDate().equals(open.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate())
                    && !source.generation.isBlank() && !source.account.isBlank() && !source.product.isBlank()
                    && !source.unit.isBlank() && Set.of("SESSION_COUNTER","INTERVAL").contains(source.counter),"BINDING");
            var result=lake.query(revision.researchDatasetId(),revision.id(),c.canonicalInstrumentId(),
                    c.timeframe(),open,close,c.recordCount());
            require(!result.truncated() && result.resolvedSnapshotId()!=null && result.resolvedSnapshotId()>0
                    && result.rows().size()==c.recordCount(),"SNAPSHOT");
            var pages=new ArrayList<String>();
            var group=new ArrayList<Item>();
            Instant last=open;
            for(var row:result.rows()) {
                require(!row.bucketStartTime().isBefore(last) && !row.bucketEndTime().isAfter(close)
                        && c.timeframe().equals(row.timeframe()) && row.provider().equalsIgnoreCase(binding.path("provider").asText()),"ORDER");
                last=row.bucketEndTime();
                var item=join(c,row,source.pin.path("interval").asText(),request.cutoff);
                validateGrid(binding,item.original(),item.amendment());
                group.add(item);
                if(group.size()==request.pageRows) {
                    pages.add(seal(directory,request.maxBytes,new Page(revision.id(),c.id(),result.resolvedSnapshotId(),pages.size(),group)));
                    group.clear();
                }
            }
            if(!group.isEmpty()) pages.add(seal(directory,request.maxBytes,
                    new Page(revision.id(),c.id(),result.resolvedSnapshotId(),pages.size(),group)));
            parts.add(new Part(c,source,List.copyOf(pages)));
        }
        return seal(directory,request.maxBytes,new Manifest("mbdc-archive-v2",revision,request.cutoff,
                request.approved,request.approval,request.previous,List.copyOf(parts)));
    }

    private Item join(ResearchDatasetConstituent c,HistoricalCandleRow row,String key,Instant cutoff) throws IOException {
        var frame=TimeFrame.declared(key,row.provider());
        require(frame==TimeFrame.declared(row.timeframe(),row.provider()),"INTERVAL");
        var provider=ProviderName.valueOf(row.provider().toUpperCase(Locale.ROOT));
        var root=HistoricalArchiveRecord.computeLogicalEventId(c.canonicalInstrumentId().toString(),provider.name(),key,
                row.bucketStartTime(),HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL,0);
        var raw=db.queryForObject("""
                SELECT payload::text FROM historical_archive_outbox WHERE logical_event_id=? AND revision=0
                  AND source_system='S1-HISTORICAL-BACKFILL' AND created_at<=?
                """,String.class,root,Timestamp.from(cutoff.truncatedTo(java.time.temporal.ChronoUnit.MICROS)));
        var original=JSON.readValue(raw,HistoricalArchiveRecord.class);
        original.checkCompletion();
        require(original.sourceJobId().equals(c.sourceJobId()) && c.instrumentToken()==original.providerInstrumentToken()
                && original.canonicalInstrumentId().equals(c.canonicalInstrumentId().toString())
                && original.provider().equals(provider.name()) && key.equals(original.interval())
                && !original.ingestedAt().isAfter(cutoff) && matches(row,original),"ARCHIVE_MISMATCH");
        var amendment=db.queryForList("""
                SELECT payload::text FROM market_revision WHERE root=? AND available_at<=?
                  ORDER BY revision DESC LIMIT 1
                """,String.class,root,Timestamp.from(cutoff.truncatedTo(java.time.temporal.ChronoUnit.MICROS)));
        JsonNode review=amendment.isEmpty()?null:JSON.readTree(amendment.getFirst());
        var decision=candles.at(c.canonicalInstrumentId(),provider,frame,row.bucketStartTime(),cutoff);
        return new Item(row,root,original,review,decision);
    }
    static void validateGrid(JsonNode binding, HistoricalArchiveRecord original, JsonNode amendment) {
        String product=binding.path("product").asText();
        if ("SPOT".equals(product)) return;
        require(("OPTION".equals(product) || "FUTURE".equals(product)) && binding.path("tickSize").isNumber(),
                "MISSING_TICK_TERMS");
        if (amendment!=null && "WITHDRAW".equals(amendment.path("action").asText())) return;
        var step=binding.path("tickSize").decimalValue();
        if (amendment==null) {
            for (var price:List.of(original.open(),original.high(),original.low(),original.close()))
                require(com.marketdata.instrument.canonical.TradedPrice.onGrid(price,step),"OFF_TICK_GRID");
        } else {
            require("REPLACE".equals(amendment.path("action").asText()),"UNKNOWN_AMENDMENT");
            for (String field:List.of("open","high","low","close")) {
                var price=amendment.path("bar").path(field);
                require(price.isNumber() && com.marketdata.instrument.canonical.TradedPrice
                        .onGrid(price.decimalValue(),step),"OFF_TICK_GRID");
            }
        }
    }

    static boolean matches(HistoricalCandleRow r,HistoricalArchiveRecord a) {
        return r.bucketStartTime().equals(a.bucketStartTime()) && r.bucketEndTime().equals(a.bucketEndTime())
                && r.open().compareTo(a.open())==0 && r.high().compareTo(a.high())==0
                && r.low().compareTo(a.low())==0 && r.close().compareTo(a.close())==0
                && r.volume()==a.volume() && Objects.equals(r.openInterest(),a.openInterest());
    }
}
