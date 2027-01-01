package com.marketdata.dhan;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.archive.HistoricalArchiveRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.canonical.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.transaction.annotation.*;

import java.time.Instant;
import java.util.*;

import static com.marketdata.historical.archive.HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL;

/** Read retained fixed charts by their original source. No re-publication or live gap filling. */
@RestController
@RequestMapping("/api/v1/hybrid")
@ConditionalOnProperty(name="marketdata.hybrid.enabled",havingValue="true")
public class HybridHistory {
    private final JdbcTemplate db;
    private final HistoricalContracts contracts;
    private final ObjectMapper json;
    private final ProviderName preferred;

    public HybridHistory(JdbcTemplate db, HistoricalContracts contracts, ObjectMapper json, ApplicationProperties app) {
        this.db=db;
        this.contracts=contracts;
        this.json=json;
        preferred=ProviderName.valueOf(app.provider().historicalSelection().toUpperCase(Locale.ROOT));
    }

    public record Leg(UUID event, String status, HistoricalArchiveRecord original,
                      HistoricalContracts.Selection authority) {}
    public record Comparison(String purpose, UUID selectedEvent, String status, Leg kite, Leg dhan,
                             boolean analyticsEligible) {}

    @GetMapping("/fixed/{token}")
    @Transactional(readOnly=true,isolation=Isolation.REPEATABLE_READ)
    public Comparison fixed(@PathVariable long token, @RequestParam UUID canonical,
                            @RequestParam HistoricalInterval interval, @RequestParam Instant start,
                            @RequestParam(defaultValue="false") boolean requireOi,
                            @RequestParam(required=false) UUID replay) {
        var a=leg(ProviderName.KITE,token,canonical,interval,start,requireOi);
        var b=leg(ProviderName.DHAN,token,canonical,interval,start,requireOi);
        var choice=replay==null ? (preferred==ProviderName.KITE ? a : b)
                : replay.equals(a.event) ? a : replay.equals(b.event) ? b : null;
        String purpose=replay==null ? "RETAINED_CHART" : "REPLAY";
        if (choice==null || !"AVAILABLE".equals(choice.status))
            return new Comparison(purpose,null,choice==null ? "UNRELATED_REVISION" : choice.status,a,b,false);
        String status="ONE_SOURCE";
        if ("AVAILABLE".equals(a.status) && "AVAILABLE".equals(b.status)) {
            var x=a.original;
            var y=b.original;
            if (!x.bucketEndTime().equals(y.bucketEndTime()) || !a.authority.instrument().equals(b.authority.instrument()))
                status="INCOMPARABLE";
            else status=x.open().compareTo(y.open())==0 && x.high().compareTo(y.high())==0
                    && x.low().compareTo(y.low())==0 && x.close().compareTo(y.close())==0
                    && x.volume()==y.volume() && Objects.equals(x.openInterest(),y.openInterest())
                    ? "EQUAL_VALUES" : "PROVIDER_DIFFERENCE";
        }
        return new Comparison(purpose,choice.event,status,a,b,false);
    }

    private Leg leg(ProviderName p,long token,UUID canonical,HistoricalInterval interval,Instant start,boolean oi) {
        return retained(p,token,canonical,interval,start,oi,0,false);
    }

    /** Quarantined evidence is never a chosen observation. Detection time is not provider knowledge. */
    public record FixedEvidence(UUID originalEvent, UUID candidateEvent, Long conflictId, Instant detectedAt,
                                String status, HistoricalArchiveRecord original,
                                HistoricalArchiveRecord candidate, boolean analyticsEligible) {}

    @GetMapping("/fixed/{token}/evidence")
    @Transactional(readOnly=true,isolation=Isolation.REPEATABLE_READ)
    public FixedEvidence evidence(@PathVariable long token, @RequestParam ProviderName provider,
                                  @RequestParam UUID canonical, @RequestParam HistoricalInterval interval,
                                  @RequestParam Instant start, @RequestParam(defaultValue="0") int revision,
                                  @RequestParam(required=false) Long conflictId) {
        if ((provider!=ProviderName.KITE && provider!=ProviderName.DHAN) || revision<0
                || conflictId!=null && (revision!=0 || conflictId<=0))
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.BAD_REQUEST,"Invalid fixed chart evidence request");
        var base=retained(provider,token,canonical,interval,start,false,0,true);
        if (base.authority()==null)
            return new FixedEvidence(base.event(),null,null,null,base.status(),null,null,false);
        if (revision>0) {
            var candidate=retained(provider,token,canonical,interval,start,false,revision,false);
            return review(base,candidate,null,null);
        }
        var rows=db.query("""
                SELECT c.conflict_id,c.detected_at,c.rejected::text
                FROM historical_archive_conflict c JOIN historical_archive_outbox o
                  ON c.logical_event_id=o.logical_event_id AND c.original=o.payload
                WHERE c.logical_event_id=? AND c.conflict_id=coalesce(?::bigint,c.conflict_id)
                ORDER BY c.conflict_id DESC LIMIT 1
                """,(rs,i) -> review(base,decode(rs.getString(3),base.event(),provider,token,canonical,
                        interval,start,false,0),rs.getLong(1),rs.getTimestamp(2).toInstant()),base.event(),conflictId);
        if (!rows.isEmpty()) return rows.getFirst();
        return new FixedEvidence(base.event(),null,null,null,"NO_MATCHING_CONFLICT",base.original(),null,false);
    }

    private FixedEvidence review(Leg base, Leg candidate, Long conflict, Instant detected) {
        boolean matches=candidate.authority()!=null
                && candidate.authority().instrument().equals(base.authority().instrument())
                && candidate.original().bucketEndTime().equals(base.original().bucketEndTime());
        String status=candidate.authority()==null ? candidate.status() : !matches ? "IDENTITY_CONFLICT"
                : conflict==null ? "RETAINED_REVISION" : "QUARANTINED_CONFLICT";
        return new FixedEvidence(base.event(),candidate.event(),conflict,detected,status,base.original(),
                matches ? candidate.original() : null,false);
    }

    private Leg retained(ProviderName p,long token,UUID canonical,HistoricalInterval interval,Instant start,
                         boolean oi,int revision,boolean includeConflictedOriginal) {
        var event=HistoricalArchiveRecord.computeLogicalEventId(canonical.toString(),p.name(),interval.name(),
                start,SOURCE_SYSTEM_HISTORICAL_BACKFILL,revision);
        var rows=db.query("""
                SELECT payload::text,EXISTS(SELECT FROM historical_archive_conflict WHERE logical_event_id=?)
                FROM historical_archive_outbox WHERE logical_event_id=? AND canonical_instrument_id=?
                    AND provider=? AND timeframe=? AND instrument_token=? AND revision=? AND source_system=?
                """,(rs,i) -> {
            if (!includeConflictedOriginal && rs.getBoolean(2)) return new Leg(event,"CONFLICT",null,null);
            return decode(rs.getString(1),event,p,token,canonical,interval,start,oi,revision);
        },event,event,canonical,p.name(),interval.name(),token,revision,SOURCE_SYSTEM_HISTORICAL_BACKFILL);
        return rows.isEmpty()?new Leg(event,"NO_RETAINED_BUCKET",null,null):rows.getFirst();
    }

    private Leg decode(String payload,UUID event,ProviderName p,long token,UUID canonical,
                       HistoricalInterval interval,Instant start,boolean oi,int revision) {
        try {
            var row=json.readValue(payload,HistoricalArchiveRecord.class);
            row.checkCompletion();
            if (!start.equals(row.bucketStartTime()) || !canonical.toString().equals(row.canonicalInstrumentId())
                    || !interval.name().equals(row.interval()) || row.providerInstrumentToken()!=token
                    || !p.name().equals(row.provider()) || row.archiveSequence()!=revision
                    || !SOURCE_SYSTEM_HISTORICAL_BACKFILL.equals(row.sourceSystem()))
                return new Leg(event,"IDENTITY_CONFLICT",null,null);
            var vintage=contracts.at(p,token,start,row.bucketEndTime(),row.ingestedAt())
                    .filter(v -> canonical.equals(v.instrument().canonicalInstrumentId())
                            && row.exchange().equals(v.instrument().exchange())
                            && row.segment().equals(v.instrument().segment())
                            && row.tradingSymbol().equals(v.instrument().tradingSymbol())).orElse(null);
            if (vintage!=null && !TradedPrice.validBar(vintage.instrument(),row.open(),row.high(),row.low(),row.close()))
                return new Leg(event,"OFF_TICK_GRID",row,null);
            String status=vintage==null ? "MISSING_ORIGINAL_AUTHORITY"
                    : oi && row.openInterest()==null ? "OI_UNAVAILABLE" : "AVAILABLE";
            return new Leg(event,status,row,vintage);
        } catch (java.io.IOException | IllegalArgumentException invalid) {
            return new Leg(event,"INVALID",null,null);
        }
    }
}
