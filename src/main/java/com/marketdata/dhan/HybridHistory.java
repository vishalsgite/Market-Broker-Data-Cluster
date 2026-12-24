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
        var event=HistoricalArchiveRecord.computeLogicalEventId(canonical.toString(),p.name(),interval.name(),
                start,SOURCE_SYSTEM_HISTORICAL_BACKFILL,0);
        var rows=db.query("""
                SELECT payload::text,EXISTS(SELECT FROM historical_archive_conflict WHERE logical_event_id=?)
                FROM historical_archive_outbox WHERE logical_event_id=? AND canonical_instrument_id=?
                    AND provider=? AND timeframe=? AND instrument_token=? AND revision=0 AND source_system=?
                """,(rs,i) -> {
            if (rs.getBoolean(2)) return new Leg(event,"CONFLICT",null,null);
            try {
                var row=json.readValue(rs.getString(1),HistoricalArchiveRecord.class);
                row.checkCompletion();
                if (!start.equals(row.bucketStartTime()) || !canonical.toString().equals(row.canonicalInstrumentId())
                        || !interval.name().equals(row.interval()) || row.providerInstrumentToken()!=token
                        || !p.name().equals(row.provider()) || row.archiveSequence()!=0
                        || !SOURCE_SYSTEM_HISTORICAL_BACKFILL.equals(row.sourceSystem()))
                    return new Leg(event,"IDENTITY_CONFLICT",null,null);
                var vintage=contracts.at(p,token,start,row.bucketEndTime(),row.ingestedAt())
                        .filter(v -> canonical.equals(v.instrument().canonicalInstrumentId())
                                && row.exchange().equals(v.instrument().exchange())
                                && row.segment().equals(v.instrument().segment())
                                && row.tradingSymbol().equals(v.instrument().tradingSymbol())).orElse(null);
                String status=vintage==null ? "MISSING_ORIGINAL_AUTHORITY"
                        : oi && row.openInterest()==null ? "OI_UNAVAILABLE" : "AVAILABLE";
                return new Leg(event,status,row,vintage);
            } catch (java.io.IOException | IllegalArgumentException invalid) {
                return new Leg(event,"INVALID",null,null);
            }
        },event,event,canonical,p.name(),interval.name(),token,SOURCE_SYSTEM_HISTORICAL_BACKFILL);
        return rows.isEmpty()?new Leg(event,"NO_RETAINED_BUCKET",null,null):rows.getFirst();
    }
}
