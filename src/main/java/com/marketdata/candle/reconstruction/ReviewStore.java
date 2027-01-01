package com.marketdata.candle.reconstruction;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.marketdata.calendar.service.ContractSessions;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.historical.archive.HistoricalArchiveRecord;
import com.marketdata.instrument.canonical.HistoricalContracts;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.quality.model.QuarantineEnvelope;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;

import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;

/**
 * An API caller can propose or ask for execution, never approve. The DB records
 * a distinct reviewer with an explicit source grant. No unreviewed Kafka input
 * or session renewal can manufacture that grant.
 */
@RestController
@RequestMapping("/api/v1/review")
@ConditionalOnProperty(name="marketdata.review.enabled",havingValue="true")
public class ReviewStore {
    public enum Purpose { HISTORY, QUARANTINE }
    public record Proposal(UUID id, Purpose purpose, UUID root, UUID predecessor, String amendment,
                           String source, Instant published, Instant received, UUID canonical,
                           long token, Instant bucket, Long conflict, BigDecimal price, Long cumulative, Long oi) {}
    public record Digests(String original, String replacement) {}
    private final JdbcTemplate db;
    private final ObjectMapper mapper;
    private final HistoricalContracts contracts;
    private final ContractSessions sessions;
    private final LiveGatewayOwnership owner;
    private final String policy;

    public ReviewStore(JdbcTemplate db,ObjectMapper mapper,HistoricalContracts contracts,
                       ContractSessions sessions,LiveGatewayOwnership owner,
                       @Value("${marketdata.review.policy}") String policy) {
        this.db=db;
        this.mapper=mapper;
        this.contracts=contracts;
        this.sessions=sessions;
        this.owner=owner;
        if (policy.isBlank()) throw new IllegalArgumentException("Review requires a versioned policy");
        this.policy=policy;
    }

    @Transactional
    public void retain(QuarantineEnvelope original) {
        var wire=original.rejectedTick().wireObservation();
        if (wire==null || wire.delivery()==null) return;
        owner.lockCurrentOwner();
        db.update("INSERT INTO quarantine_original(id,delivery,owner_id,payload) VALUES (?,?,?,?)",
                original.quarantineId(),wire.delivery().key(),owner.executionId(),encode(original));
    }

    private String encode(Object value) {
        try { return mapper.writeValueAsString(value); }
        catch (Exception e) { throw new IllegalArgumentException("Cannot encode review",e); }
    }
    private <T> T decode(String value,Class<T> type) {
        try { return mapper.readValue(value,type); }
        catch (Exception e) { throw new IllegalArgumentException("Invalid review payload",e); }
    }
    private static String digest(String input) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(input.getBytes(StandardCharsets.UTF_8))); }
        catch (java.security.NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
    private static void require(boolean ok) {
        if (!ok) throw new IllegalStateException("Ineligible, conflicting or superseded review");
    }

    private String original(UUID root,Purpose purpose) {
        return db.queryForObject(purpose==Purpose.HISTORY ? """
                SELECT payload::text FROM historical_archive_outbox WHERE logical_event_id=?
                  AND revision=0 AND source_system='S1-HISTORICAL-BACKFILL'
                """ : "SELECT payload FROM quarantine_original WHERE id=?",String.class,root);
    }
    private String candidate(Proposal p) {
        if (p.purpose==Purpose.QUARANTINE) return encode(p);
        require(p.price==null && p.oi==null && p.cumulative==null);
        return db.queryForObject("""
                SELECT rejected::text FROM historical_archive_conflict c
                JOIN historical_archive_outbox a USING(logical_event_id)
                WHERE conflict_id=? AND logical_event_id=? AND c.original=a.payload
                """,String.class,p.conflict,p.root);
    }

    @PostMapping("/propose")
    @Transactional
    public Digests propose(@RequestBody Proposal p) {
        require(p.purpose!=null && p.canonical!=null && p.bucket!=null && p.token>0
                && !p.published.isBefore(p.bucket) && !p.published.isAfter(p.received));
        var hashes=new Digests(digest(original(p.root,p.purpose)),digest(encode(p)+"|"+candidate(p)+"|"+policy));
        db.update("""
                INSERT INTO market_proposal(id,purpose,root,predecessor,amendment,source,original_hash,
                  replacement_hash,source_time,received_at,proposal)
                VALUES (?,?,?,?,?,?,?,?,?,?,?::jsonb) ON CONFLICT(id) DO NOTHING
                """,p.id,p.purpose.name(),p.root,p.predecessor,p.amendment,p.source,hashes.original,
                hashes.replacement,Timestamp.from(p.published),Timestamp.from(p.received),encode(p));
        require(Boolean.TRUE.equals(db.queryForObject("""
                SELECT proposal=?::jsonb AND original_hash=? AND replacement_hash=? FROM market_proposal WHERE id=?
                """,Boolean.class,encode(p),hashes.original,hashes.replacement,p.id)));
        return hashes;
    }

    private Instant now() { return db.queryForObject("SELECT clock_timestamp()",Timestamp.class).toInstant(); }

    @GetMapping("/{root}")
    @Transactional(readOnly=true)
    public JsonNode asOf(@PathVariable UUID root,@RequestParam Instant cut) {
        var rows=db.queryForList("""
                SELECT payload::text FROM market_revision WHERE root=? AND available_at<=?
                ORDER BY revision DESC LIMIT 1
                """,String.class,root,Timestamp.from(cut.truncatedTo(ChronoUnit.MICROS)));
        if (!rows.isEmpty()) return decode(rows.getFirst(),JsonNode.class);
        // Acquisition knowledge is not a claim about original broker publication.
        var initial=db.queryForList("""
                SELECT payload::text FROM historical_archive_outbox WHERE logical_event_id=? AND revision=0
                  AND source_system='S1-HISTORICAL-BACKFILL' AND created_at<=?
                """,String.class,root,Timestamp.from(cut.truncatedTo(ChronoUnit.MICROS)));
        if (initial.isEmpty()) return mapper.nullNode();
        var bar=decode(initial.getFirst(),HistoricalArchiveRecord.class);
        if (bar.ingestedAt().isAfter(cut)) return mapper.nullNode();
        return mapper.createObjectNode().put("action","ORIGINAL").put("revision",0)
                .put("id",root.toString()).set("bar",mapper.valueToTree(bar));
    }

    @PostMapping("/apply/{id}")
    @Transactional
    public JsonNode apply(@PathVariable UUID id) {
        db.execute("SET LOCAL synchronous_commit=on");
        var request=db.queryForObject("""
                SELECT p.proposal::text FROM market_proposal p JOIN market_verdict v USING(id)
                  JOIN market_reviewer r ON r.actor=v.actor AND r.source=p.source AND r.purpose=p.purpose
                 WHERE p.id=? AND v.action IN ('APPROVE','WITHDRAW') FOR SHARE OF r
                """,String.class,id);
        var p=decode(request,Proposal.class);
        require(id.equals(p.id));
        db.queryForObject("SELECT pg_advisory_xact_lock(hashtextextended(?,19))::text",String.class,p.root.toString());
        var saved=db.queryForList("SELECT payload::text FROM market_revision WHERE id=?",String.class,id);
        if (!saved.isEmpty()) return decode(saved.getFirst(),JsonNode.class);
        var decision=decode(db.queryForObject("""
                SELECT (to_jsonb(v)||jsonb_build_object('detected_at',p.detected_at,'submitter',p.submitter))::text
                FROM market_proposal p JOIN market_verdict v USING(id)
                WHERE p.id=? AND p.purpose=? AND p.root=? AND p.predecessor=? AND p.source=? AND p.amendment=?
                """,String.class,id,p.purpose.name(),p.root,p.predecessor,p.source,p.amendment),JsonNode.class);
        var raw=original(p.root,p.purpose);
        var replacement=candidate(p);
        require(digest(raw).equals(decision.path("original_hash").asText())
                && digest(encode(p)+"|"+replacement+"|"+policy).equals(decision.path("replacement_hash").asText()));
        var previous=asOf(p.root,now());
        int sequence=previous.path("revision").asInt()+1;
        require(p.predecessor.toString().equals(previous.path("id").asText(p.root.toString())));
        boolean withdraw="WITHDRAW".equals(decision.path("action").asText());
        require(!withdraw || sequence>1 && !"WITHDRAW".equals(previous.path("action").asText()));
        var event=mapper.createObjectNode().put("schemaVersion",1).put("id",id.toString())
                .put("kind",p.purpose.name()).put("revision",sequence).put("root",p.root.toString())
                .put("predecessor",p.predecessor.toString()).put("policy",policy)
                .put("action",withdraw?"WITHDRAW":"REPLACE").put("currentQuoteEligible",false)
                .put("continuity","UNPROVEN").put("analyticsEligible",false);
        event.set("request",mapper.valueToTree(p));
        event.set("review",decision);
        if (!withdraw) {
            if (p.purpose==Purpose.HISTORY) history(p,raw,replacement,event);
            else corrected(p,raw,event);
        } else require(previous.path("request").path("canonical").asText().equals(p.canonical.toString())
                && previous.path("request").path("token").asLong()==p.token
                && previous.path("request").path("bucket").asText().equals(p.bucket.toString())
                && previous.path("request").path("source").asText().equals(p.source));
        var at=now();
        require(!p.received.isAfter(at));
        event.put("availableAt",at.toString());
        var body=encode(event);
        db.update("INSERT INTO market_revision VALUES (?,?,?,?,?,?::jsonb)",id,p.root,p.predecessor,sequence,Timestamp.from(at),body);
        db.update("INSERT INTO market_notice(id,stream,payload) VALUES (?,?,?::jsonb)",id,"review/"+p.root,body);
        return event;
    }

    private ContractSessions.Schedule validate(Proposal p,Instant end,Instant observed) {
        var binding=contracts.at(ProviderName.valueOf(p.source),p.token,p.bucket,end,observed).orElseThrow();
        require(p.canonical.equals(binding.instrument().canonicalInstrumentId()));
        return sessions.at(p.bucket.atZone(IST_ZONE_ID).toLocalDate(),p.token,p.canonical,now());
    }

    private void history(Proposal p,String raw,String replacement,ObjectNode event) {
        var old=decode(raw,HistoricalArchiveRecord.class);
        var next=decode(replacement,HistoricalArchiveRecord.class);
        old.checkCompletion();
        next.checkCompletion();
        require(old.provider().equals(p.source) && p.source.equals(next.provider())
                && old.providerInstrumentToken()==p.token && next.providerInstrumentToken()==p.token
                && old.canonicalInstrumentId().equals(p.canonical.toString())
                && old.canonicalInstrumentId().equals(next.canonicalInstrumentId())
                && old.bucketStartTime().equals(p.bucket) && next.bucketStartTime().equals(p.bucket)
                && old.bucketEndTime().equals(next.bucketEndTime()) && old.exchange().equals(next.exchange())
                && old.tradingSymbol().equals(next.tradingSymbol()) && old.segment().equals(next.segment())
                && old.interval().equals(next.interval()) && old.sourceSystem().equals(next.sourceSystem())
                && next.archiveSequence()==0 && !p.published.isBefore(next.bucketEndTime())
                && next.low().signum()>0 && next.low().compareTo(next.open().min(next.close()))<=0
                && next.high().compareTo(next.open().max(next.close()))>=0 && next.volume()>=0
                && (next.openInterest()==null || next.openInterest()>=0));
        var plan=validate(p,old.bucketEndTime(),old.ingestedAt());
        var frame=com.marketdata.candle.model.TimeFrame.declared(old.interval(),old.provider());
        require(plan.validPrice(next.open()) && plan.validPrice(next.high())
                && plan.validPrice(next.low()) && plan.validPrice(next.close()));
        require(frame==com.marketdata.candle.model.TimeFrame.ONE_DAY ? plan.hours().isTradingDay()
                : SessionBuckets.check(plan.hours(),frame,p.bucket)==SessionBuckets.Alignment.FULL
                && plan.permits(p.bucket,next.bucketEndTime()));
        event.put("calendar",plan.version());
        event.set("bar",mapper.valueToTree(next));
        event.put("invalidate","FIXED_BAR_AND_DEPENDENTS");
    }

    private void corrected(Proposal p,String raw,ObjectNode event) {
        owner.lockCurrentOwner();
        var original=decode(raw,QuarantineEnvelope.class);
        var tick=original.rejectedTick();
        var wire=tick.wireObservation();
        var delivery=wire.delivery();
        var t=tick.exchangeTimestamp();
        require(p.conflict==null && original.quarantineId().equals(p.root) && "KITE".equals(p.source)
                && p.source.equals(original.provider()) && p.source.equals(delivery.provider())
                && original.instrumentToken()==p.token && tick.instrumentToken()==p.token
                && p.canonical.toString().equals(original.canonicalInstrumentId())
                && tick.timestampSource()==TimestampSource.EXCHANGE_WIRE && !t.isAfter(tick.systemIngressTimestamp())
                && p.bucket.equals(t.truncatedTo(ChronoUnit.MINUTES)) && !original.violations().isEmpty()
                && p.price.signum()>0 && p.cumulative!=null && p.cumulative>=0 && (p.oi==null || p.oi>=0));
        var end=p.bucket.plusSeconds(60);
        require(!now().isBefore(end));
        var plan=validate(p,end,tick.systemIngressTimestamp());
        require(plan.permits(p.bucket,end));
        var authority=contracts.at(ProviderName.KITE,p.token,p.bucket,end,tick.systemIngressTimestamp()).orElseThrow();
        require(authority.bindings().size()==1 && authority.bindings().getFirst().version().equals(wire.masterVersion())
                && authority.instrument().tickSize().signum()>0
                && p.price.remainder(authority.instrument().tickSize()).signum()==0
                && plan.product()!=com.marketdata.instrument.canonical.InstrumentClass.INDEX);
        var key=delivery.key();
        require(Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS(SELECT FROM quarantine_original WHERE id=? AND delivery=? AND owner_id=?)
                  AND NOT EXISTS(SELECT FROM market_tick_observations WHERE delivery_id=?)
                  AND NOT EXISTS(SELECT FROM market_revision WHERE payload->>'delivery'=? AND root<>?)
                """,Boolean.class,p.root,key,owner.executionId(),key,key,p.root)));
        db.update("""
                INSERT INTO reviewed_delivery VALUES (?,?,?,?) ON CONFLICT(root) DO NOTHING
                """,key,p.root,p.canonical,Timestamp.from(p.bucket));
        event.put("delivery",key).put("owner",owner.executionId().toString()).put("calendar",plan.version())
                .put("receipt",tick.systemIngressTimestamp().toString()).put("exchangeTime",t.toString())
                .put("invalidate","MINUTE_AND_SUBSEQUENT_COUNTER_DEPENDENCIES");
        event.set("reasons",mapper.valueToTree(original.violations()));
        event.set("bar",mapper.valueToTree(ReviewedMinute.build(db,p,plan,tick,now())));
    }
}
