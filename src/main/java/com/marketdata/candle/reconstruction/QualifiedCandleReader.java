package com.marketdata.candle.reconstruction;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.reconstruction.CandleCoverageLedger.Entry;
import com.marketdata.candle.reconstruction.CandleCoverageLedger.Input;
import com.marketdata.candle.reconstruction.CandleCoverageLedger.Inventory;
import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.historical.archive.ArchiveRevisionHistory;
import com.marketdata.historical.archive.HistoricalArchiveRecord;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.observation.ObservationOrder;
import com.marketdata.persistence.entity.TickProvenance;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Local inventory v1. Re-evaluate negative evidence on every read. This is a conservative
 * current authorization for a source cutoff, never a reconstruction of a past SQL commit.
 */
@Service
public class QualifiedCandleReader {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;
    public enum Coverage {
        UNKNOWN_PROVIDER, ADMISSION_REFUSED, TRANSPORT_INTERRUPTED, APPLICATION_INTERRUPTED,
        MAPPING_MISSING, OBSERVATION_MISSING, QUARANTINED, PARTIAL_RECOVERY, REDUCED_RESOLUTION,
        INVALID, COMPLETE_LOCAL, RECOVERED_ORIGINAL
    }

    public record Decision(Coverage coverage, ArchiveRevisionHistory.Status availability,
                           SessionBuckets.Alignment alignment, List<UUID> evidence,
                           Instant evidenceAt, CandleBar eligibleCandle) {
        public boolean eligible() { return eligibleCandle != null; }
    }

    private final JdbcTemplate db;
    private final ObjectMapper mapper;
    private final ArchiveRevisionHistory history;
    private final CandleCoverageLedger ledger;
    private final TradingCalendarService calendar;
    private final CanonicalInstrumentMappingService mappings;

    public QualifiedCandleReader(JdbcTemplate db, ObjectMapper mapper, ArchiveRevisionHistory history,
                                 CandleCoverageLedger ledger, TradingCalendarService calendar,
                                 CanonicalInstrumentMappingService mappings) {
        this.db = db;
        this.mapper = mapper;
        this.history = history;
        this.ledger = ledger;
        this.calendar = calendar;
        this.mappings = mappings;
    }

    private static Decision withheld(Coverage reason, ArchiveRevisionHistory.Status status,
                                     SessionBuckets.Alignment alignment, List<UUID> receipts) {
        return new Decision(reason, status, alignment, receipts, null, null);
    }

    @Transactional(isolation = Isolation.REPEATABLE_READ, readOnly = true)
    public Decision at(UUID id, ProviderName provider, TimeFrame frame, Instant start, Instant cutoff) {
        Objects.requireNonNull(cutoff);
        if (frame == TimeFrame.ONE_DAY)
            return withheld(Coverage.UNKNOWN_PROVIDER, null, SessionBuckets.Alignment.UNVERIFIED, List.of());
        var bars = new ArrayList<CandleBar>();
        var references = new ArrayList<UUID>();
        HistoricalArchiveRecord first = null;
        com.marketdata.calendar.service.ContractSessions.Schedule plan = null;
        UUID master = null;
        UUID source = null;
        Long lastVolume = null;
        Instant evidenceAt = null;
        boolean recovered = false;
        for (int minute = 0; minute < frame.getDuration().toMinutes(); minute++) {
            var time = start.plusSeconds(60L * minute);
            var view = history.liveAt(id, provider.name(), TimeFrame.ONE_MINUTE.name(), time, cutoff);
            var row = view.value();
            if (row == null)
                return withheld(view.status() == ArchiveRevisionHistory.Status.CONFLICT
                        ? Coverage.INVALID : Coverage.OBSERVATION_MISSING,
                        view.status(), SessionBuckets.Alignment.UNVERIFIED, references);
            if (first == null) {
                first = row;
                var segment = segment(row);
                var window = sessions != null || segment == null ? null : calendar.getSessionWindow(
                        time.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate(), segment);
                if (sessions != null) {
                    try {
                        plan = sessions.at(time.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate(),
                                row.providerInstrumentToken(),id,cutoff);
                        window = plan.hours();
                        if (segment!=window.segment() || !plan.permits(start,start.plus(frame.getDuration())))
                            return withheld(Coverage.INVALID,view.status(),SessionBuckets.check(window,frame,start),references);
                    } catch (com.marketdata.calendar.service.ContractSessions.MissingTerms missing) {
                        return withheld(Coverage.MAPPING_MISSING,view.status(),SessionBuckets.Alignment.UNVERIFIED,references);
                    }
                }
                var alignment = SessionBuckets.check(window, frame, start);
                if (alignment != SessionBuckets.Alignment.FULL)
                    return withheld(Coverage.INVALID, view.status(), alignment, references);
                var mapping = mappings.historicalCoverage(provider, row.providerInstrumentToken(),
                        start, start.plus(frame.getDuration()));
                if (mapping == null || !mapping.isFullyResolved() || !id.equals(mapping.canonicalInstrumentId())
                        || mapping.vintage() != null && mapping.vintage().bindings().stream()
                                .anyMatch(binding -> binding.available().isAfter(cutoff)))
                    return withheld(Coverage.MAPPING_MISSING, view.status(), alignment, references);
            }
            if (row.recordId() == null || row.providerInstrumentToken() != first.providerInstrumentToken()
                    || !Objects.equals(row.exchange(), first.exchange())
                    || !Objects.equals(row.segment(), first.segment())
                    || !Objects.equals(row.tradingSymbol(), first.tradingSymbol()))
                return withheld(Coverage.INVALID, view.status(), SessionBuckets.Alignment.FULL, references);

            var entries = ledger.entries(provider.name(), id, row.providerInstrumentToken(),
                    time, row.bucketEndTime(), row.recordId());
            var receipt = entries.stream().filter(e -> e.inventory() != null && !e.recorded().isAfter(cutoff))
                    .findFirst().orElse(null);
            var issues = entries.stream().filter(e -> e.inventory() == null).toList();
            issues.forEach(e -> references.add(e.id()));
            if (receipt == null)
                return withheld(issues.isEmpty() ? Coverage.UNKNOWN_PROVIDER : reason(issues.getFirst()),
                        view.status(), SessionBuckets.Alignment.FULL, references);

            var inventory = receipt.inventory();
            references.add(receipt.id());
            if (master == null) master = inventory.master();
            if (!master.equals(inventory.master()) || inventory.revision() != row.archiveSequence()
                    || receipt.recorded().isBefore(row.knownAt()) || !receiptOwnerClosed(receipt, row))
                return withheld(Coverage.APPLICATION_INTERRUPTED, view.status(), SessionBuckets.Alignment.FULL, references);
            for (var issue : issues) {
                if (!inventory.reconciled().contains(issue.id()) || !issue.recorded().isBefore(receipt.recorded())
                        || issue.missing() != null && inventory.expected().stream()
                        .noneMatch(t -> issue.missing().equals(t.delivery().key())))
                    return withheld(reason(issue), view.status(), SessionBuckets.Alignment.FULL, references);
            }
            var origin = inventory.expected().getFirst().delivery().generation();
            if (source != null && (!source.equals(origin) || !Objects.equals(lastVolume, inventory.previousVolume())))
                return withheld(Coverage.INVALID, view.status(), SessionBuckets.Alignment.FULL, references);
            source = origin;
            lastVolume = inventory.previousVolume();
            for (var item : inventory.expected()) if (item.cumulative() != null) lastVolume = item.cumulative();
            var verified = verify(id, row, inventory, plan);
            if (verified == null) return withheld(Coverage.INVALID, view.status(), SessionBuckets.Alignment.FULL, references);
            recovered |= !issues.isEmpty() || inventory.reconciled().contains(receipt.owner());
            bars.add(verified);
            if (evidenceAt == null || evidenceAt.isBefore(receipt.recorded())) evidenceAt = receipt.recorded();
        }
        // Derive only from the full expected ordered set. Never promote a stored partial rollup.
        var eligible = bars.size() == 1 ? bars.getFirst() : CommittedCandleReconstruction.rollUp(
                bars.getFirst().instrumentToken(), frame, bars, evidenceAt);
        return new Decision(recovered ? Coverage.RECOVERED_ORIGINAL : Coverage.COMPLETE_LOCAL,
                ArchiveRevisionHistory.Status.AVAILABLE, SessionBuckets.Alignment.FULL,
                List.copyOf(references), evidenceAt, eligible);
    }

    private static Coverage reason(Entry entry) {
        return Coverage.valueOf(entry.reason().name());
    }

    private static MarketSegment segment(HistoricalArchiveRecord row) {
        if (row.segment() == null || row.tradingSymbol() == null || row.tradingSymbol().isBlank()) return null;
        if ("NFO".equals(row.exchange()) && Set.of("NFO-OPT","NFO-FUT","NSE_FNO").contains(row.segment()))
            return MarketSegment.NSE_FNO;
        if ("NSE".equals(row.exchange()) && Set.of("NSE","EQ","INDICES","NSE_EQ").contains(row.segment()))
            return MarketSegment.NSE_EQUITY;
        return null;
    }

    private boolean receiptOwnerClosed(Entry receipt, HistoricalArchiveRecord row) {
        var expected = receipt.inventory().expected();
        var min = expected.stream().map(Input::receipt).min(Instant::compareTo).orElseThrow();
        var max = expected.stream().map(Input::receipt).max(Instant::compareTo).orElseThrow();
        return Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS (SELECT FROM gateway_execution
                    WHERE owner_id=? AND generation>0 AND acquired_at<=? AND fenced_at>=? AND fenced_at<=?
                    AND acquired_at<=? AND fenced_at>=? AND disposition_receipt IS NOT NULL
                    AND ((local_gap IS FALSE AND coalesce(local_pending,0)=0 AND coalesce(unconfirmed,0)=0
                          AND coalesce(quarantined,0)=0) OR ?))
                """, Boolean.class, receipt.owner(), Timestamp.from(min), Timestamp.from(max),
                Timestamp.from(receipt.recorded()), Timestamp.from(row.bucketStartTime()),
                Timestamp.from(row.bucketEndTime()), receipt.inventory().reconciled().contains(receipt.owner())));
    }

    private CandleBar verify(UUID id, HistoricalArchiveRecord row, Inventory proof,
                             com.marketdata.calendar.service.ContractSessions.Schedule plan) {
        var start = row.bucketStartTime();
        long token = row.providerInstrumentToken();
        var key = new CommittedCandleStore.Key(row.provider(), id, token, start);
        if (!CommittedCandleReconstruction.identity(key, start, TimeFrame.ONE_MINUTE, row.archiveSequence())
                .equals(row.recordId())) return null;
        if (Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS(SELECT FROM historical_archive_conflict c
                    JOIN historical_archive_outbox o USING (logical_event_id)
                    WHERE o.canonical_instrument_id=? AND o.provider=? AND o.timeframe=?
                      AND o.bucket_start_time=? AND o.revision<=?)
                """, Boolean.class, id, row.provider(), row.interval(), Timestamp.from(start),
                row.archiveSequence()))) return null;
        var expected = proof.expected();
        if (expected.stream().anyMatch(i -> !row.provider().equals(i.delivery().provider())
                || i.exchange().isBefore(start) || !i.exchange().isBefore(row.bucketEndTime())
                || i.price().signum() < 0 || i.oi() != null && i.oi() < 0
                || i.cumulative() != null && i.cumulative() < 0)) return null;
        var ordered = new ArrayList<CommittedCandleStore.Observation>();
        var ticks = db.query("""
                SELECT last_price, volume_traded, open_interest, delivery_id, observation_provenance::text,
                       last_traded_timestamp,last_traded_quantity
                FROM market_tick_observations WHERE candle_provider=? AND canonical_instrument_id=?
                  AND instrument_token=? AND time>=? AND time<?
                ORDER BY
                """ + ObservationOrder.sql(false) + " LIMIT ?", (r,n) -> {
            if (r.getString(4) == null || r.getString(5) == null) return null;
            try {
                var p = mapper.readValue(r.getString(5), TickProvenance.class);
                if (p.wire() == null || p.wire().delivery() == null || !proof.master().equals(p.wire().masterVersion())
                        || p.source() != TimestampSource.EXCHANGE_WIRE || p.effectiveExchange() == null
                        || p.receipt().isAfter(row.knownAt()) || !p.wire().delivery().key().equals(r.getString(4))) return null;
                var input=new Input(p.wire().delivery(), r.getBigDecimal(1), r.getObject(2, Long.class),
                        r.getObject(3, Long.class), p.receipt(), p.effectiveExchange());
                var trade=r.getTimestamp(6);
                ordered.add(new CommittedCandleStore.Observation(input.price(),input.cumulative(),input.oi(),null,
                        input.delivery().generation(),proof.master(),input.exchange(),
                        trade==null || p.exactLastTrade()!=null ? null : trade.toInstant(),r.getObject(7,Integer.class)));
                return input;
            } catch (JsonProcessingException invalid) {
                throw new IllegalStateException("Corrupt committed provenance", invalid);
            }
        }, row.provider(), id, token, Timestamp.from(start), Timestamp.from(row.bucketEndTime()),
                Math.addExact(expected.size(), 1));
        if (!expected.equals(ticks)) return null;
        List<CommittedCandleStore.Observation> observations=ordered;
        if (!CommittedCandleReconstruction.validCounters(observations, proof.previousVolume())) return null;
        if (plan!=null) {
            if (plan.tradeRequired() && start.equals(plan.open())
                    && !Objects.equals(proof.previousVolume(),sessions.openingCounter(plan,row.provider(),
                    ordered.getFirst().generation(),proof.master(),row.knownAt()))) return null;
            var selection=TradeEvidence.select(plan,start,ordered,proof.previousVolume());
            if (selection.unavailable()!=null || selection.trades().isEmpty()) return null;
            observations=selection.trades();
        }
        var result = CommittedCandleReconstruction.computeMinute(token, start, observations,
                proof.previousVolume(), row.knownAt());
        if (result.open().compareTo(row.open()) != 0 || result.high().compareTo(row.high()) != 0
                || result.low().compareTo(row.low()) != 0 || result.close().compareTo(row.close()) != 0
                || result.volume() != row.volume() || !Objects.equals(result.openInterest(), row.openInterest()))
            return null;
        // Do not qualify a synthetic, replaced or stale local projection.
        boolean materialized = Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS(SELECT FROM market_candles_1m
                    WHERE canonical_instrument_id=? AND instrument_token=? AND bucket=? AND timeframe='1m'
                    AND data_source='LIVE' AND is_closed AND NOT is_synthetic AND correction_sequence=?
                    AND open_price=? AND high_price=? AND low_price=? AND close_price=?
                    AND tick_count=? AND volume=? AND open_interest IS NOT DISTINCT FROM ?::bigint)
                """, Boolean.class, id, token, Timestamp.from(start), row.archiveSequence(), result.open(),
                result.high(), result.low(), result.close(), result.tickCount(), result.volume(), result.openInterest()));
        return materialized ? result : null;
    }
}
