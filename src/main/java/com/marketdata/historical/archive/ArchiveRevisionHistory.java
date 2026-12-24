package com.marketdata.historical.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * Reconstruct the live-origin revision known at a cutoff from committed SQL evidence.
 * The decision is independent of Kafka, Iceberg snapshot visibility and wall-clock replay time.
 */
@Repository
public class ArchiveRevisionHistory {
    public enum Status { AVAILABLE, NO_EVIDENCE, BEFORE_KNOWLEDGE, UNKNOWN_KNOWLEDGE, CONFLICT }
    /** Diagnostic archive availability. No projection or acquisition proof is implied. */
    public record View(Status status, HistoricalArchiveRecord value) {
        public boolean eligibleForTrustedAnalytics() { return false; }
    }

    private final JdbcTemplate jdbc;
    private final ObjectMapper json;

    public ArchiveRevisionHistory(JdbcTemplate jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public View liveAt(UUID canonical, String provider, String interval, Instant bucket, Instant cutoff) {
        Objects.requireNonNull(cutoff);
        var candidates = jdbc.query("""
                SELECT payload::text, revision, source_system, logical_event_id
                  FROM historical_archive_outbox
                 WHERE canonical_instrument_id=? AND provider=? AND timeframe=? AND bucket_start_time=?
                   AND source_system IN (?,?) ORDER BY revision ASC
                """, (rs, n) -> {
            try {
                var row = json.readValue(rs.getString(1), HistoricalArchiveRecord.class);
                if (!canonical.toString().equals(row.canonicalInstrumentId()) || !provider.equals(row.provider())
                        || !interval.equals(row.interval()) || row.archiveSequence() != rs.getInt(2)
                        || !rs.getString(3).equals(row.sourceSystem())
                        || !HistoricalArchiveRecord.computeLogicalEventId(row.canonicalInstrumentId(),provider,
                        interval,row.bucketStartTime(),row.sourceSystem(),row.archiveSequence())
                        .equals(rs.getObject(4,UUID.class)))
                    throw new IllegalStateException("Inconsistent archive index");
                return row;
            } catch (com.fasterxml.jackson.core.JsonProcessingException bad) {
                throw new IllegalStateException("Unreadable archive version",bad);
            }
        }, canonical, provider, interval, Timestamp.from(bucket), HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_NORMAL,
                HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_CORRECTION);
        HistoricalArchiveRecord winner = null;
        HistoricalArchiveRecord previous = null;
        for (var r : candidates) {
            // PostgreSQL may index two nanosecond keys at one microsecond.
            if (!bucket.equals(r.bucketStartTime())) continue;
            try {
                r.checkCompletion();
            } catch (IllegalArgumentException impossible) {
                return new View(Status.CONFLICT, null);
            }
            // Validate the chain before applying the cutoff. A backdated higher revision
            // must not win merely because its real predecessor is still in the future.
            if (r.knownAt() == null) return new View(Status.UNKNOWN_KNOWLEDGE, null);
            if ((r.archiveSequence() == 0) != HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_NORMAL.equals(r.sourceSystem())
                    || r.archiveSequence() != (previous == null ? 0 : previous.archiveSequence() + 1)
                    || previous != null && (r.knownAt().isBefore(previous.knownAt())
                        || !previous.bucketEndTime().equals(r.bucketEndTime())
                        || previous.providerInstrumentToken() != r.providerInstrumentToken()
                        || !Objects.equals(previous.tradingSymbol(), r.tradingSymbol())
                        || !Objects.equals(previous.exchange(), r.exchange())
                        || !Objects.equals(previous.segment(), r.segment())))
                return new View(Status.CONFLICT, null);
            previous = r;
            if (!r.knownAt().isAfter(cutoff)) winner = r;
        }
        if (winner != null) return new View(Status.AVAILABLE, winner);
        return new View(previous == null ? Status.NO_EVIDENCE : Status.BEFORE_KNOWLEDGE, null);
    }
}
