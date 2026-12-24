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
    public record View(Status status, HistoricalArchiveRecord value) {}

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
                   AND source_system IN (?,?) ORDER BY revision DESC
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
        Status missing = Status.NO_EVIDENCE;
        for (var r : candidates) {
            // PostgreSQL may index two nanosecond keys at one microsecond.
            if (!bucket.equals(r.bucketStartTime())) continue;
            if (r.knownAt() == null) return new View(Status.UNKNOWN_KNOWLEDGE,null);
            if (r.knownAt().isAfter(cutoff)) {
                missing = Status.BEFORE_KNOWLEDGE;
                continue;
            }
            if ((r.archiveSequence()==0) != HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_NORMAL.equals(r.sourceSystem())
                    || r.archiveSequence()<0 || r.knownAt().isBefore(bucket))
                return new View(Status.CONFLICT,null);
            if (winner == null) winner = r;
            else if (winner.archiveSequence() == r.archiveSequence()
                    || !winner.bucketEndTime().equals(r.bucketEndTime())
                    || winner.providerInstrumentToken()!=r.providerInstrumentToken()
                    || !winner.exchange().equals(r.exchange()) || !winner.segment().equals(r.segment()))
                return new View(Status.CONFLICT,null);
        }
        return winner == null ? new View(missing,null) : new View(Status.AVAILABLE,winner);
    }
}
