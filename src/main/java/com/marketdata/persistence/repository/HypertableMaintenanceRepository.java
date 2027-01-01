package com.marketdata.persistence.repository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.persistence.entity.ArchiveManifestEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

@Repository
public class HypertableMaintenanceRepository {

    private static final Logger log = LoggerFactory.getLogger(HypertableMaintenanceRepository.class);

    private final JdbcTemplate jdbcTemplate;

    public HypertableMaintenanceRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * Compresses uncompressed TimescaleDB chunks older than the specified interval (e.g., '2 days').
     */
    public int compressOlderChunks(String hypertableName, String olderThanInterval) {
        String findChunksSql = String.format(
                "SELECT show_chunks('%s', older_than => INTERVAL '%s')",
                hypertableName, olderThanInterval
        );

        List<String> chunks = jdbcTemplate.queryForList(findChunksSql, String.class);
        int compressedCount = 0;

        for (String chunk : chunks) {
            try {
                jdbcTemplate.execute(String.format("SELECT compress_chunk('%s', if_not_compressed => true)", chunk));
                compressedCount++;
            } catch (Exception e) {
                log.warn("Failed or skipped compressing chunk {} on {}: {}", chunk, hypertableName, e.getMessage());
            }
        }

        if (compressedCount > 0) {
            log.info("Compressed {} chunks on hypertable {}", compressedCount, hypertableName);
        }
        return compressedCount;
    }

    /**
     * Retire only the exact dates, content and manifest versions proved by the caller.
     * The lock prevents a late append or manifest change between the check and the drop.
     * Busy tables defer maintenance. This runs only for explicitly enabled EOD retirement.
     */
    @Transactional(timeoutString = "${marketdata.archive.retention-timeout-seconds:30}")
    public List<String> dropExpiredChunks(String hypertableName, Instant cutoff,
                                           Map<LocalDate, ArchiveManifestEntity> proofs,
                                           Predicate<ArchiveManifestEntity> matchesContent) {
        if (!"market_ticks".equals(hypertableName) || proofs.isEmpty()
                || !TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Missing transactional tick retirement scope");
        }
        var zone = MarketTimeConstants.IST_ZONE_ID;
        if (!cutoff.equals(cutoff.atZone(zone).toLocalDate().atStartOfDay(zone).toInstant())) {
            throw new IllegalArgumentException("Retention cutoff must be the verified trading-day boundary");
        }
        jdbcTemplate.execute("LOCK TABLE market_ticks, market_tick_deliveries, archive_manifests IN SHARE MODE NOWAIT");
        var current = findDistinctTradingDatesWithDataOlderThan(hypertableName, cutoff, zone);
        if (current.size() != proofs.size() || !proofs.keySet().containsAll(current)) {
            throw new IllegalStateException("Retention date set changed during review");
        }
        // V50 omits identified physical projections from the read view. Each must still be
        // represented, byte for byte, by its authoritative delivery before retirement.
        var stranded = jdbcTemplate.queryForObject("""
                SELECT EXISTS (SELECT FROM market_ticks t
                    WHERE t.time < ? AND t.observation_provenance #>> '{wire,delivery}' IS NOT NULL
                      AND NOT EXISTS (SELECT FROM market_tick_deliveries d
                          WHERE d.instrument_token=t.instrument_token AND d.time=t.time AND d.tick_id=t.tick_id
                            AND to_jsonb(d)-'delivery_id'=to_jsonb(t)))
                """, Boolean.class, Timestamp.from(cutoff));
        if (!Boolean.FALSE.equals(stranded)) {
            throw new IllegalStateException("Unreconciled legacy tick projection");
        }
        for (LocalDate date : current) {
            var proof = proofs.get(date);
            var confirmed = jdbcTemplate.queryForObject("""
                    SELECT EXISTS (SELECT FROM archive_manifests
                      WHERE manifest_id=? AND target_table='market_ticks' AND trading_date=?
                        AND status='VERIFIED' AND storage_uri=? AND checksum_sha256=?
                        AND record_count=? AND compressed_size_bytes=?
                        AND record_count=(SELECT count(*) FROM market_tick_observations WHERE time>=? AND time<?))
                    """, Boolean.class, proof.manifestId(), java.sql.Date.valueOf(date), proof.storageUri(),
                    proof.checksumSha256(), proof.recordCount(), proof.compressedSizeBytes(),
                    Timestamp.from(date.atStartOfDay(zone).toInstant()),
                    Timestamp.from(date.plusDays(1).atStartOfDay(zone).toInstant()));
            if (!Boolean.TRUE.equals(confirmed) || !matchesContent.test(proof)) {
                throw new IllegalStateException("Retention proof changed or does not match rows for " + date);
            }
        }
        // An interval would be relative to database NOW(), extending beyond the verified IST midnight.
        List<String> dropped = jdbcTemplate.queryForList(
                "SELECT drop_chunks('market_ticks', older_than => CAST(? AS timestamptz))",
                String.class, Timestamp.from(cutoff));
        if (!dropped.isEmpty()) {
            log.info("Dropped {} expired TimescaleDB chunks from {}: {}", dropped.size(), hypertableName, dropped);
        }
        return dropped;
    }

    /**
     * Part 5 / B1: every distinct trading date (in {@code zone}) that still has at least one row
     * in {@code hypertableName} older than {@code cutoff}. Used by the retention gate to prove
     * archival coverage for every date eligible to be dropped -- not just the single cutoff date
     * -- before {@link #dropExpiredChunks} is ever invoked.
     */
    public List<java.time.LocalDate> findDistinctTradingDatesWithDataOlderThan(
            String hypertableName, java.time.Instant cutoff, java.time.ZoneId zone) {
        String sql = String.format(
                "SELECT DISTINCT (time AT TIME ZONE '%s')::date AS trading_date FROM %s WHERE time < ? ORDER BY trading_date",
                zone.getId(), hypertableName);
        return jdbcTemplate.query(sql,
                (rs, rowNum) -> rs.getDate("trading_date").toLocalDate(),
                java.sql.Timestamp.from(cutoff));
    }
}