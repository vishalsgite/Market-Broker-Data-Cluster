package com.marketdata.historical.coverage;

import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.HistoricalInterval;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

@Repository
public class JdbcCoverageLedgerRepository implements CoverageLedgerRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcCoverageLedgerRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void upsert(CoverageLedgerEntry entry) {
        String sql = """
            INSERT INTO historical_coverage_ledger (
                instrument_token, trading_symbol, timeframe, trading_date, is_derivative,
                candle_count, expected_candle_count, status, first_candle, last_candle, checked_at,
                source, source_job_id, coordinates_checked_at
            ) VALUES (
                :token, :symbol, :timeframe, :tradingDate, :isDerivative,
                :candleCount, :expectedCandleCount, :status, :firstCandle, :lastCandle, :checkedAt,
                :source, :sourceJobId, :checkedAt
            )
            ON CONFLICT (instrument_token, timeframe, trading_date) DO UPDATE SET
                trading_symbol = EXCLUDED.trading_symbol,
                is_derivative = EXCLUDED.is_derivative,
                candle_count = EXCLUDED.candle_count,
                expected_candle_count = EXCLUDED.expected_candle_count,
                status = EXCLUDED.status,
                first_candle = EXCLUDED.first_candle,
                last_candle = EXCLUDED.last_candle,
                checked_at = EXCLUDED.checked_at,
                source = EXCLUDED.source,
                source_job_id = EXCLUDED.source_job_id,
                coordinates_checked_at = EXCLUDED.coordinates_checked_at
            """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", entry.instrumentToken())
                .addValue("symbol", entry.tradingSymbol())
                .addValue("timeframe", entry.timeframe().getCode())
                .addValue("tradingDate", java.sql.Date.valueOf(entry.tradingDate()))
                .addValue("isDerivative", entry.isDerivative())
                .addValue("candleCount", entry.candleCount())
                .addValue("expectedCandleCount", entry.expectedCandleCount())
                .addValue("status", entry.status().name())
                .addValue("firstCandle", entry.firstCandle() == null ? null : entry.firstCandle().atOffset(java.time.ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                .addValue("lastCandle", entry.lastCandle() == null ? null : entry.lastCandle().atOffset(java.time.ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                .addValue("checkedAt", Timestamp.from(entry.checkedAt()))
                .addValue("source", entry.source().name())
                .addValue("sourceJobId", entry.sourceJobId(), Types.OTHER);
        jdbcTemplate.update(sql, params);
    }

    @Override
    public List<CoverageLedgerEntry> findGaps(long instrumentToken, TimeFrame timeframe, LocalDate from, LocalDate to) {
        String sql = """
            SELECT instrument_token, trading_symbol, timeframe, trading_date, is_derivative,
                   candle_count, expected_candle_count,
                   CASE WHEN status = 'COMPLETE' THEN 'PARTIAL' ELSE status END AS status,
                   first_candle, last_candle, checked_at,
                   source, source_job_id
            FROM historical_coverage_ledger
            WHERE instrument_token = :token
              AND timeframe = :timeframe
              AND trading_date BETWEEN :from AND :to
              AND (status <> 'COMPLETE' OR coordinates_checked_at IS DISTINCT FROM checked_at)
            ORDER BY trading_date
            """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("timeframe", timeframe.getCode())
                .addValue("from", java.sql.Date.valueOf(from))
                .addValue("to", java.sql.Date.valueOf(to));
        return jdbcTemplate.query(sql, params, LEDGER_ROW_MAPPER);
    }

    @Override
    public CandleDayCount countCandlesForDay(long instrumentToken, TimeFrame timeframe, LocalDate tradingDate) {
        String sql = """
            SELECT bucket
            FROM market_candles_1m
            WHERE instrument_token = :token
              AND timeframe = :timeframe
              AND bucket >= :dayStart
              AND bucket < :dayEnd
              AND is_closed AND NOT is_synthetic
            """;
        Instant dayStart = tradingDate.atStartOfDay(IST_ZONE).toInstant();
        Instant dayEnd = tradingDate.plusDays(1).atStartOfDay(IST_ZONE).toInstant();
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("timeframe", timeframe.getCode())
                .addValue("dayStart", Timestamp.from(dayStart))
                .addValue("dayEnd", Timestamp.from(dayEnd));
        return CandleDayCount.observed(jdbcTemplate.query(sql, params,
                (rs, rowNum) -> rs.getTimestamp("bucket").toInstant()));
    }

    @Override
    public List<BackfilledInstrument> findDistinctBackfilledInstruments() {
        String sql = """
            SELECT DISTINCT instrument_token, trading_symbol, is_derivative, timeframe
            FROM historical_backfill_jobs
            ORDER BY instrument_token
            """;
        return jdbcTemplate.query(sql, (rs, rowNum) -> new BackfilledInstrument(
                rs.getLong("instrument_token"),
                rs.getString("trading_symbol"),
                rs.getBoolean("is_derivative"),
                TimeFrame.fromCode(HistoricalInterval.valueOf(rs.getString("timeframe")).getTimeFrameCode())
        ));
    }

    private static final java.time.ZoneId IST_ZONE = java.time.ZoneId.of("Asia/Kolkata");

    private static final RowMapper<CoverageLedgerEntry> LEDGER_ROW_MAPPER = new RowMapper<>() {
        @Override
        public CoverageLedgerEntry mapRow(ResultSet rs, int rowNum) throws SQLException {
            UUID sourceJobId = (UUID) rs.getObject("source_job_id");
            return new CoverageLedgerEntry(
                    rs.getLong("instrument_token"),
                    rs.getString("trading_symbol"),
                    timeframeFromCode(rs.getString("timeframe")),
                    rs.getDate("trading_date").toLocalDate(),
                    rs.getBoolean("is_derivative"),
                    rs.getInt("candle_count"),
                    rs.getInt("expected_candle_count"),
                    CoverageStatus.valueOf(rs.getString("status")),
                    rs.getTimestamp("first_candle") == null ? null : rs.getTimestamp("first_candle").toInstant(),
                    rs.getTimestamp("last_candle") == null ? null : rs.getTimestamp("last_candle").toInstant(),
                    rs.getTimestamp("checked_at").toInstant(),
                    CoverageSource.valueOf(rs.getString("source")),
                    sourceJobId
            );
        }
    };

    private static TimeFrame timeframeFromCode(String code) {
        try {
            return TimeFrame.fromCode(code);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("Unknown persisted timeframe code: " + code, e);
        }
    }

    @Override
    public List<Instant> jobCoordinates(BackfillJobProgress job) {
        // An equivalent retry can have an origin link instead of its own primary intent.
        return jdbcTemplate.query("""
                SELECT o.bucket_start_time
                FROM historical_archive_outbox o
                WHERE o.instrument_token = :token AND o.provider = :provider
                  AND o.timeframe = :timeframe AND o.source_system = :system
                  AND (o.source_job_id = :job OR EXISTS (
                      SELECT 1 FROM historical_archive_origin a
                      WHERE a.logical_event_id = o.logical_event_id AND a.source_job_id = :job))
                """, new MapSqlParameterSource()
                .addValue("job", job.jobId()).addValue("token", job.instrumentToken())
                .addValue("provider", job.provider()).addValue("timeframe", job.interval().name())
                .addValue("system", com.marketdata.historical.archive.HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL),
                (rs, n) -> rs.getTimestamp(1).toInstant());
    }

}
