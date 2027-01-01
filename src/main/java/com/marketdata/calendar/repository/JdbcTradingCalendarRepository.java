package com.marketdata.calendar.repository;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.SpecialSessionType;
import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingHoliday;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Array;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.*;
import java.util.stream.Collectors;

@Repository
public class JdbcTradingCalendarRepository implements TradingCalendarRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcTradingCalendarRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public Optional<String> attestedVersion(int year, MarketSegment segment, java.time.Instant asOf) {
        if (segment != MarketSegment.NSE_EQUITY && segment != MarketSegment.NSE_FNO)
            return Optional.empty();
        return jdbcTemplate.query("""
                SELECT a.id FROM (
                    SELECT * FROM market_calendar_attestation
                    WHERE calendar_year=:year AND segment=:segment
                      AND known_at<=least(:cut,statement_timestamp())
                    ORDER BY known_at DESC LIMIT 1) a
                JOIN market_reviewer r ON r.actor=a.actor AND r.source=a.source AND r.purpose='STATUS'
                WHERE a.expected_digest=calendar_exception_digest(a.calendar_year,a.segment)
                """, new MapSqlParameterSource("year",year).addValue("segment",segment.name())
                .addValue("cut", java.sql.Timestamp.from(asOf.truncatedTo(java.time.temporal.ChronoUnit.MICROS))),
                (row,index) -> row.getString(1)).stream().findFirst();
    }

    private static final RowMapper<TradingHoliday> HOLIDAY_ROW_MAPPER = new RowMapper<>() {
        @Override
        public TradingHoliday mapRow(ResultSet rs, int rowNum) throws SQLException {
            LocalDate date = rs.getDate("holiday_date").toLocalDate();
            String desc = rs.getString("description");
            boolean clearingOnly = rs.getBoolean("is_clearing_only");

            Array array = rs.getArray("affected_segments");
            Set<MarketSegment> segments = new HashSet<>();
            if (array != null) {
                String[] strSegments = (String[]) array.getArray();
                for (String s : strSegments) {
                    segments.add(MarketSegment.valueOf(s));
                }
            }

            return new TradingHoliday(date, desc, segments, clearingOnly);
        }
    };

    private static final RowMapper<SpecialTradingSession> SPECIAL_ROW_MAPPER = new RowMapper<>() {
        @Override
        public SpecialTradingSession mapRow(ResultSet rs, int rowNum) throws SQLException {
            LocalDate date = rs.getDate("session_date").toLocalDate();
            java.sql.Time preOpenTime = rs.getTime("pre_open_start");
            LocalTime preOpen = preOpenTime != null ? preOpenTime.toLocalTime() : null;
            LocalTime start = rs.getTime("trading_start").toLocalTime();
            LocalTime end = rs.getTime("trading_end").toLocalTime();
            String reason = rs.getString("reason");
            String sessionTypeStr = rs.getString("session_type");
            SpecialSessionType sessionType = sessionTypeStr != null
                    ? SpecialSessionType.valueOf(sessionTypeStr) : SpecialSessionType.MUHURAT;

            Array array = rs.getArray("affected_segments");
            Set<MarketSegment> segments = new HashSet<>();
            if (array != null) {
                String[] strSegments = (String[]) array.getArray();
                for (String s : strSegments) {
                    segments.add(MarketSegment.valueOf(s));
                }
            }

            return new SpecialTradingSession(date, preOpen, start, end, reason, segments, sessionType);
        }
    };

    @Override
    @Transactional
    public void saveHolidays(Collection<TradingHoliday> holidays) {
        if (holidays == null || holidays.isEmpty()) return;

        String sql = """
            INSERT INTO exchange_holidays (holiday_date, description, affected_segments, is_clearing_only)
            VALUES (:date, :desc, :segments, :clearingOnly)
            ON CONFLICT (holiday_date) DO UPDATE SET
                description = EXCLUDED.description,
                affected_segments = EXCLUDED.affected_segments,
                is_clearing_only = EXCLUDED.is_clearing_only
        """;

        List<MapSqlParameterSource> batch = new ArrayList<>(holidays.size());
        for (TradingHoliday h : holidays) {
            String[] segStrings = h.affectedSegments().stream().map(Enum::name).toArray(String[]::new);
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("date", Date.valueOf(h.holidayDate()))
                    .addValue("desc", h.description())
                    .addValue("segments", segStrings)
                    .addValue("clearingOnly", h.isClearingHolidayOnly());
            batch.add(params);
        }

        jdbcTemplate.batchUpdate(sql, batch.toArray(new MapSqlParameterSource[0]));
    }

    @Override
    public List<TradingHoliday> getHolidaysForYear(int year) {
        String sql = """
            SELECT * FROM exchange_holidays
            WHERE EXTRACT(YEAR FROM holiday_date) = :year
            ORDER BY holiday_date ASC
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource("year", year), HOLIDAY_ROW_MAPPER);
    }

    @Override
    public Optional<TradingHoliday> findHoliday(LocalDate date) {
        String sql = "SELECT * FROM exchange_holidays WHERE holiday_date = :date";
        List<TradingHoliday> res = jdbcTemplate.query(sql, new MapSqlParameterSource("date", Date.valueOf(date)), HOLIDAY_ROW_MAPPER);
        return res.isEmpty() ? Optional.empty() : Optional.of(res.getFirst());
    }

    @Override
    @Transactional
    public void saveSpecialSessions(Collection<SpecialTradingSession> sessions) {
        if (sessions == null || sessions.isEmpty()) return;

        String sql = """
            INSERT INTO special_trading_sessions (session_date, pre_open_start, trading_start, trading_end, reason, affected_segments, session_type)
            VALUES (:date, :preOpen, :start, :end, :reason, :segments, :sessionType)
            ON CONFLICT (session_date) DO UPDATE SET
                pre_open_start = EXCLUDED.pre_open_start,
                trading_start = EXCLUDED.trading_start,
                trading_end = EXCLUDED.trading_end,
                reason = EXCLUDED.reason,
                affected_segments = EXCLUDED.affected_segments,
                session_type = EXCLUDED.session_type
        """;

        List<MapSqlParameterSource> batch = new ArrayList<>(sessions.size());
        for (SpecialTradingSession s : sessions) {
            String[] segStrings = s.segments().stream().map(Enum::name).toArray(String[]::new);
            // preOpenStart is nullable (e.g. an EARLY_CLOSURE session may only curate a shortened
            // close, relying on the standard morning open) -- must not NPE on null here.
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("date", Date.valueOf(s.sessionDate()))
                    .addValue("preOpen", s.preOpenStart() != null ? java.sql.Time.valueOf(s.preOpenStart()) : null, java.sql.Types.TIME)
                    .addValue("start", java.sql.Time.valueOf(s.regularTradingStart()))
                    .addValue("end", java.sql.Time.valueOf(s.regularTradingEnd()))
                    .addValue("reason", s.sessionReason())
                    .addValue("segments", segStrings)
                    .addValue("sessionType", s.sessionType().name());
            batch.add(params);
        }

        jdbcTemplate.batchUpdate(sql, batch.toArray(new MapSqlParameterSource[0]));
    }

    @Override
    public Optional<SpecialTradingSession> findSpecialSession(LocalDate date) {
        String sql = "SELECT * FROM special_trading_sessions WHERE session_date = :date";
        List<SpecialTradingSession> res = jdbcTemplate.query(sql, new MapSqlParameterSource("date", Date.valueOf(date)), SPECIAL_ROW_MAPPER);
        return res.isEmpty() ? Optional.empty() : Optional.of(res.getFirst());
    }

    @Override
    public List<SpecialTradingSession> getSpecialSessionsForYear(int year) {
        String sql = """
            SELECT * FROM special_trading_sessions
            WHERE EXTRACT(YEAR FROM session_date) = :year
            ORDER BY session_date ASC
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource("year", year), SPECIAL_ROW_MAPPER);
    }
}