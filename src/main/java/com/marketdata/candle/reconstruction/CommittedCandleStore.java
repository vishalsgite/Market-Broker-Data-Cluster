package com.marketdata.candle.reconstruction;

import com.marketdata.observation.ObservationOrder;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.persistence.entity.TickEntity;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;

@Repository
@ConditionalOnProperty(prefix = "marketdata.candle", name = "committed-reconstruction", havingValue = "true")
public class CommittedCandleStore {
    record Key(String provider, UUID canonicalId, long token, Instant bucket) {}
    record Observation(BigDecimal price, Long volume, Long oi, String authority, UUID generation, UUID master,
                       Instant exchange, Instant trade, Integer quantity) {
        Observation(BigDecimal price, Long volume, Long oi) {
            this(price, volume, oi, null, null, null, null, null, null);
        }
    }

    private static final String AUTHORITY = """
            jsonb_build_array(observation_provenance #>> '{wire,delivery,provider}',
                              observation_provenance #>> '{wire,delivery,generation}',
                              observation_provenance #>> '{wire,masterVersion}')::text
            """;

    private static final String SCOPE = """
            candle_provider = :provider AND canonical_instrument_id = :canonical AND instrument_token = :token
            """;
    private final NamedParameterJdbcTemplate jdbc;

    public CommittedCandleStore(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Shares the tick-insert transaction, including when ticks arrive by disk-spool replay. */
    public void enqueue(Collection<TickEntity> ticks, int[][] batchResults) {
        if (batchResults == null) return;
        var counts = java.util.Arrays.stream(batchResults).flatMapToInt(java.util.Arrays::stream).iterator();
        var keys = new TreeSet<>(Comparator.comparing(Key::provider).thenComparing(Key::canonicalId)
                .thenComparingLong(Key::token).thenComparing(Key::bucket));
        for (var tick : ticks) {
            if (!counts.hasNext()) throw new IllegalStateException("Tick batch returned incomplete update counts");
            int updated = counts.nextInt();
            if (updated == java.sql.Statement.EXECUTE_FAILED) throw new IllegalStateException("Tick batch did not commit");
            if (updated == 0 || tick.candleProvider() == null || tick.canonicalInstrumentId() == null) continue;
            keys.add(new Key(tick.candleProvider(), UUID.fromString(tick.canonicalInstrumentId()), tick.instrumentToken(),
                    tick.time().truncatedTo(ChronoUnit.MINUTES)));
        }
        if (keys.isEmpty()) return;
        jdbc.batchUpdate("""
                INSERT INTO live_candle_rebuild(provider, canonical_id, instrument_token, bucket, ready_at)
                VALUES (:provider, :canonical, :token, :bucket, :ready)
                ON CONFLICT (provider, canonical_id, instrument_token, bucket)
                DO UPDATE SET ready_at = LEAST(live_candle_rebuild.ready_at, EXCLUDED.ready_at)
                """, keys.stream().map(k -> params(k).addValue("ready", time(k.bucket().plusSeconds(61))))
                .toArray(MapSqlParameterSource[]::new));
    }

    Optional<Key> claim(Instant now) {
        return jdbc.query("""
                SELECT provider, canonical_id, instrument_token, bucket FROM live_candle_rebuild
                WHERE ready_at <= :now ORDER BY ready_at, bucket, provider, canonical_id, instrument_token
                LIMIT 1 FOR UPDATE SKIP LOCKED
                """, new MapSqlParameterSource("now", time(now)), (rs, n) -> new Key(rs.getString("provider"),
                rs.getObject("canonical_id", UUID.class), rs.getLong("instrument_token"),
                rs.getTimestamp("bucket").toInstant())).stream().findFirst();
    }

    boolean lockInstrument(Key key) {
        return Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT pg_try_advisory_xact_lock(:namespace, :scope)", params(key)
                        .addValue("namespace", 1482001).addValue("scope", Long.hashCode(key.token())), Boolean.class));
    }

    void complete(Key key) {
        jdbc.update("""
                DELETE FROM live_candle_rebuild WHERE provider = :provider AND canonical_id = :canonical
                  AND instrument_token = :token AND bucket = :bucket
                """, params(key));
    }

    void defer(Key key, Instant retryAt, String reason) {
        jdbc.update("""
                UPDATE live_candle_rebuild SET ready_at = :retryAt, last_error = :reason
                WHERE provider = :provider AND canonical_id = :canonical AND instrument_token = :token AND bucket = :bucket
                """, params(key).addValue("retryAt", time(retryAt)).addValue("reason", reason));
    }

    private String observationsTable() {
        return ObservationOrder.registry(jdbc.getJdbcOperations()) ? "market_tick_observations" : "market_ticks";
    }

    List<Observation> observations(Key key, Instant start, Instant end) {
        return jdbc.query("""
                SELECT last_price, volume_traded, open_interest, time, last_traded_quantity,
                       CASE WHEN observation_provenance->>'exactLastTrade' IS NULL
                            THEN last_traded_timestamp END AS trade_at,
                       (observation_provenance #>> '{wire,delivery,generation}')::uuid AS generation,
                       (observation_provenance #>> '{wire,masterVersion}')::uuid AS master,
                """ + AUTHORITY + " AS authority FROM " + observationsTable() + " WHERE " + SCOPE + """
                  AND time >= :start AND time < :end
                ORDER BY
                """ + ObservationOrder.sql(false), range(key, start, end), (rs, n) -> new Observation(rs.getBigDecimal("last_price"),
                rs.getObject("volume_traded", Long.class), rs.getObject("open_interest", Long.class), rs.getString("authority"),
                rs.getObject("generation",UUID.class),rs.getObject("master",UUID.class),rs.getTimestamp("time").toInstant(),
                rs.getTimestamp("trade_at")==null ? null : rs.getTimestamp("trade_at").toInstant(),
                rs.getObject("last_traded_quantity",Integer.class)));
    }

    Long priorVolume(Key key, Instant sessionStart, Instant since, String authority) {
        return priorVolume(key,sessionStart,since,authority,null);
    }

    Long priorVolume(Key key, Instant sessionStart, Instant since, String authority,
                     com.marketdata.calendar.service.ContractSessions.Schedule plan) {
        return jdbc.query("""
                SELECT CASE WHEN
                """ + AUTHORITY + " = :authority THEN volume_traded END,last_price FROM " + observationsTable() + " WHERE " + SCOPE + """
                  AND time >= :start AND time < :end AND volume_traded >= 0
                ORDER BY
                """ + ObservationOrder.sql(true) + " LIMIT 1", range(key, sessionStart, since)
                        .addValue("authority", authority), rs -> {
                    if (!rs.next() || plan!=null && !plan.validPrice(rs.getBigDecimal(2))) return null;
                    return rs.getObject(1, Long.class);
                });
    }

    Optional<Instant> followingVolume(Key key, Instant after, Instant sessionEnd) {
        return jdbc.query("""
                SELECT time FROM
                """ + observationsTable() + " WHERE " + SCOPE + """
                  AND time >= :start AND time < :end AND volume_traded >= 0
                ORDER BY time LIMIT 1
                """, range(key, after, sessionEnd), (rs, n) -> rs.getTimestamp(1).toInstant()).stream().findFirst();
    }

    boolean insertBase(Key key, CandleBar bar) {
        if (!bar.hasCompletionEvidence()) throw new IllegalArgumentException("Premature base candle");
        return jdbc.update("""
                INSERT INTO market_candles_1m (bucket, instrument_token, timeframe, open_price, high_price, low_price,
                  close_price, volume, open_interest, tick_count, is_closed, is_synthetic, data_source, source_provider,
                  source_updated_at, canonical_instrument_id)
                VALUES (:bucket, :token, :frame, :open, :high, :low, :close, :volume, :oi, :ticks,
                  true, false, 'LIVE', 'LIVE', :applied, :canonical)
                ON CONFLICT (bucket, instrument_token, timeframe) DO UPDATE SET
                  open_price = EXCLUDED.open_price, high_price = EXCLUDED.high_price, low_price = EXCLUDED.low_price,
                  close_price = EXCLUDED.close_price, volume = EXCLUDED.volume, open_interest = EXCLUDED.open_interest,
                  tick_count = EXCLUDED.tick_count, is_closed = true, is_synthetic = false, data_source = 'LIVE',
                  source_provider = 'LIVE', source_updated_at = EXCLUDED.source_updated_at
                WHERE market_candles_1m.is_synthetic AND market_candles_1m.data_source = 'LIVE'
                  AND market_candles_1m.canonical_instrument_id = EXCLUDED.canonical_instrument_id
                  AND market_candles_1m.correction_sequence = 0
                """, params(key).addValue("bucket", time(bar.bucketStartTime())).addValue("frame", bar.timeFrame().getCode())
                .addValue("open", bar.open()).addValue("high", bar.high()).addValue("low", bar.low())
                .addValue("close", bar.close()).addValue("volume", bar.volume())
                .addValue("oi", bar.openInterest(), java.sql.Types.BIGINT)
                .addValue("ticks", bar.tickCount()).addValue("applied", time(bar.generatedAt()))) == 1;
    }

    boolean ownsExisting(Key key, CandleBar bar) {
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM market_candles_1m WHERE instrument_token = :token
                  AND bucket = :bucket AND timeframe = :frame AND data_source = 'LIVE'
                  AND canonical_instrument_id = :canonical)
                """, params(key).addValue("bucket", time(bar.bucketStartTime()))
                .addValue("frame", bar.timeFrame().getCode()), Boolean.class));
    }

    Instant predecessorVersionTime(Key key, CandleBar previous, Instant correctionAt) {
        var rows = jdbc.query("""
                SELECT GREATEST(source_updated_at, CASE WHEN correction_sequence > 0 THEN (
                    SELECT MAX(applied_at) FROM candle_corrections
                    WHERE instrument_token = :token AND bucket_start = :bucket AND timeframe = :frame
                ) END) FROM market_candles_1m
                WHERE instrument_token = :token AND canonical_instrument_id = :canonical
                  AND bucket = :bucket AND timeframe = :frame
                """, params(key).addValue("bucket", time(previous.bucketStartTime()))
                .addValue("frame", previous.timeFrame().getCode()), (rs, n) -> rs.getTimestamp(1));
        if (rows.isEmpty() || rows.getFirst() == null) return correctionAt;
        var recorded = rows.getFirst().toInstant();
        return recorded.isBefore(previous.bucketEndTime()) || recorded.isAfter(correctionAt) ? correctionAt : recorded;
    }

    List<CandleBar> constituents(Key key, Instant start, Instant end) {
        return jdbc.query("""
                SELECT * FROM market_candles_1m
                WHERE instrument_token = :token AND canonical_instrument_id = :canonical AND data_source = 'LIVE'
                  AND timeframe = '1m' AND bucket >= :start AND bucket < :end AND is_closed AND NOT is_synthetic
                ORDER BY bucket
                """, range(key, start, end), (rs, n) -> {
            Instant bucket = rs.getTimestamp("bucket").toInstant();
            return new CandleBar(key.token(), bucket, bucket.plusSeconds(60), TimeFrame.ONE_MINUTE,
                    rs.getBigDecimal("open_price"), rs.getBigDecimal("high_price"), rs.getBigDecimal("low_price"),
                    rs.getBigDecimal("close_price"), rs.getLong("volume"), rs.getObject("open_interest", Long.class),
                    rs.getInt("tick_count"), true, false, null);
        });
    }

    private static MapSqlParameterSource params(Key key) {
        return new MapSqlParameterSource("provider", key.provider()).addValue("canonical", key.canonicalId())
                .addValue("token", key.token()).addValue("bucket", time(key.bucket()));
    }

    private static MapSqlParameterSource range(Key key, Instant start, Instant end) {
        return params(key).addValue("start", time(start)).addValue("end", time(end));
    }

    private static Timestamp time(Instant value) {
        return Timestamp.from(value);
    }
}
