package com.marketdata.persistence.repository;

import com.marketdata.observation.ObservationOrder;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.candle.reconstruction.CommittedCandleStore;
import org.springframework.beans.factory.ObjectProvider;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.entity.TickProvenance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

@Repository
public class JdbcTimescaleTickRepository implements TimescaleTickRepository {

    private final JdbcTemplate jdbcTemplate;
    private final NamedParameterJdbcTemplate namedJdbcTemplate;
    private final ObjectMapper objectMapper;

    private final CommittedCandleStore candleStore;

    @Autowired
    public JdbcTimescaleTickRepository(JdbcTemplate jdbcTemplate, NamedParameterJdbcTemplate namedJdbcTemplate,
                                      ObjectMapper objectMapper, ObjectProvider<CommittedCandleStore> candleStore) {
        this(jdbcTemplate, namedJdbcTemplate, objectMapper, candleStore.getIfAvailable());
    }

    public JdbcTimescaleTickRepository(
            JdbcTemplate jdbcTemplate,
            NamedParameterJdbcTemplate namedJdbcTemplate,
            ObjectMapper objectMapper
    ) {
        this(jdbcTemplate, namedJdbcTemplate, objectMapper, (CommittedCandleStore) null);
    }

    private JdbcTimescaleTickRepository(JdbcTemplate jdbcTemplate, NamedParameterJdbcTemplate namedJdbcTemplate,
                                      ObjectMapper objectMapper, CommittedCandleStore candleStore) {
        this.candleStore = candleStore;
        this.jdbcTemplate = jdbcTemplate;
        this.namedJdbcTemplate = namedJdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public JdbcTimescaleTickRepository(
            JdbcTemplate jdbcTemplate,
            NamedParameterJdbcTemplate namedJdbcTemplate
    ) {
        this(jdbcTemplate, namedJdbcTemplate, new ObjectMapper().findAndRegisterModules());
    }

    private final RowMapper<TickEntity> tickRowMapper = (rs, rowNum) -> {
        Instant time = rs.getTimestamp("time").toInstant();
        Timestamp ingressTs = rs.getTimestamp("system_ingress_time");
        Instant systemIngressTime = ingressTs != null ? ingressTs.toInstant() : time;
        Timestamp exchTs = rs.getTimestamp("exchange_timestamp");
        Instant exchangeTime = exchTs != null ? exchTs.toInstant() : null;
        Timestamp lastTradedTs = null;
        try {
            lastTradedTs = rs.getTimestamp("last_traded_timestamp");
        } catch (SQLException ignored) {
        }
        Instant lastTradedTime = lastTradedTs != null ? lastTradedTs.toInstant() : null;

        UUID tickId = null;
        try {
            tickId = rs.getObject("tick_id", UUID.class);
        } catch (SQLException ignored) {
        }

        String canonicalInstrumentId = null;
        try {
            Object canonicalRaw = rs.getObject("canonical_instrument_id");
            canonicalInstrumentId = canonicalRaw != null ? canonicalRaw.toString() : null;
        } catch (SQLException ignored) {
        }

        TickProvenance provenance = readJson(rs.getString("observation_provenance"), TickProvenance.class);
        if (provenance != null) {
            systemIngressTime = provenance.receipt();
            exchangeTime = provenance.effectiveExchange();
            if (provenance.exactLastTrade() != null) lastTradedTime = provenance.exactLastTrade();
            time = exchangeTime == null ? systemIngressTime : exchangeTime;
        }

        return new TickEntity(
                tickId,
                time,
                systemIngressTime,
                rs.getLong("instrument_token"),
                rs.getBigDecimal("last_price"),
                rs.getObject("last_traded_quantity", Integer.class),
                rs.getObject("volume_traded", Long.class),
                rs.getBigDecimal("average_traded_price"),
                rs.getObject("open_interest", Long.class),
                rs.getObject("open_interest_day_high", Long.class),
                rs.getObject("open_interest_day_low", Long.class),
                rs.getObject("total_buy_quantity", Integer.class),
                rs.getObject("total_sell_quantity", Integer.class),
                exchangeTime,
                lastTradedTime,
                readJson(rs.getString("market_depth"), OrderBookDepth.class),
                canonicalInstrumentId, candleProvider(rs), provenance
        );
    };

    private String candleProvider(ResultSet rs) throws SQLException {
        return candleStore == null ? null : rs.getString("candle_provider");
    }

    private <T> T readJson(String json, Class<T> type) throws SQLException {
        if (json == null) return null;
        try {
            return java.util.Objects.requireNonNull(objectMapper.readValue(json, type));
        } catch (Exception failure) {
            throw new SQLException("Invalid tick " + type.getSimpleName(), failure);
        }
    }

    private String writeJson(Object value) throws SQLException {
        if (value == null) return null;
        try {
            return objectMapper.writeValueAsString(value);
        } catch (Exception failure) {
            throw new SQLException("Cannot encode tick " + value.getClass().getSimpleName(), failure);
        }
    }

    private UUID parseCanonicalId(String canonicalInstrumentId) {
        if (canonicalInstrumentId == null) return null;
        UUID parsed = UUID.fromString(canonicalInstrumentId);
        if (!parsed.toString().equalsIgnoreCase(canonicalInstrumentId))
            throw new IllegalArgumentException("Invalid canonical tick identity");
        return parsed;
    }

    private boolean hasRegistry() {
        return com.marketdata.observation.ObservationOrder.registry(jdbcTemplate);
    }

    private static java.math.BigDecimal epoch(Instant time) {
        return java.math.BigDecimal.valueOf(time.getEpochSecond())
                .add(java.math.BigDecimal.valueOf(time.getNano(), 9));
    }

    private String readSql(String sql) {
        return hasRegistry() ? sql.replace("FROM market_ticks", "FROM market_tick_observations") : sql;
    }

    private static String key(TickEntity t) {
        var wire = t.provenance() == null ? null : t.provenance().wire();
        return wire == null || wire.delivery() == null ? null : wire.delivery().key();
    }

    @Override
    @Transactional
    public int batchInsertTicks(Collection<TickEntity> ticks) {
        if (ticks == null || ticks.isEmpty()) return 0;
        // Join the listener transaction, including when invoked without a Spring proxy.
        var manager = new org.springframework.jdbc.datasource.DataSourceTransactionManager(jdbcTemplate.getDataSource());
        return new org.springframework.transaction.support.TransactionTemplate(manager).execute(status -> {
            boolean registry = hasRegistry();
            var buffer = new java.util.ArrayList<TickEntity>(256);
            int total = 0;
            for (var tick : ticks) {
                buffer.add(tick);
                if (buffer.size() == 256) {
                    total += persist(buffer, registry);
                    buffer.clear();
                }
            }
            return total + persist(buffer, registry);
        });
    }

    private int persist(List<TickEntity> rows, boolean registry) {
        if (!registry) {
            if (rows.stream().anyMatch(t -> key(t) != null))
                throw new IllegalStateException("Identified tick requires delivery registry and read view");
            return insert(rows, false);
        }
        return insert(rows.stream().filter(t -> key(t) == null).toList(), false)
                + insert(rows.stream().filter(t -> key(t) != null).toList(), true);
    }

    private static final String COLUMNS = """
            tick_id, time, system_ingress_time, instrument_token, last_price,
            last_traded_quantity, volume_traded, average_traded_price,
            open_interest, open_interest_day_high, open_interest_day_low,
            total_buy_quantity, total_sell_quantity, exchange_timestamp, market_depth,
            observation_provenance, canonical_instrument_id, last_traded_timestamp""";

    // Use RETURNING instead of batch update counts (including SUCCESS_NO_INFO).
    // A *second statement* sees concurrent winners after ON CONFLICT at READ COMMITTED.
    private int insert(List<TickEntity> rows, boolean delivery) {
        if (rows.isEmpty()) return 0;
        String table = delivery ? "market_tick_deliveries" : "market_ticks";
        String common = COLUMNS + (candleStore == null ? "" : ", candle_provider");
        String columns = common + (delivery ? ", delivery_id" : "");
        String values = "(?::uuid,?::timestamptz,?::timestamptz,?::bigint,?::numeric,?::int,?::bigint,"
                + "?::numeric,?::bigint,?::bigint,?::bigint,?::int,?::int,?::timestamptz,?::jsonb,"
                + "?::jsonb,?::uuid,?::timestamptz" + (candleStore == null ? "" : ",?::text")
                + (delivery ? ",?::text" : "") + ")";
        String intended = "WITH wanted(" + columns + ") AS (VALUES "
                + String.join(",", java.util.Collections.nCopies(rows.size(), values)) + ") ";
        String identity = delivery ? "delivery_id" : "time,instrument_token,tick_id";
        String insert = intended + ", stored AS (INSERT INTO " + table + "(" + columns
                + ") SELECT * FROM wanted ON CONFLICT (" + identity + ") DO NOTHING RETURNING *)";
        if (delivery) {
            insert += ", projection AS (INSERT INTO market_ticks (" + common + ") SELECT " + common
                    + " FROM stored ON CONFLICT (time,instrument_token,tick_id) DO NOTHING)";
        }
        org.springframework.jdbc.core.PreparedStatementSetter setter = ps -> bind(ps, rows, delivery);
        var inserted = jdbcTemplate.query(insert + " SELECT * FROM stored", setter, tickRowMapper);
        String match = java.util.Arrays.stream(columns.split(",")).map(String::strip)
                .map(c -> "t." + c + " IS NOT DISTINCT FROM w." + c)
                .collect(java.util.stream.Collectors.joining(" AND "));
        String verify = intended + "SELECT count(*) FROM wanted w JOIN " + table + " t USING (" + identity
                + ") WHERE " + match;
        int matched = jdbcTemplate.query(verify, setter, (rs, index) -> rs.getInt(1)).getFirst();
        if (matched != rows.size()) {
            throw new IllegalStateException("Conflicting evidence for persisted tick identity or missing delivery in "
                    + table + ": expected=" + rows.size() + ", matched=" + matched);
        }
        if (candleStore != null && !inserted.isEmpty()) {
            int[] confirmed = new int[inserted.size()];
            java.util.Arrays.fill(confirmed, 1);
            candleStore.enqueue(inserted, new int[][]{confirmed});
        }
        return inserted.size();
    }

    private void bind(PreparedStatement ps, List<TickEntity> rows, boolean delivery) throws SQLException {
        int i = 0;
        for (var t : rows) {
            ps.setObject(++i, t.tickId());
            ps.setTimestamp(++i, Timestamp.from(t.time()));
            ps.setTimestamp(++i, Timestamp.from(t.systemIngressTimestamp() != null ? t.systemIngressTimestamp() : t.time()));
            ps.setLong(++i, t.instrumentToken());
            ps.setBigDecimal(++i, t.lastPrice());
            ps.setObject(++i, t.lastTradedQuantity(), Types.INTEGER);
            ps.setObject(++i, t.volumeTraded(), Types.BIGINT);
            ps.setObject(++i, t.averageTradedPrice(), Types.NUMERIC);
            ps.setObject(++i, t.openInterest(), Types.BIGINT);
            ps.setObject(++i, t.openInterestDayHigh(), Types.BIGINT);
            ps.setObject(++i, t.openInterestDayLow(), Types.BIGINT);
            ps.setObject(++i, t.totalBuyQuantity(), Types.INTEGER);
            ps.setObject(++i, t.totalSellQuantity(), Types.INTEGER);
            ps.setTimestamp(++i, t.exchangeTimestamp() != null ? Timestamp.from(t.exchangeTimestamp()) : null);
            String depthJson = writeJson(t.marketDepth());
            if (depthJson != null) {
                ps.setString(++i, depthJson);
            } else {
                ps.setNull(++i, Types.VARCHAR);
            }
            UUID canonicalId = parseCanonicalId(t.canonicalInstrumentId());
            ps.setString(++i, writeJson(t.provenance()));
            ps.setObject(++i, canonicalId, Types.OTHER);
            ps.setTimestamp(++i, t.lastTradedTimestamp() != null ? Timestamp.from(t.lastTradedTimestamp()) : null);
            if (candleStore != null) ps.setString(++i, t.candleProvider());
            if (delivery) ps.setString(++i, key(t));
        }
    }

    @Override
    public List<TickEntity> findTicksByTokenAndTimeRange(long instrumentToken, Instant from, Instant to, int limit) {
        String sql = """
            SELECT * FROM market_ticks
            WHERE instrument_token = :token
              AND time >= :from
              AND time <= :to
              AND %s BETWEEN :exactFrom AND :exactTo
            ORDER BY
        """.formatted(ObservationOrder.effective()) + ObservationOrder.sql(true) + " LIMIT :limit";

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("from", Timestamp.from(from))
                .addValue("to", Timestamp.from(to))
                .addValue("exactFrom", epoch(from))
                .addValue("exactTo", epoch(to))
                .addValue("limit", Math.min(limit, 10000));

        return namedJdbcTemplate.query(readSql(sql), params, tickRowMapper);
    }

    @Override
    @Transactional(readOnly = true)
    public long streamTicksByTimeRange(Instant from, Instant to, Consumer<TickEntity> consumer) {
        String sql = """
            SELECT * FROM market_ticks
            WHERE time >= ? AND time <= ?
            ORDER BY instrument_token ASC,
        """ + ObservationOrder.sql(false);

        AtomicLong counter = new AtomicLong(0);
        jdbcTemplate.query(
                con -> {
                    PreparedStatement ps = con.prepareStatement(readSql(sql));
                    ps.setTimestamp(1, Timestamp.from(from));
                    ps.setTimestamp(2, Timestamp.from(to));
                    ps.setFetchSize(5000);
                    return ps;
                },
                rs -> {
                    TickEntity entity = tickRowMapper.mapRow(rs, (int) counter.get());
                    if (entity != null && !entity.time().isBefore(from) && entity.time().isBefore(to)) {
                        consumer.accept(entity);
                        counter.incrementAndGet();
                    }
                }
        );

        return counter.get();
    }

    @Override
    @Transactional(readOnly = true)
    public int replay(long token, Instant from, Instant to, Consumer<TickEntity> consumer) {
        String sql = readSql("SELECT * FROM market_ticks WHERE instrument_token=? AND time BETWEEN ? AND ? ORDER BY ")
                + ObservationOrder.sql(false);
        var count = new java.util.concurrent.atomic.AtomicInteger();
        jdbcTemplate.query(connection -> {
            var statement = connection.prepareStatement(sql);
            statement.setLong(1, token);
            statement.setTimestamp(2, Timestamp.from(from));
            statement.setTimestamp(3, Timestamp.from(to));
            statement.setFetchSize(1024);
            return statement;
        }, (org.springframework.jdbc.core.RowCallbackHandler) rs -> {
            TickEntity tick = tickRowMapper.mapRow(rs, count.get());
            if (!tick.time().isBefore(from) && !tick.time().isAfter(to)) {
                consumer.accept(tick);
                count.incrementAndGet();
            }
        });
        return count.get();
    }

    /** Point lookup in the idempotent delivery registry. No price/time based approximation. */
    public java.util.Optional<TickEntity> byDelivery(com.marketdata.observation.Delivery delivery) {
        return jdbcTemplate.query("SELECT * FROM market_tick_deliveries WHERE delivery_id=?",
                tickRowMapper,delivery.key()).stream().findFirst();
    }
}
