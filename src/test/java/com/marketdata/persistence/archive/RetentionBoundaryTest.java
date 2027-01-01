package com.marketdata.persistence.archive;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import com.marketdata.persistence.repository.ArchiveManifestRepository;
import com.marketdata.persistence.repository.HypertableMaintenanceRepository;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** Local PostgreSQL only. The SQL function records the request and cannot delete any rows. */
class RetentionBoundaryTest {
    @Test
    void exactCutoffRequiresTheOriginalManifestAndReproducibleContent(@TempDir Path files) throws Exception {
        try (var pg = EmbeddedPostgres.builder().start()) {
            var source = pg.getPostgresDatabase();
            var jdbc = new JdbcTemplate(source);
            var named = new NamedParameterJdbcTemplate(jdbc);
            var tx = new TransactionTemplate(new DataSourceTransactionManager(source));
            var json = new JacksonConfig().objectMapper();
            var manifests = new ArchiveManifestRepository(named);
            var ticks = new JdbcTimescaleTickRepository(jdbc, named, json);
            var archive = new GzipJsonlLocalArchiver(ticks, manifests, json, files.toString());
            var maintenance = new HypertableMaintenanceRepository(jdbc);
            jdbc.execute("""
                    CREATE TABLE market_ticks (
                        tick_id uuid, time timestamptz, system_ingress_time timestamptz, instrument_token bigint,
                        last_price numeric, last_traded_quantity int, volume_traded bigint, average_traded_price numeric,
                        open_interest bigint, open_interest_day_high bigint, open_interest_day_low bigint,
                        total_buy_quantity int, total_sell_quantity int, exchange_timestamp timestamptz, market_depth jsonb,
                        canonical_instrument_id uuid, last_traded_timestamp timestamptz, observation_provenance jsonb,
                        PRIMARY KEY(time,instrument_token,tick_id));
                    CREATE TABLE archive_manifests (
                        manifest_id uuid PRIMARY KEY, trading_date date, target_table text, storage_uri text,
                        record_count bigint, compressed_size_bytes bigint, checksum_sha256 text, status text,
                        error_message text, started_at timestamptz, completed_at timestamptz);
                    CREATE TABLE retirement_request (target text, boundary timestamptz);
                    CREATE FUNCTION drop_chunks(target text, older_than timestamptz) RETURNS SETOF text
                    LANGUAGE SQL AS $$
                        INSERT INTO retirement_request VALUES ($1, $2) RETURNING target;
                    $$
                    """);
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V50__market_tick_deliveries.sql")));
            var day = LocalDate.of(2026, 12, 1);
            Instant cutoff = day.plusDays(1).atStartOfDay(MarketTimeConstants.IST_ZONE_ID).toInstant();
            var insert = """
                    INSERT INTO market_ticks(tick_id,time,instrument_token,last_price)
                    VALUES(gen_random_uuid(),?,1282,102.05)
                    """;
            jdbc.update(insert, Timestamp.from(cutoff.minusSeconds(36000)));
            jdbc.update(insert, Timestamp.from(cutoff));
            var local = archive.archiveTradingDayTicks(day);
            assertEquals(1, local.recordCount());
            var checked = new ArchiveManifestEntity(local.manifestId(), day, "market_ticks",
                    "s3://fixture/" + local.manifestId(), local.recordCount(), local.compressedSizeBytes(),
                    local.checksumSha256(), ArchiveStatus.VERIFIED, null, local.startedAt(), local.completedAt());
            var proof = Map.of(day, checked);
            Runnable request = () -> tx.executeWithoutResult(ignored ->
                    maintenance.dropExpiredChunks("market_ticks", cutoff, proof, archive::matchesVerifiedTicks));

            assertThrows(IllegalStateException.class, request::run); // only locally staged
            manifests.save(checked);
            assertTrue(archive.matchesVerifiedTicks(checked));
            assertThrows(IllegalStateException.class, () ->
                    maintenance.dropExpiredChunks("market_ticks", cutoff, proof, archive::matchesVerifiedTicks));
            try (var competitor = source.getConnection()) {
                competitor.setAutoCommit(false);
                try (var statement = competitor.createStatement()) {
                    statement.execute("LOCK TABLE market_ticks IN ROW EXCLUSIVE MODE");
                    assertThrows(org.springframework.dao.DataAccessException.class, request::run);
                } finally {
                    competitor.rollback();
                }
            }
            request.run();
            assertEquals(List.of(Timestamp.from(cutoff)), jdbc.queryForList(
                    "SELECT boundary FROM retirement_request WHERE target='market_ticks'", Timestamp.class));

            jdbc.update("UPDATE market_ticks SET last_price=99 WHERE time<?", Timestamp.from(cutoff));
            assertFalse(archive.matchesVerifiedTicks(checked));
            assertThrows(IllegalStateException.class, request::run); // same count, changed content
            jdbc.update("UPDATE market_ticks SET last_price=102.05 WHERE time<?", Timestamp.from(cutoff));
            assertTrue(archive.matchesVerifiedTicks(checked));
            jdbc.update("UPDATE archive_manifests SET manifest_id=?", UUID.randomUUID());
            assertThrows(IllegalStateException.class, request::run);
            jdbc.update("UPDATE archive_manifests SET manifest_id=?", checked.manifestId());

            jdbc.update(insert, Timestamp.from(cutoff.minusSeconds(18000)));
            assertThrows(IllegalStateException.class, request::run); // late append
            jdbc.update("UPDATE market_ticks SET observation_provenance=?::jsonb WHERE time=?",
                    "{\"wire\":{\"delivery\":{}}}", Timestamp.from(cutoff.minusSeconds(18000)));
            assertTrue(archive.matchesVerifiedTicks(checked)); // now hidden from the authoritative view
            var stranded = assertThrows(IllegalStateException.class, request::run);
            assertEquals("Unreconciled legacy tick projection", stranded.getMessage());

            // Exercise the actual repair with the same physical rows before another day is added.
            var compare = """
                    SELECT count(*) FROM (
                        SELECT to_jsonb(t) FROM market_ticks t
                        EXCEPT ALL SELECT to_jsonb(v)-'delivery_id' FROM market_tick_observations v
                    ) AS absent
                    """;
            assertEquals(1, jdbc.queryForObject(compare, Integer.class));
            jdbc.update("UPDATE market_ticks SET observation_provenance=?::jsonb WHERE time=?",
                    """
                    {"wire":{"packetIndex":0,"delivery":{"provider":"KITE",
                    "generation":"00000000-0000-0000-0000-000000000004","frame":1,"packet":0,"component":0}}}
                    """, Timestamp.from(cutoff.minusSeconds(18000)));
            var repair = Files.readString(Path.of("src/main/resources/db/migration/V52__reconcile_identified_legacy_ticks.sql"));
            jdbc.execute(repair);
            jdbc.execute(repair);
            assertEquals(0, jdbc.queryForObject(compare, Integer.class));
            assertEquals(3, jdbc.queryForObject("SELECT count(*) FROM market_tick_observations", Integer.class));
            assertEquals("v1:KITE:00000000-0000-0000-0000-000000000004:1:0:0",
                    jdbc.queryForObject("SELECT delivery_id FROM market_tick_deliveries", String.class));
            assertThrows(IllegalStateException.class, request::run);
            jdbc.update(insert, Timestamp.from(cutoff.minusSeconds(90000)));
            var addedDay = assertThrows(IllegalStateException.class, request::run);
            assertEquals("Retention date set changed during review", addedDay.getMessage());
            assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM retirement_request", Integer.class));
        }
    }
}
