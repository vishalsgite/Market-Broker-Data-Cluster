package com.marketdata.subscription.repository;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.util.List;
import java.util.UUID;
import java.time.Instant;
import java.nio.file.Files;
import java.nio.file.Path;
import com.marketdata.subscription.model.SubscriptionStatus;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class JdbcSubscriptionRepositoryTest {

    @Test
    void persistsPendingAddWithNullCurrentModeAndRequestedDesiredMode() {
        NamedParameterJdbcTemplate jdbcTemplate = mock(NamedParameterJdbcTemplate.class);
        JdbcSubscriptionRepository repository = new JdbcSubscriptionRepository(jdbcTemplate);
        SubscriptionTarget target = new SubscriptionTarget(
                123L, "TEST", "NSE", SubscriptionMode.QUOTE,
                SubscriptionPriority.CRITICAL_SPOT, "test"
        );
        SubscriptionRecord pending = SubscriptionRecord.createInitial(target, "WS_CONN_0");

        repository.upsertBatch(List.of(pending));

        ArgumentCaptor<MapSqlParameterSource[]> parameters =
                ArgumentCaptor.forClass(MapSqlParameterSource[].class);
        verify(jdbcTemplate).batchUpdate(anyString(), parameters.capture());
        assertNull(parameters.getValue()[0].getValue("currentMode"));
        assertEquals("QUOTE", parameters.getValue()[0].getValue("desiredMode"));
    }

    @Test
    void replacementResetsEvidenceButRetryKeepsItsOwnObservation() throws Exception {
        try (var pg = EmbeddedPostgres.builder().start()) {
            var sql = new NamedParameterJdbcTemplate(pg.getPostgresDatabase());
            var db = sql.getJdbcTemplate();
            db.execute("CREATE TABLE instrument_master_versions(version_id uuid PRIMARY KEY)");
            db.execute("CREATE TABLE special_trading_sessions(pre_open_start time, reason text)");
            var migrations = Path.of("src/main/resources/db/migration");
            db.execute(Files.readString(migrations.resolve("V4__auth_subscriptions_and_calendar.sql")));
            db.execute(Files.readString(migrations.resolve("V8__adaptive_subscription_selection.sql")));
            var repo = new JdbcSubscriptionRepository(sql);
            var start = Instant.parse("2026-06-04T05:00:00Z");
            repo.upsert(dispatched("OLD", start));
            repo.recordObservation(123, start.plusSeconds(1), start);
            assertEquals(start.plusSeconds(1), repo.findByToken(123).orElseThrow().lastDataObservedAt());

            var replacement = dispatched("NEW", start.plusSeconds(20));
            repo.upsert(replacement);
            repo.recordObservation(123, start.plusSeconds(3), start);
            var row = repo.findByToken(123).orElseThrow();
            assertEquals(replacement.subscribedAt(), row.subscribedAt());
            assertEquals(replacement.id(), row.id());
            assertNull(row.lastDataObservedAt());
            assertNull(row.lastExchangeTimestamp());

            repo.recordObservation(123, start.plusSeconds(22), start.plusSeconds(21));
            repo.upsert(replacement);
            repo.recordObservation(123, start.plusSeconds(21), start.plusSeconds(20));
            row = repo.findByToken(123).orElseThrow();
            assertEquals(start.plusSeconds(22), row.lastDataObservedAt());
            assertEquals(start.plusSeconds(21), row.lastExchangeTimestamp());
        }
    }

    private static SubscriptionRecord dispatched(String symbol, Instant start) {
        return new SubscriptionRecord(UUID.randomUUID(), 123L, symbol, "NSE", SubscriptionMode.FULL,
                SubscriptionStatus.DISPATCHED, SubscriptionPriority.CRITICAL_SPOT, "WS_CONN_0",
                "test", start, start, null);
    }
}
