package com.marketdata.connectivity.ownership;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership.Role;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class LiveGatewayOwnershipPostgresTest {

    @Test
    void realizesOneDurableOwnerAndRequiresFencedCompareAndDeleteForAReplacement() throws Exception {
        try (var postgres = EmbeddedPostgres.builder().start()) {
            var dataSource = postgres.getPostgresDatabase();
            new ResourceDatabasePopulator(new ClassPathResource("db/migration/V45__live_gateway_ownership.sql"),
                    new ClassPathResource("db/migration/V54__gateway_generation.sql"))
                    .execute(dataSource);
            var jdbc = new JdbcTemplate(dataSource);
            var historical = guard(jdbc, Role.HISTORICAL, false);
            historical.initialize();
            assertThat(historical.acceptsLiveWork()).isFalse();
            assertThat(jdbc.queryForObject("SELECT count(*) FROM live_gateway_ownership", Integer.class)).isZero();
            assertThatThrownBy(() -> guard(jdbc, Role.HISTORICAL, true).initialize())
                    .isInstanceOf(IllegalStateException.class);

            // Separate JDBC connections contend for the same database row.
            var first = guard(jdbc, Role.GATEWAY, false);
            var second = guard(new JdbcTemplate(dataSource), Role.GATEWAY, false);
            var start = new CountDownLatch(1);
            try (var workers = Executors.newFixedThreadPool(2)) {
                var firstResult = workers.submit(contend(first, start));
                var secondResult = workers.submit(contend(second, start));
                start.countDown();
                assertThat(List.of(firstResult.get(10, TimeUnit.SECONDS), secondResult.get(10, TimeUnit.SECONDS)))
                        .containsExactlyInAnyOrder(true, false);
            }
            var owner = first.acceptsLiveWork() ? first : second;
            UUID claim = jdbc.queryForObject("SELECT owner_id FROM live_gateway_ownership", UUID.class);
            owner.stopAdmitting();
            assertThatThrownBy(owner::requireLiveWork).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> guard(jdbc, Role.GATEWAY, false).initialize())
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("already exists");
            assertThat(jdbc.update("DELETE FROM live_gateway_ownership WHERE singleton AND owner_id = ?", UUID.randomUUID()))
                    .isZero();
            // In deployment the operator performs this CAS only after external process fencing.
            assertThat(GatewayGenerationTest.fence(jdbc, claim, owner.generation())).isOne();
            var replacement = guard(jdbc, Role.GATEWAY, false);
            replacement.initialize();
            assertThat(replacement.acceptsLiveWork()).isTrue();
            assertThat(owner.acceptsLiveWork()).isFalse();
            assertThat(jdbc.queryForObject("SELECT owner_id FROM live_gateway_ownership", UUID.class)).isNotEqualTo(claim);
        }
    }

    private static Callable<Boolean> contend(LiveGatewayOwnership guard, CountDownLatch start) {
        return () -> {
            if (!start.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("Barrier expired");
            try {
                guard.initialize();
                return true;
            } catch (IllegalStateException occupied) {
                assertThat(occupied).hasMessageContaining("already exists");
                return false;
            }
        };
    }

    private static LiveGatewayOwnership guard(JdbcTemplate jdbc, Role role, boolean sidecar) {
        var props = mock(ApplicationProperties.class);
        when(props.provider()).thenReturn(mock(ApplicationProperties.Provider.class));
        return new LiveGatewayOwnership(jdbc, role, props, sidecar);
    }
}
