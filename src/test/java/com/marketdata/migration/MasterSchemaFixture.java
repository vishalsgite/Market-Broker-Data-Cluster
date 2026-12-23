package com.marketdata.migration;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import javax.sql.DataSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;

/** Dependencies of V56 for isolated PostgreSQL tests that baseline past V1 and V16. */
public final class MasterSchemaFixture {
    private MasterSchemaFixture() {}

    public static void install(DataSource dataSource) {
        try {
            var db=new JdbcTemplate(dataSource);
            var v1=new ClassPathResource("db/migration/V1__initial_schema.sql")
                    .getContentAsString(StandardCharsets.UTF_8);
            // Skip only the preceding Timescale-specific objects, as in MasterActivationPostgresTest.
            db.execute(v1.substring(v1.indexOf("CREATE TABLE IF NOT EXISTS instrument_master_versions")));
            db.execute(new ClassPathResource("db/migration/V16__provider_instrument_master_snapshots.sql")
                    .getContentAsString(StandardCharsets.UTF_8));
        } catch (IOException missingMigration) {
            throw new UncheckedIOException(missingMigration);
        }
    }
}
