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

    /** Tests baselining at V39 or V40 must supply V38 as well. V58 indexes the actual outbox. */
    public static void installAfterV38(DataSource dataSource) {
        install(dataSource);
        try {
            new JdbcTemplate(dataSource).execute(new ClassPathResource(
                    "db/migration/V38__historical_archive_outbox.sql").getContentAsString(StandardCharsets.UTF_8));
        } catch (IOException missingMigration) {
            throw new UncheckedIOException(missingMigration);
        }
    }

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
