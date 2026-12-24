package com.marketdata.migration;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import javax.sql.DataSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;

/** Master dependencies for PostgreSQL tests that baseline past V1, V11 and V16. */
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
            // These fixtures already supply canonical_instruments. Install the actual
            // V11 mapping schema used by the V62 historical contract view.
            var v11=new ClassPathResource("db/migration/V11__canonical_instrument_mapping.sql")
                    .getContentAsString(StandardCharsets.UTF_8);
            db.execute(v11.substring(v11.indexOf("CREATE TABLE provider_instrument_mappings ("),
                    v11.indexOf("CREATE TABLE mapping_sync_log (")));
            db.execute(new ClassPathResource("db/migration/V16__provider_instrument_master_snapshots.sql")
                    .getContentAsString(StandardCharsets.UTF_8));
        } catch (IOException missingMigration) {
            throw new UncheckedIOException(missingMigration);
        }
    }
}
