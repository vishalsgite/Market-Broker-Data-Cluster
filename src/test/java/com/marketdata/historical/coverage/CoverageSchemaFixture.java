package com.marketdata.historical.coverage;

import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import javax.sql.DataSource;

/** Restore the coverage tables skipped by partial Flyway baselines before applying V65. */
public final class CoverageSchemaFixture {
    private CoverageSchemaFixture() {}

    public static void install(DataSource source) {
        new ResourceDatabasePopulator(
                new ClassPathResource("db/migration/V14__historical_coverage_ledger.sql"),
                new ClassPathResource("db/migration/V17__coverage_ledger_job_lineage.sql")).execute(source);
    }
}
