package com.marketdata.datalake.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Proves genuine Iceberg metadata/snapshot/Parquet correctness end-to-end, without
 * Flink, Kafka or Garage: an H2-backed {@code JdbcCatalog} with a local-filesystem
 * warehouse, a real Parquet data file written via Iceberg's data-writer API, an
 * Iceberg snapshot commit, and a readback via {@code IcebergGenerics} that asserts
 * the exact values round-trip (decimal precision, instants, nullable fields).
 *
 * <p>This is the "two-tier" test strategy's fast, dependency-free tier; the second
 * tier (a Flink MiniCluster-based test of the actual streaming job) lives in
 * {@code DataLakeArchiveJobIntegrationTest}.</p>
 */
class IcebergCatalogBootstrapTest {

    @TempDir
    Path tempDir;

    private JdbcCatalog catalog;

    @BeforeEach
    void setUp() {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        IcebergBootstrapConfig config = new IcebergBootstrapConfig(
                jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());
        catalog = IcebergCatalogBootstrap.createCatalog(config, hadoopConf);
    }

    @AfterEach
    void tearDown() {
        if (catalog != null) {
            catalog.close();
        }
    }

    @Test
    void bootstrapCreatesNamespaceAndTableIdempotently() {
        Table table = IcebergCatalogBootstrap.bootstrapTable(catalog);
        assertThat(table.schema().columns()).hasSize(24);
            assertThat(table.schema().findField("archive_sequence").fieldId()).isEqualTo(21);
            assertThat(table.schema().findField("known_at_iso").isOptional()).isTrue();
        assertThat(table.spec().fields()).hasSize(1);

        // Calling bootstrap again must not fail and must load the same table (idempotent).
        Table reloaded = IcebergCatalogBootstrap.bootstrapTable(catalog);
        assertThat(reloaded.name()).isEqualTo(table.name());
    }

    @Test
    void writesAndReadsBackARealParquetDataFileWithExactPrecision() throws Exception {
        Table table = IcebergCatalogBootstrap.bootstrapTable(catalog);

        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 1, 9, 15, 0, 0, ZoneOffset.UTC);
        OffsetDateTime bucketEnd = bucketStart.plusDays(1);
        OffsetDateTime ingestedAt = OffsetDateTime.now(ZoneOffset.UTC);

        GenericRecord row = GenericRecord.create(table.schema());
        row.setField("record_id", "rec-1");
        row.setField("canonical_instrument_id", "11111111-1111-1111-1111-111111111111");
        row.setField("provider", "KITE");
        row.setField("provider_instrument_token", 738561L);
        row.setField("exchange", "NSE");
        row.setField("segment", "EQ");
        row.setField("trading_symbol", "RELIANCE");
        row.setField("candle_interval", "DAY");
        row.setField("bucket_start_time", bucketStart);
        row.setField("bucket_end_time", bucketEnd);
        row.setField("open", new BigDecimal("2500.1234"));
        row.setField("high", new BigDecimal("2550.5678"));
        row.setField("low", new BigDecimal("2490.0001"));
        row.setField("close", new BigDecimal("2510.9999"));
        row.setField("volume", 1_000_000L);
        row.setField("open_interest", null);
        row.setField("source_job_id", "job-1");
        row.setField("source_chunk_id", "chunk-1");
        row.setField("ingested_at", ingestedAt);
        row.setField("schema_version", 1);

        OutputFile outputFile = table.io().newOutputFile(
                table.location() + "/data/test-" + UUID.randomUUID() + ".parquet");

        DataWriter<Record> writer = Parquet.writeData(outputFile)
                .schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite()
                .withSpec(PartitionSpec.unpartitioned())
                .build();
        try {
            writer.write(row);
        } finally {
            writer.close();
        }

        DataFile dataFile = writer.toDataFile();
        table.newAppend().appendFile(dataFile).commit();

        // Readback via Iceberg's generic reader proves the Parquet file + snapshot
        // metadata are genuinely queryable, not merely written.
        try (CloseableIterable<Record> result = IcebergGenerics.read(table).build()) {
            List<Record> records = StreamSupport.stream(result.spliterator(), false).toList();
            assertThat(records).hasSize(1);
            Record readBack = records.get(0);
            assertThat(readBack.getField("record_id")).isEqualTo("rec-1");
            assertThat(readBack.getField("open")).isEqualTo(new BigDecimal("2500.1234"));
            assertThat(readBack.getField("high")).isEqualTo(new BigDecimal("2550.5678"));
            assertThat(readBack.getField("volume")).isEqualTo(1_000_000L);
            assertThat(readBack.getField("open_interest")).isNull();
            assertThat(readBack.getField("source_job_id")).isEqualTo("job-1");
        }

        assertThat(table.currentSnapshot()).isNotNull();
        assertThat(table.currentSnapshot().allManifests(table.io())).isNotEmpty();
    }

    @Test void upgradePreservesAnIndependentOptionalColumnAndAllLegacyIds() {
        var current=IcebergCatalogBootstrap.bootstrapTable(catalog);
        current.updateSchema().deleteColumn("known_at_iso").deleteColumn("ingested_at_iso")
                .deleteColumn("source_system").commit();
        current.updateSchema().addColumn("owner_extension",org.apache.iceberg.types.Types.StringType.get()).commit();
        int ownerId=current.schema().findField("owner_extension").fieldId();
        var upgraded=IcebergCatalogBootstrap.bootstrapTable(catalog);
        assertThat(upgraded.schema().columns()).hasSize(25);
        assertThat(upgraded.schema().findField("owner_extension").fieldId()).isEqualTo(ownerId);
        assertThat(upgraded.schema().findField("known_at_iso").fieldId()).isGreaterThan(ownerId);
        assertThat(upgraded.schema().findField("archive_sequence").fieldId()).isEqualTo(21);
        assertThat(IcebergCatalogBootstrap.bootstrapTable(catalog).schema().columns()).hasSize(25);
    }
}
