package com.marketdata.datalake.iceberg;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Bootstraps the Iceberg {@link JdbcCatalog}, namespace and {@code historical.candles}
 * table idempotently. Safe to call on every job startup: creates the namespace/table
 * only if absent, otherwise loads the existing table so schema/partition changes are
 * applied deliberately (via {@link org.apache.iceberg.UpdateSchema}/
 * {@link org.apache.iceberg.UpdatePartitionSpec}, not by dropping and recreating).
 *
 * <p>{@code JdbcCatalog} (not Hive metastore, not a REST catalog service) was chosen
 * because it works against any JDBC database: Postgres in production (reusing the
 * existing S1 Postgres container under a dedicated schema) and H2 in-memory for fast,
 * dependency-free automated tests - see {@code IcebergBootstrapConfig} for how the two
 * environments are wired.</p>
 */
public final class IcebergCatalogBootstrap {

    private static final Logger log = LoggerFactory.getLogger(IcebergCatalogBootstrap.class);

    private IcebergCatalogBootstrap() {
    }

    public static JdbcCatalog createCatalog(IcebergBootstrapConfig config) {
        return createCatalog(config, new org.apache.hadoop.conf.Configuration());
    }

    /**
     * Overload accepting an explicit Hadoop {@link org.apache.hadoop.conf.Configuration}.
     * Used by tests to install {@code WindowsSafeLocalFileSystem} for the {@code file://}
     * scheme so local-filesystem Iceberg tests run without requiring a Windows
     * {@code winutils.exe} install; production code path uses {@link #createCatalog(IcebergBootstrapConfig)}.
     */
    public static JdbcCatalog createCatalog(IcebergBootstrapConfig config, org.apache.hadoop.conf.Configuration hadoopConf) {
        JdbcCatalog catalog = new JdbcCatalog();
        Map<String, String> properties = catalogProperties(config);
        catalog.setConf(hadoopConf);
        catalog.initialize("historical-datalake", properties);
        return catalog;
    }

    /**
     * Serializable catalog factory for use inside the Flink job graph (each task
     * manager re-opens its own catalog connection via this loader rather than
     * sharing a non-serializable {@link JdbcCatalog} instance across the cluster).
     */
    public static org.apache.iceberg.flink.CatalogLoader createCatalogLoader(IcebergBootstrapConfig config) {
        return createCatalogLoader(config, new org.apache.hadoop.conf.Configuration());
    }

    /**
     * Overload accepting an explicit Hadoop {@link org.apache.hadoop.conf.Configuration},
     * used by tests to install {@code WindowsSafeLocalFileSystem} the same way
     * {@link #createCatalog(IcebergBootstrapConfig, org.apache.hadoop.conf.Configuration)} does.
     */
    public static org.apache.iceberg.flink.CatalogLoader createCatalogLoader(
            IcebergBootstrapConfig config, org.apache.hadoop.conf.Configuration hadoopConf) {
        return org.apache.iceberg.flink.CatalogLoader.custom(
                "historical-datalake", catalogProperties(config), hadoopConf, JdbcCatalog.class.getName());
    }

    private static Map<String, String> catalogProperties(IcebergBootstrapConfig config) {
        Map<String, String> properties = new HashMap<>();
        properties.put("uri", config.jdbcUri());
        properties.put("jdbc.user", config.jdbcUser());
        properties.put("jdbc.password", config.jdbcPassword());
        properties.put("warehouse", config.warehouseLocation());
        properties.put("jdbc.schema-version", "V1");
        if (config.s3Endpoint() != null) {
            properties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
            properties.put("s3.endpoint", config.s3Endpoint());
            properties.put("s3.access-key-id", config.s3AccessKey());
            properties.put("s3.secret-access-key", config.s3SecretKey());
            properties.put("s3.path-style-access", "true");
        }
        return properties;
    }

    /** Creates the {@code historical} namespace and {@code historical.candles} table if absent. */
    public static Table bootstrapTable(JdbcCatalog catalog) {
        PartitionSpec partitionSpec = PartitionSpec.builderFor(HistoricalCandleIcebergSchema.SCHEMA)
                .day("bucket_start_time")
                .build();
        return bootstrapTable(catalog, HistoricalCandleIcebergSchema.NAMESPACE,
                HistoricalCandleIcebergSchema.TABLE_NAME, HistoricalCandleIcebergSchema.SCHEMA, partitionSpec);
    }

    /**
     * Creates the {@code historical} namespace and {@code historical.rolling_option_observations}
     * table if absent (Batch 8, closes KI-50) -- a deliberately separate table from
     * {@code historical.candles}, see {@link RollingOptionIcebergSchema}'s javadoc.
     */
    public static Table bootstrapRollingOptionTable(JdbcCatalog catalog) {
        // Daily partitioning on observation_time, matching the candle table's
        // partitioning rationale (bounded time-range queries/compaction cost) --
        // rolling-option volume per series is far lower than tick/candle volume, so
        // no additional partitioning dimension is warranted.
        PartitionSpec partitionSpec = PartitionSpec.builderFor(RollingOptionIcebergSchema.SCHEMA)
                .day("observation_time")
                .build();
        return bootstrapTable(catalog, RollingOptionIcebergSchema.NAMESPACE,
                RollingOptionIcebergSchema.TABLE_NAME, RollingOptionIcebergSchema.SCHEMA, partitionSpec);
    }

    /**
     * Generalized idempotent namespace/table bootstrap shared by {@link #bootstrapTable(JdbcCatalog)}
     * and {@link #bootstrapRollingOptionTable(JdbcCatalog)}: creates the namespace and table only if
     * absent, otherwise loads (never drops/recreates) the existing table.
     */
    private static Table bootstrapTable(
            JdbcCatalog catalog, String namespaceName, String tableName, Schema schema, PartitionSpec partitionSpec) {
        Namespace namespace = Namespace.of(namespaceName);
        if (!catalog.namespaceExists(namespace)) {
            catalog.createNamespace(namespace);
            log.info("Created Iceberg namespace {}", namespace);
        }

        TableIdentifier tableId = TableIdentifier.of(namespace, tableName);
        if (catalog.tableExists(tableId)) {
            log.info("Iceberg table {} already exists, loading it", tableId);
            Table existing = catalog.loadTable(tableId);
            if (schema == HistoricalCandleIcebergSchema.SCHEMA) {
                // Preserve Iceberg field IDs already used by independent optional extensions.
                var evolution = existing.updateSchema();
                boolean changed = false;
                for (var expected : schema.columns()) {
                    if (expected.fieldId() <= 21) continue;
                    var field = existing.schema().findField(expected.name());
                    if (field == null) {
                        evolution.addColumn(expected.name(),expected.type());
                        changed = true;
                    } else if (field.isRequired() || !field.type().equals(expected.type())) {
                        throw new IllegalStateException("Conflicting archive column " + field.name());
                    }
                }
                if (changed) {
                    evolution.commit();
                    existing.refresh();
                }
            }
            return existing;
        }

        Table table = catalog.createTable(tableId, schema, partitionSpec);
        log.info("Created Iceberg table {} with partition spec {}", tableId, partitionSpec);
        return table;
    }
}
