package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.model.ArchiveCandleRecord;
import com.marketdata.datalake.model.DlqEvent;
import com.marketdata.datalake.serde.ParsedEnvelope;
import com.marketdata.datalake.sink.ArchiveRecordRowConverter;
import com.marketdata.datalake.sink.ArchiveRowTableSchema;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.types.Row;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Flink MiniCluster-based integration test for the actual job graph logic
 * (validate -> route -> watermark -> Iceberg sink / DLQ sink), using a bounded
 * in-memory source instead of Kafka/Testcontainers and a local-filesystem Iceberg
 * warehouse instead of Garage - proving {@link RecordRouter}, the watermark
 * assignment, {@link ArchiveRecordRowConverter}, and the Iceberg {@code FlinkSink}
 * wiring genuinely work together end-to-end within a real (mini) Flink runtime,
 * which the plain-Java {@code IcebergCatalogBootstrapTest} cannot exercise.
 */
class DataLakeArchiveJobIntegrationTest {

    private static final List<DlqEvent> COLLECTED_DLQ_EVENTS =
            Collections.synchronizedList(new ArrayList<>());

    @org.junit.jupiter.api.extension.RegisterExtension
    static MiniClusterExtension miniCluster = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    .setNumberSlotsPerTaskManager(2)
                    .setNumberTaskManagers(1)
                    .build());

    @TempDir
    Path tempDir;

    private IcebergBootstrapConfig icebergConfig;
    private org.apache.hadoop.conf.Configuration hadoopConf;

    @BeforeEach
    void setUp() {
        COLLECTED_DLQ_EVENTS.clear();
        // DATABASE_TO_UPPER=FALSE keeps H2 identifiers case-preserving (lowercase, as Iceberg's
        // JdbcCatalog DDL emits them). Without it, H2 folds unquoted identifiers to uppercase,
        // so a second JdbcCatalog instance's existing-column check (case-sensitive JDBC
        // metadata lookup) wrongly concludes migration columns are missing and re-issues
        // ALTER TABLE ADD COLUMN, failing with "duplicate column". Real JDBC catalogs
        // (Postgres/MySQL) do not exhibit this; this is purely an H2 test-harness artifact.
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        icebergConfig = new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        IcebergCatalogBootstrap.bootstrapTable(bootstrapCatalog);
    }

    @AfterEach
    void tearDown() {
        COLLECTED_DLQ_EVENTS.clear();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void validRecordsReachIcebergAndInvalidRecordsReachDlq(boolean evolved) throws Exception {
        var identifier = TableIdentifier.of(HistoricalCandleIcebergSchema.NAMESPACE,
                HistoricalCandleIcebergSchema.TABLE_NAME);
        ArchiveRowTableSchema.Projection projection;
        try (JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf)) {
            Table table = catalog.loadTable(identifier);
            if (evolved) {
                table.updateSchema()
                        .addColumn("archive_note", org.apache.iceberg.types.Types.StringType.get())
                        .moveFirst("archive_note")
                        .commit();
            }
            projection = ArchiveRowTableSchema.projectTo(table.schema());
        }
        List<ParsedEnvelope> input = new ArrayList<>();
        input.add(ParsedEnvelope.ofRecord(sampleRecord("rec-valid-1", 1_000L)));
        input.add(ParsedEnvelope.ofRecord(sampleRecord("rec-valid-2", 2_000L)));
        input.add(ParsedEnvelope.ofDlq(new DlqEvent(
                "{\"bad\":true}", "unit-test-injected-failure", Instant.now(),
                "marketdata.historical.archive", 0, 99L)));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<ParsedEnvelope> source = env.fromData(input);

        SingleOutputStreamOperator<ArchiveCandleRecord> validStream =
                source.process(new RecordRouter()).name("validate-and-route");
        DataStream<DlqEvent> dlqStream = validStream.getSideOutput(RecordRouter.DLQ_TAG);

        DataStream<ArchiveCandleRecord> watermarked = validStream.assignTimestampsAndWatermarks(
                WatermarkStrategy.<ArchiveCandleRecord>forBoundedOutOfOrderness(Duration.ofMinutes(1))
                        .withTimestampAssigner((r, ts) -> r.getBucketStartTime().toEpochMilli()));

        DataStream<Row> rowStream = watermarked
                .map(projection.converter())
                .returns(projection.rowType())
                .name("to-iceberg-row");

        CatalogLoader catalogLoader = IcebergCatalogBootstrap.createCatalogLoader(icebergConfig, hadoopConf);
        TableLoader tableLoader = TableLoader.fromCatalog(catalogLoader,
                TableIdentifier.of(HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        FlinkSink.forRow(rowStream, projection.schema())
                .tableLoader(tableLoader)
                .upsert(false)
                .append();

        dlqStream.addSink(new CollectingDlqSink());

        env.execute("datalake-archive-job-integration-test");

        assertThat(COLLECTED_DLQ_EVENTS).hasSize(1);
        assertThat(COLLECTED_DLQ_EVENTS.get(0).getFailureReason()).isEqualTo("unit-test-injected-failure");

        JdbcCatalog readCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        Table table = readCatalog.loadTable(TableIdentifier.of(
                HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        try (CloseableIterable<Record> result = IcebergGenerics.read(table).build()) {
            List<Record> records = StreamSupport.stream(result.spliterator(), false).toList();
            assertThat(records).hasSize(2);
            assertThat(records.stream().map(r -> r.getField("record_id")))
                    .containsExactlyInAnyOrder("rec-valid-1", "rec-valid-2");
            if (evolved) {
                assertThat(table.schema().findField("archive_note")).isNotNull();
                assertThat(records).allSatisfy(row -> assertThat(row.getField("archive_note")).isNull());
            }
        }
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "mbdc.archive.kafka-test", matches = "true")
    void archivePreservesCommittedVersionsAndExcludesAbortedCorrection() throws Exception {
        String endpoint = System.getProperty("mbdc.archive.test-bootstrap", "");
        assertThat(endpoint).matches("127\\.0\\.0\\.1:[0-9]+");
        String topic = "f3-archive-fixture-" + UUID.randomUUID();
        var client = java.util.Map.<String, Object>of("bootstrap.servers", endpoint);
        try (var admin = org.apache.kafka.clients.admin.Admin.create(client)) {
            admin.createTopics(List.of(new org.apache.kafka.clients.admin.NewTopic(topic, 1, (short) 1)))
                    .all().get(10, java.util.concurrent.TimeUnit.SECONDS);
        }
        var producerConfig = new java.util.HashMap<>(client);
        producerConfig.put("transactional.id", topic);
        var serializer = new org.apache.kafka.common.serialization.ByteArraySerializer();
        Instant start = Instant.parse("2026-12-15T06:16:00Z");
        String canonical = UUID.randomUUID().toString();
        try (var producer = new org.apache.kafka.clients.producer.KafkaProducer<>(producerConfig, serializer, serializer)) {
            producer.initTransactions();
            for (int sequence = 0; sequence < 3; sequence++) {
                var candle = sampleRecord(UUID.randomUUID().toString(), 10L + sequence);
                candle.setCanonicalInstrumentId(canonical);
                candle.setTradingSymbol("NIFTY 50");
                candle.setInterval("ONE_MINUTE");
                candle.setBucketStartTime(start);
                candle.setBucketEndTime(start.plusSeconds(60));
                candle.setSchemaVersion(2);
                candle.setArchiveSequence(sequence);
                candle.setSourceSystem(sequence == 0 ? "s1-live-normal" : "s1-live-correction");
                candle.setIngestedAt(start.plusSeconds(70L + sequence));
                candle.setKnownAt(start.plusSeconds(60L + sequence).plusNanos(123));
                var bytes = com.marketdata.datalake.serde.ArchiveJsonMapper.get().writeValueAsBytes(candle);
                producer.beginTransaction();
                producer.send(new org.apache.kafka.clients.producer.ProducerRecord<byte[], byte[]>(topic, bytes))
                        .get(10, java.util.concurrent.TimeUnit.SECONDS);
                if (sequence < 2) producer.commitTransaction();
                else producer.abortTransaction();
            }
        }
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var source = DataLakeArchiveJob.archiveSource(endpoint, topic, topic + "-reader")
                .setBounded(org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer.latest()).build();
        var parsed = env.fromSource(source, WatermarkStrategy.noWatermarks(), "archive-source");
        var valid = parsed.process(new RecordRouter());
        valid.getSideOutput(RecordRouter.DLQ_TAG).addSink(new CollectingDlqSink());
        var rows = valid.map(ArchiveRecordRowConverter::toRow).returns(ArchiveRowTableSchema.ROW_TYPE_INFO);
        var identifier = TableIdentifier.of(HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME);
        var catalog = IcebergCatalogBootstrap.createCatalogLoader(icebergConfig, hadoopConf);
        FlinkSink.forRow(rows, ArchiveRowTableSchema.SCHEMA)
                .tableLoader(TableLoader.fromCatalog(catalog, identifier)).upsert(false).append();
        env.execute("archive-transaction-visibility-fixture");

        assertThat(COLLECTED_DLQ_EVENTS).isEmpty();
        Table table = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf).loadTable(identifier);
        try (var result = IcebergGenerics.read(table).build()) {
            var archived = StreamSupport.stream(result.spliterator(), false).toList();
            assertThat(archived).extracting(r -> r.getField("source_system"))
                    .containsExactlyInAnyOrder("s1-live-normal","s1-live-correction");
            assertThat(archived).extracting(r -> r.getField("known_at_iso"))
                    .containsExactlyInAnyOrder("2026-12-15T06:17:00.000000123Z","2026-12-15T06:17:01.000000123Z");
            assertThat(archived).extracting(r -> r.getField("ingested_at_iso"))
                    .containsExactlyInAnyOrder("2026-12-15T06:17:10Z","2026-12-15T06:17:11Z");
            System.out.println("A2 ICEBERG COMMITTED_2,ABORTED_1,SOURCE_SYSTEM,KNOWN_NS,INGESTED");
            assertThat(archived).extracting(r -> r.getField("archive_sequence")).containsExactlyInAnyOrder(0, 1);
            assertThat(archived).extracting(r -> r.getField("canonical_instrument_id")).containsOnly(canonical);
            assertThat(archived).extracting(r -> r.getField("volume")).containsExactlyInAnyOrder(10L, 11L);
            assertThat(archived).extracting(r -> r.getField("ingested_at").toString())
                    .containsExactlyInAnyOrder("2026-12-15T06:17:10Z", "2026-12-15T06:17:11Z");
        }
    }

    private ArchiveCandleRecord sampleRecord(String recordId, long volume) {
        ArchiveCandleRecord record = new ArchiveCandleRecord();
        record.setSchemaVersion(1);
        record.setRecordId(recordId);
        record.setCanonicalInstrumentId(UUID.randomUUID().toString());
        record.setProvider("KITE");
        record.setProviderInstrumentToken(738561L);
        record.setExchange("NSE");
        record.setSegment("EQ");
        record.setTradingSymbol("RELIANCE");
        record.setInterval("DAY");
        Instant start = Instant.parse("2024-03-01T09:15:00Z");
        record.setBucketStartTime(start);
        record.setBucketEndTime(start.plus(1, ChronoUnit.DAYS));
        record.setOpen(new BigDecimal("2500.00"));
        record.setHigh(new BigDecimal("2550.00"));
        record.setLow(new BigDecimal("2490.00"));
        record.setClose(new BigDecimal("2510.00"));
        record.setVolume(volume);
        record.setOpenInterest(null);
        record.setSourceJobId(UUID.randomUUID().toString());
        record.setSourceChunkId(UUID.randomUUID().toString());
        record.setIngestedAt(Instant.now());
        record.setSourceSystem("s1-historical-backfill");
        return record;
    }

    private static final class CollectingDlqSink implements SinkFunction<DlqEvent> {
        private static final long serialVersionUID = 1L;

        @Override
        public void invoke(DlqEvent value, Context context) {
            COLLECTED_DLQ_EVENTS.add(value);
        }
    }
}
