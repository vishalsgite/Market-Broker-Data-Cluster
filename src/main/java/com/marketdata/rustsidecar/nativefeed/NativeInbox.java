package com.marketdata.rustsidecar.nativefeed;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.ObservationJournal;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.time.Clock;
import java.util.Objects;

/** First visibility is assigned once here. Exact replay never changes known-at or enters live sinks. */
public final class NativeInbox {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final ObservationJournal journal;
    private final NativeSettings settings;
    private final Clock clock;
    private final ObjectMapper json = new ObjectMapper()
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .disable(com.fasterxml.jackson.databind.DeserializationFeature.ACCEPT_FLOAT_AS_INT);

    public NativeInbox(JdbcTemplate jdbc, ObservationJournal journal, NativeSettings settings, Clock clock) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(new DataSourceTransactionManager(Objects.requireNonNull(jdbc.getDataSource())));
        this.journal = journal;
        this.settings = settings;
        this.clock = clock;
    }

    public enum Result { JOURNALED, EVIDENCE_ONLY, DUPLICATE }

    public Result accept(ConsumerRecord<String,String> record) {
        NativeWire.Packet packet;
        try {
            packet = json.readValue(record.value(), NativeWire.Packet.class);
        } catch (IOException | RuntimeException invalid) {
            throw new IllegalStateException("Invalid native record");
        }
        if (!packet.key().equals(record.key()) || !settings.topic().equals(record.topic())
                || !record.topic().equals(packet.capture().topic()))
            throw new IllegalStateException("Wrong native route");
        try { packet.verify(settings); }
        catch (IllegalArgumentException invalid) { throw new IllegalStateException("Inconsistent native packet"); }
        return tx.execute(status -> {
            var known = clock.instant();
            int inserted = jdbc.update("""
                    INSERT INTO native_market_evidence
                    (delivery_id, evidence, topic, partition_id, kafka_offset, known_seconds, known_nanos)
                    VALUES (?, ?::jsonb, ?, ?, ?, ?, ?) ON CONFLICT (delivery_id) DO NOTHING
                    """, packet.delivery(), record.value(), record.topic(), record.partition(), record.offset(),
                    known.getEpochSecond(), known.getNano());
            if (inserted == 0) {
                if (!Boolean.TRUE.equals(jdbc.queryForObject("""
                        SELECT evidence = ?::jsonb FROM native_market_evidence WHERE delivery_id = ?
                        """, Boolean.class, record.value(), packet.delivery())))
                    throw new IllegalStateException("Conflicting native delivery " + packet.delivery());
                return Result.DUPLICATE;
            }
            var observations = packet.project(settings, known);
            for (var event : observations) {
                if (!journal.append(event)) throw new IllegalStateException("Unaccounted journal collision");
            }
            return observations.isEmpty() ? Result.EVIDENCE_ONLY : Result.JOURNALED;
        });
    }
}
