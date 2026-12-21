package com.marketdata.rustsidecar.nativefeed;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.ObservationJournal;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.time.Clock;
import java.util.*;
import com.marketdata.observation.MarketObservation;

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

    /** Commit one bounded poll atomically before the listener may acknowledge its offsets. */
    public java.util.List<Result> acceptBatch(java.util.List<ConsumerRecord<String,String>> records) {
        if (records.isEmpty() || records.size()>settings.batch()) throw new IllegalArgumentException("Bad poll size");
        if (records.size()==1) return List.of(accept(records.getFirst()));
        if (records.size()>256) throw new IllegalArgumentException("Native poll exceeds SQL limit");
        var packets=records.stream().map(this::validated).toList();
        return tx.execute(status -> {
            var known=new ArrayList<java.time.Instant>();
            var params=new ArrayList<Object>();
            for (int i=0;i<records.size();i++) {
                var r=records.get(i);
                var t=clock.instant();
                known.add(t);
                Collections.addAll(params,packets.get(i).delivery(),r.value(),r.topic(),r.partition(),r.offset(),
                        t.getEpochSecond(),t.getNano());
            }
            var rows=String.join(",",Collections.nCopies(records.size(),"(?,?::jsonb,?,?,?,?,?)"));
            var fresh=new HashSet<>(jdbc.query("INSERT INTO native_market_evidence "
                    +"(delivery_id,evidence,topic,partition_id,kafka_offset,known_seconds,known_nanos) VALUES "+rows
                    +" ON CONFLICT (delivery_id) DO NOTHING RETURNING delivery_id",
                    (rs,n)->rs.getString(1),params.toArray()));
            // Reconcile every occurrence, including a different payload for a repeated ID in this poll.
            var pairs=String.join(",",Collections.nCopies(records.size(),"(?,?::jsonb)"));
            params.clear();
            for (int i=0;i<records.size();i++)
                Collections.addAll(params,packets.get(i).delivery(),records.get(i).value());
            var matched=jdbc.queryForObject("SELECT count(*) FROM (VALUES "+pairs+") v(id,payload) "
                    +"JOIN native_market_evidence e ON e.delivery_id=v.id AND e.evidence=v.payload",
                    Integer.class,params.toArray());
            if (!Objects.equals(matched,records.size())) throw new IllegalStateException("Native custody conflict");
            var events=new ArrayList<MarketObservation>();
            var results=new ArrayList<Result>();
            for (int i=0;i<records.size();i++) {
                var packet=packets.get(i);
                if (!fresh.remove(packet.delivery())) {
                    results.add(Result.DUPLICATE);
                    continue;
                }
                var projected=packet.project(settings,known.get(i));
                events.addAll(projected);
                results.add(projected.isEmpty()?Result.EVIDENCE_ONLY:Result.JOURNALED);
            }
            if (!fresh.isEmpty()) throw new IllegalStateException("Unexpected native delivery");
            journal.appendNewShadow(events);
            return List.copyOf(results);
        });
    }

    private NativeWire.Packet validated(ConsumerRecord<String,String> record) {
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
        return packet;
    }

    public Result accept(ConsumerRecord<String,String> record) {
        var packet=validated(record);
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
