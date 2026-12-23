package com.marketdata.rustsidecar.nativefeed;


import com.marketdata.observability.metrics.PathTiming;
import static com.marketdata.observability.metrics.PathTiming.Step.*;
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

    private final Runnable fence;

    // Standalone evidence replay fixtures have no live application context.
    NativeInbox(JdbcTemplate jdbc, ObservationJournal journal, NativeSettings settings, Clock clock) {
        this(jdbc, journal, settings, clock, () -> {});
    }

    NativeInbox(JdbcTemplate jdbc, ObservationJournal journal, NativeSettings settings, Clock clock,
                com.marketdata.connectivity.ownership.LiveGatewayOwnership owner) {
        this(jdbc, journal, settings, clock, owner::lockCurrentOwner);
    }

    private NativeInbox(JdbcTemplate jdbc, ObservationJournal journal, NativeSettings settings, Clock clock,
                        Runnable fence) {
        this.fence = fence;
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(new DataSourceTransactionManager(Objects.requireNonNull(jdbc.getDataSource())));
        this.journal = journal;
        this.settings = settings;
        this.clock = clock;
    }

    // A prior commit is historical evidence only. Probe the configured database
    // on a fresh read-only transaction, never inside a business poll.
    boolean probeDatabase() {
        try {
            var probe=new TransactionTemplate(tx.getTransactionManager());
            probe.setReadOnly(true);
            probe.setTimeout(Math.toIntExact((settings.ackMillis()+999L)/1000));
            return Boolean.TRUE.equals(probe.execute(status->jdbc.queryForObject("""
                    SELECT NOT pg_is_in_recovery()
                        AND NOT EXISTS (SELECT delivery_id, evidence, partition_id, kafka_offset
                            FROM native_market_evidence WHERE false)
                        AND NOT EXISTS (SELECT delivery_id, scope, known_seconds, known_nanos
                            FROM typed_market_observations WHERE false)
                        AND ?::jsonb = '{}'::jsonb
                    """,Boolean.class,"{}")));
        } catch(RuntimeException unavailable) {
            return false;
        }
    }

    boolean prepare() {
        try (var interval = PathTiming.start(PREPARE)) {
            settings.authority();
            json.readerFor(NativeWire.Packet.class);
            json.readerFor(NativeWire.Capture.class);
            // Resolve the actual UUID, numeric and tree codecs with bounded
            // configuration metadata. No capture coordinate or event is created.
            NativeWire.prepareBinding(json, settings);
            journal.prepareShadowCodecs();
            return probeDatabase();
        }
    }

    private volatile long lastCommitMillis;
    private volatile boolean sqlFailure;
    void committed(){ lastCommitMillis=System.currentTimeMillis(); sqlFailure=false; }
    void failed(){ sqlFailure=true; }
    long lastCommitMillis(){ return lastCommitMillis; }
    boolean sqlFailure(){ return sqlFailure; }

    public enum Result { JOURNALED, EVIDENCE_ONLY, DUPLICATE }

    /** Commit one bounded poll atomically before the listener may acknowledge its offsets. */
    public java.util.List<Result> acceptBatch(java.util.List<ConsumerRecord<String,String>> records) {
        if (records.isEmpty() || records.size()>settings.batch()) throw new IllegalArgumentException("Bad poll size");
        if (records.size()==1) return List.of(accept(records.getFirst()));
        if (records.size()>256) throw new IllegalArgumentException("Native poll exceeds SQL limit");
        long offset = records.getFirst().offset();
        List<NativeWire.Packet> packets;
        try (var interval = PathTiming.start(PACKETS, offset)) {
            packets=records.stream().map(this::validated).toList();
        }
        var transaction = PathTiming.start(TX_TOTAL, offset);
        var opening = PathTiming.start(TX_OPEN, offset);
        var outcome = tx.execute(status -> {
            opening.close();
            try (var interval = PathTiming.start(INBOX_PIN, offset)) {
                fence.run();
            }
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
            // Parse each JSON document once on the fresh path. Check returned
            // evidence against every supplied occurrence, including duplicates
            // of the same delivery in this poll.
            HashSet<String> fresh;
            try (var interval = PathTiming.start(RAW_INSERT, offset)) {
                fresh=new HashSet<>(jdbc.query("""
                        WITH supplied(id,payload,topic,part,pos,seconds,nanos) AS MATERIALIZED (VALUES
                        """+rows+"""
                        ), stored AS (
                            INSERT INTO native_market_evidence
                                (delivery_id,evidence,topic,partition_id,kafka_offset,known_seconds,known_nanos)
                            SELECT * FROM supplied
                            ON CONFLICT (delivery_id) DO NOTHING RETURNING delivery_id,evidence
                        )
                        SELECT stored.delivery_id,stored.evidence=supplied.payload
                        FROM stored JOIN supplied ON supplied.id=stored.delivery_id
                        """, (rs,n)->{
                            if (!rs.getBoolean(2)) throw new IllegalStateException("Native custody conflict");
                            return rs.getString(1);
                        },params.toArray()));
            }
            if (fresh.size()!=records.size()) {
                // A concurrent winner can be invisible in the INSERT statement's
                // snapshot. Reconcile all rows under the next READ COMMITTED snapshot.
                var pairs=String.join(",",Collections.nCopies(records.size(),"(?,?::jsonb)"));
                params.clear();
                for (int i=0;i<records.size();i++)
                    Collections.addAll(params,packets.get(i).delivery(),records.get(i).value());
                var matched=jdbc.queryForObject("SELECT count(*) FROM (VALUES "+pairs+") v(id,payload) "
                        +"JOIN native_market_evidence e ON e.delivery_id=v.id AND e.evidence=v.payload",
                        Integer.class,params.toArray());
                if (!Objects.equals(matched,records.size())) throw new IllegalStateException("Native custody conflict");
            }
            var events=new ArrayList<MarketObservation>();
            var results=new ArrayList<Result>();
            try (var interval = PathTiming.start(PROJECT, offset)) {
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
            }
            if (!fresh.isEmpty()) throw new IllegalStateException("Unexpected native delivery");
            try (var interval = PathTiming.start(TYPED, offset)) {
                journal.appendNewShadow(events);
            }
            return List.copyOf(results);
        });
        transaction.close();
        return outcome;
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
            fence.run();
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
