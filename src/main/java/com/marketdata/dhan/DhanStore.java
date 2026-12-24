package com.marketdata.dhan;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.observation.*;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import static com.marketdata.observation.MarketObservation.*;

/** Append-only acquisition archive and transactional publication intent. */
@Component
@ConditionalOnProperty(name="marketdata.provider.live-selection", havingValue="DHAN")
public class DhanStore {
    private final LiveGatewayOwnership owner;
    private final ObservationJournal journal;
    private final KafkaTemplate<String,Object> kafka;
    private final DhanSettings settings;
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    ObjectMapper mapper() { return json; }

    public DhanStore(LiveGatewayOwnership owner, ObservationJournal journal, ObjectMapper mapper, JdbcTemplate jdbc,
                     @Qualifier("durableKafkaTemplate") KafkaTemplate<String,Object> kafka, DhanSettings settings) {
        this.jdbc = jdbc;
        this.owner = owner;
        this.journal = journal;
        this.kafka = kafka;
        this.settings = settings;
        this.json = mapper.copy().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    record Sample(String id, UUID source, Instant receipt, String product, DhanRoster.Binding binding,
                  Object data, byte[] wire, List<MarketObservation> observations) {}

    // Registration, validation and the roster receipt are a single decision. Never
    // hold the ownership lock across the master download or socket operations.
    @Transactional(timeoutString="${marketdata.provider.dhan.pro.install-timeout-seconds:60}")
    public DhanRoster install(java.util.function.Supplier<DhanRoster> candidate) {
        jdbc.execute("SET LOCAL synchronous_commit=on");
        owner.lockCurrentOwner();
        var roster = candidate.get();
        write(jdbc,roster,List.of(new Sample(roster.master+"/roster",roster.master,Instant.now(),
                "ROSTER",null,roster.all.values(),null,List.of())));
        owner.lockCurrentOwner();
        return roster;
    }

    void save(DhanRoster roster, List<Sample> batch) {
        owner.withQuotePin(db -> {
            write(db,roster,batch);
            return batch.size();
        });
    }

    private void write(JdbcTemplate db, DhanRoster roster, List<Sample> batch) {
        for (Sample s : batch) {
            var b = s.binding();
            var id = b == null ? null : b.canonical();
            ObjectNode doc = json.createObjectNode().put("schema",1).put("provider","DHAN")
                    .put("gateway",owner.generation()).put("sourceId",s.source().toString())
                    .put("master",roster.master.toString()).put("tradingDate",roster.day.toString())
                    .put("constituents",roster.config.constituentVersion()).put("product",s.product())
                    .put("delivery",s.id()).put("receipt",s.receipt().toString()).put("analyticsEligible",false);
            doc.set("binding",json.valueToTree(b));
            doc.set("data",json.valueToTree(s.data()));
            doc.set("observations",json.valueToTree(s.observations()));
            Instant trade = null;
            BigDecimal price = null;
            for (MarketObservation o : s.observations()) {
                if (o.fields().get(Field.PRICE) instanceof Scalar scalar) {
                    price = scalar.number();
                    trade = o.clocks().lastTrade();
                }
            }
            boolean publish = !Set.of("ROSTER","RESPONSE","QUARANTINE").contains(s.product());
            if (b != null && db.queryForList("""
                    SELECT 1 FROM provider_instrument_mappings WHERE provider='DHAN'
                    AND provider_instrument_id=? AND canonical_instrument_id=? AND mapping_version=?
                    AND effective_to IS NULL AND validation_status='VALID' AND mapping_status='ACTIVE'
                    FOR SHARE
                    """, Long.toString(b.key().compositeToken()), id, b.version()).size() != 1)
                throw new IllegalStateException("Dhan mapping no longer active");
            int inserted = db.update("""
                    INSERT INTO dhan_acquisition(delivery,gateway,master,source_id,product,canonical,
                        received_at,last_trade,price,evidence,original,topic)
                    VALUES (?,?,?,?,?,?,?,?,?,?::jsonb,?,?) ON CONFLICT(delivery) DO NOTHING
                    """,s.id(),owner.generation(),roster.master,s.source(),s.product(),id,
                    Timestamp.from(s.receipt()),trade == null ? null : Timestamp.from(trade),
                    price,doc.toString(),s.wire(),publish ? settings.topic() : null);
            if (inserted == 0) {
                if (!Boolean.TRUE.equals(db.queryForObject("""
                        SELECT evidence = ?::jsonb AND original IS NOT DISTINCT FROM ?::bytea
                        FROM dhan_acquisition WHERE delivery=?
                        """,Boolean.class,doc.toString(),s.wire(),s.id())))
                    throw new IllegalStateException("Conflicting Dhan delivery");
            } else {
                for (var o : s.observations()) if (!journal.append(o))
                    throw new IllegalStateException("Dhan journal already contains detached delivery");
            }
        }
    }

    Optional<JsonNode> quote(DhanRoster roster, DhanRoster.Binding binding, UUID source, String attempt) {
        return owner.withQuotePin(db -> db.query("""
                SELECT d.evidence::text FROM dhan_acquisition d JOIN provider_instrument_mappings m
                  ON m.provider='DHAN' AND m.provider_instrument_id=? AND m.mapping_version=?
                  AND m.canonical_instrument_id=d.canonical AND m.effective_to IS NULL
                  AND m.validation_status='VALID' AND m.mapping_status='ACTIVE'
                WHERE d.gateway=? AND d.master=? AND d.canonical=? AND d.source_id=?
                  AND d.price IS NOT NULL AND d.evidence #>> '{data,capture,connection}'=?
                  AND d.admission > COALESCE((SELECT max(admission) FROM dhan_acquisition
                      WHERE source_id=d.source_id AND product='QUARANTINE'),0)
                ORDER BY d.admission DESC LIMIT 1
                """,(rs,i) -> {
                    try { return json.readTree(rs.getString(1)); }
                    catch (java.io.IOException corrupt) { throw new IllegalStateException("Invalid quote evidence"); }
                },Long.toString(binding.key().compositeToken()),binding.version(),owner.generation(),
                roster.master,binding.canonical(),source,attempt).stream().findFirst());
    }

    /** Bounded admission-order replay of a canonical instrument, including previous gateway generations. */
    public List<JsonNode> history(UUID canonical,String product,long after,int limit) {
        if (canonical==null || product==null || after<0 || limit<1 || limit>1000)
            throw new IllegalArgumentException("Invalid Dhan page");
        return owner.withQuotePin(db -> db.query("""
                SELECT admission,evidence::text FROM dhan_acquisition WHERE canonical=?
                AND product=? AND admission>? ORDER BY admission LIMIT ?
                """,(rs,i) -> {
                    try {
                        ObjectNode event = (ObjectNode)json.readTree(rs.getString(2));
                        return (JsonNode)event.put("admission",rs.getLong(1));
                    } catch (java.io.IOException invalid) { throw new IllegalStateException("Invalid Dhan evidence"); }
                },canonical,product,after,limit));
    }

    boolean reserve(String family, Duration spacing) {
        return owner.withQuotePin(db -> db.update("""
                INSERT INTO dhan_request_slot(family,next_request)
                VALUES (?,clock_timestamp()+? * interval '1 millisecond')
                ON CONFLICT(family) DO UPDATE SET next_request=excluded.next_request
                WHERE dhan_request_slot.next_request <= clock_timestamp()
                """,family,spacing.toMillis()) == 1);
    }

    private record Intent(long id, String topic, String key, String document) {}

    private final java.util.concurrent.atomic.AtomicBoolean sending = new java.util.concurrent.atomic.AtomicBoolean();

    /** Single elected gateway. No database lock over Kafka I/O. Consumers deduplicate by delivery. */
    @Scheduled(fixedDelayString="${marketdata.provider.dhan.pro.publish-delay-ms:200}")
    void dispatch() {
        if (!sending.compareAndSet(false,true)) return;
        Thread.ofVirtual().name("dhan-outbox").start(() -> {
            try { publish(); }
            catch (RuntimeException e) {
                org.slf4j.LoggerFactory.getLogger(DhanStore.class).warn("Outstanding Dhan publication ({})",
                        e.getClass().getSimpleName());
            } finally { sending.set(false); }
        });
    }

    public synchronized void publish() {
        if (!owner.acceptsLiveWork()) return;
        var pending = owner.withQuotePin(db -> db.query("""
                SELECT admission,topic,coalesce(canonical::text,delivery),evidence::text
                FROM dhan_acquisition WHERE acknowledged_at IS NULL AND topic IS NOT NULL
                ORDER BY admission LIMIT 512
                """,(rs,i) -> new Intent(rs.getLong(1),rs.getString(2),rs.getString(3),rs.getString(4))));
        if (pending.isEmpty()) return;
        try {
            var sends = new ArrayList<java.util.concurrent.CompletableFuture<?>>();
            for (var row : pending) {
                owner.requireLiveWork();
                sends.add(kafka.send(row.topic(),row.key(),json.readTree(row.document())));
            }
            java.util.concurrent.CompletableFuture.allOf(sends.toArray(java.util.concurrent.CompletableFuture[]::new))
                    .get(65, java.util.concurrent.TimeUnit.SECONDS);
            owner.withQuotePin(db -> db.batchUpdate("""
                    UPDATE dhan_acquisition SET acknowledged_at=clock_timestamp()
                    WHERE admission=? AND acknowledged_at IS NULL
                    """,pending,512,(ps,row) -> ps.setLong(1,row.id())));
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new IllegalStateException("Dhan outbox delivery unconfirmed, retaining SQL evidence");
        }
    }
}
