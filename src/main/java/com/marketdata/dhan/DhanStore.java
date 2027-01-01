package com.marketdata.dhan;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.observation.*;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.context.annotation.Conditional;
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
@Conditional(DhanAcquisition.class)
public class DhanStore {
    @Component("dhanPublication")
    @Conditional(DhanAcquisition.class)
    record PublicationHealth(DhanStore store) implements HealthIndicator {
        @Override public Health health() { return store.publicationHealth(); }
    }

    private final LiveGatewayOwnership owner;
    private final ObservationJournal journal;
    private final KafkaTemplate<String,Object> kafka;
    private final DhanSettings settings;
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    @org.springframework.beans.factory.annotation.Value("${marketdata.provider.dhan.pro.wide-depth-topic:mbdc.dhan.observations.v2}")
    private String wideDepthTopic;

    @org.springframework.beans.factory.annotation.Autowired
    void checkTopics(org.springframework.beans.factory.ObjectProvider<com.marketdata.config.kafka.KafkaTopicProperties> topics) {
        var reserved = topics.getIfAvailable();
        var names = Set.of(settings.topic(),wideDepthTopic);
        for (String topic : names) {
            if (topic.length()>249 || !topic.matches("[a-zA-Z0-9_.-]+") || topic.equals(".") || topic.equals(".."))
                throw new IllegalArgumentException("Invalid Dhan observation topic");
        }
        if (reserved!=null) json.valueToTree(reserved).forEach(v -> {
            if (names.contains(v.asText())) throw new IllegalArgumentException("Dhan requires independent observation topics");
        });
    }
    private DhanCustody custody;

    @org.springframework.beans.factory.annotation.Autowired
    void openCustody(org.springframework.core.env.Environment env) throws java.io.IOException {
        String base=env.getProperty("marketdata.provider.dhan.pro.receipt-directory","data/dhan");
        if (base.isBlank()) throw new IllegalArgumentException("Dhan receipt directory required");
        custody=new DhanCustody(java.nio.file.Path.of(base).resolve("jvm-receipts"),
                env.getProperty("marketdata.provider.dhan.pro.receipt-bytes",Long.class,268435456L),json);
    }

    @jakarta.annotation.PreDestroy
    void closeCustody() throws java.io.IOException {
        if (custody!=null) custody.close();
    }
    boolean ready() { return custody.ready(); }
    int pendingReceipts() { return custody.pending(); }
    long recoveredReceipts() { return custody.recovered(); }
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
        write(jdbc,capture(roster,List.of(new Sample(roster.master+"/roster",roster.master,Instant.now(),
                "ROSTER",null,roster.all.values(),null,List.of()))),false,roster.session());
        owner.lockCurrentOwner();
        return roster;
    }

    // Do not hold the owner pin waiting for a large concurrent Kite activation.
    boolean mappingActivationBusy() {
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT FROM pg_locks WHERE relation='provider_instrument_mappings'::regclass
                  AND mode='ShareRowExclusiveLock' AND granted AND pid<>pg_backend_pid()
                  AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))
                """,Boolean.class));
    }

    void requireRun(UUID run, LocalDate date, int size) {
        jdbc.execute("LOCK TABLE provider_instrument_mappings IN SHARE ROW EXCLUSIVE MODE NOWAIT");
        if (!Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT FROM instrument_master_snapshot_runs
                WHERE run_id=? AND provider='DHAN' AND snapshot_date=? AND run_status='COMPLETED'
                  AND completed_at <= clock_timestamp() AND total_parsed=? AND total_persisted=?
                  AND total_persisted=(SELECT count(*) FROM provider_instrument_master_snapshots WHERE run_id=?))
                """, Boolean.class,run,date,size,size,run)))
            throw new IllegalStateException("Dhan master evidence incomplete");
    }

    DhanCustody.Batch capture(DhanRoster roster,List<Sample> samples) {
        return new DhanCustody.Batch(1,owner.generation(),roster.master,roster.day,roster.config.constituentVersion(),
                settings.topic(),wideDepthTopic,samples);
    }

    // A retired Dhan REST response grants no rights and says nothing about Kite.
    void interruption() { owner.dhanTransportInterrupted(); }

    boolean save(DhanRoster roster, List<Sample> batch) {
        try {
            owner.requireLiveWork();
            var accepted=new java.util.concurrent.atomic.AtomicBoolean();
            custody.deliver(capture(roster,batch),receipt -> accepted.set(commit(receipt,false)));
            return accepted.get();
        } catch (RuntimeException failure) {
            owner.coverageLost();
            throw failure;
        }
    }

    void recover() {
        if (custody.ready()) return;
        owner.coverageLost();
        custody.recover(receipt -> commit(receipt,true));
    }

    private boolean commit(DhanCustody.Batch batch,boolean replay) {
        return owner.withQuotePin(db -> {
            db.execute("SET LOCAL synchronous_commit=on");
            if (replay) {
                // Recover only original evidence. A successor cannot invent an admission
                // with the new master, owner, contract, topic or provider clock.
                if (!batch.topic().equals(settings.topic()) || !batch.wideTopic().equals(wideDepthTopic)
                        || batch.gateway()>owner.generation()
                        || !Boolean.TRUE.equals(db.queryForObject("""
                        SELECT EXISTS(SELECT FROM dhan_acquisition WHERE gateway=? AND master=?
                          AND product='ROSTER' AND evidence->>'tradingDate'=?)
                        """,Boolean.class,batch.gateway(),batch.master(),batch.tradingDate().toString())))
                    throw new IllegalStateException("Receipt has no matching original roster or route");
            }
            return write(db,batch,replay,null);
        });
    }
    private boolean write(JdbcTemplate db, DhanCustody.Batch batch,boolean replay,
                          com.marketdata.auth.service.DhanAuthService.Identity session) {
        boolean accepted=true;
        for (Sample s : batch.entries()) {
            var b = s.binding();
            var id = b == null ? null : b.canonical();
            boolean wide = s.observations().stream().anyMatch(o -> o.fields().values().stream()
                    .anyMatch(MarketObservation.UnsignedSide.class::isInstance));
            ObjectNode doc = json.createObjectNode().put("schema",wide ? 2 : 1).put("provider","DHAN")
                    .put("gateway",batch.gateway()).put("sourceId",s.source().toString())
                    .put("master",batch.master().toString()).put("tradingDate",batch.tradingDate().toString())
                    .put("constituents",batch.constituents()).put("product",s.product())
                    .put("delivery",s.id()).put("receipt",s.receipt().toString()).put("analyticsEligible",false);
            // A master UUID joins every forced receipt and replay to the original grant.
            // Only the private roster carries this link. No credential enters the ledger.
            if (session!=null && session.id()!=null) doc.set("brokerSession",json.valueToTree(session));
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
            if (replay && b!=null && !Boolean.TRUE.equals(db.queryForObject("""
                    SELECT EXISTS(SELECT FROM dhan_acquisition WHERE gateway=? AND master=?
                       AND product='ROSTER' AND evidence->'data' @> jsonb_build_array(?::jsonb))
                    """,Boolean.class,batch.gateway(),batch.master(),doc.get("binding").toString())))
                throw new IllegalStateException("Receipt binding differs from retained roster");
            if (!replay && b != null && db.queryForList("""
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
                    """,s.id(),batch.gateway(),batch.master(),s.source(),s.product(),id,
                    Timestamp.from(s.receipt()),trade == null ? null : Timestamp.from(trade),
                    price,doc.toString(),s.wire(),publish ? (wide ? batch.wideTopic() : batch.topic()) : null);
            if (inserted == 0) {
                if (!Boolean.TRUE.equals(db.queryForObject("""
                        SELECT evidence = ?::jsonb AND original IS NOT DISTINCT FROM ?::bytea
                            AND topic IS NOT DISTINCT FROM ?::text
                        FROM dhan_acquisition WHERE delivery=?
                        """,Boolean.class,doc.toString(),s.wire(),publish ? (wide ? batch.wideTopic() : batch.topic()) : null,s.id())))
                {
                    // A proved collision, unlike a failed SQL command, is durable
                    // quarantine evidence. Never acknowledge it as a financial retry.
                    owner.coverageLost();
                    accepted=false;
                    doc.put("product","QUARANTINE").put("rejectedProduct",s.product())
                            .put("failure","CONFLICTING_DELIVERY").put("originalDelivery",s.id());
                    String rejected=s.id()+"/conflict/"+com.marketdata.rustsidecar.nativefeed.NativeWire.digest(
                            doc.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    doc.put("delivery",rejected);
                    if (db.update("""
                            INSERT INTO dhan_acquisition(delivery,gateway,master,source_id,product,canonical,
                                received_at,evidence,original)
                            VALUES (?,?,?,?,'QUARANTINE',?,?,?::jsonb,?) ON CONFLICT(delivery) DO NOTHING
                            """,rejected,batch.gateway(),batch.master(),s.source(),id,Timestamp.from(s.receipt()),
                            doc.toString(),s.wire())==0 && !Boolean.TRUE.equals(db.queryForObject("""
                            SELECT evidence=?::jsonb AND original IS NOT DISTINCT FROM ?::bytea
                            FROM dhan_acquisition WHERE delivery=?
                            """,Boolean.class,doc.toString(),s.wire(),rejected)))
                        throw new IllegalStateException("Conflicting Dhan quarantine");
                }
            } else {
                for (var o : s.observations()) if (!journal.append(o))
                    throw new IllegalStateException("Dhan journal already contains detached delivery");
            }
        }
        return accepted;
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

    // A broker Retry-After extends the same durable family slot for the next owner.
    void defer(String family, Duration delay) {
        if (delay.isNegative() || delay.isZero()) return;
        owner.withQuotePin(db -> db.update("""
                INSERT INTO dhan_request_slot(family,next_request)
                VALUES (?,clock_timestamp()+? * interval '1 millisecond')
                ON CONFLICT(family) DO UPDATE SET next_request=greatest(dhan_request_slot.next_request,excluded.next_request)
                """,family,delay.toMillis()));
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

    private volatile boolean unconfirmed;

    /** Outbox state is independent of the current socket, local spool and acquisition coverage. */
    Health publicationHealth() {
        try {
            return jdbc.queryForObject("""
                    SELECT count(*),min(created_at),clock_timestamp()
                    FROM dhan_acquisition WHERE topic IS NOT NULL AND acknowledged_at IS NULL
                    """,(rs,row) -> {
                long pending=rs.getLong(1);
                boolean failed=pending>0 && unconfirmed;
                var health=(failed ? Health.down() : Health.up()).withDetail("sql","AVAILABLE")
                        .withDetail("pendingPublications",pending)
                        .withDetail("publication",failed ? "ACK_UNCONFIRMED" : pending>0 ? "BACKLOG" : "NO_PENDING")
                        .withDetail("analyticsEligible",false);
                if (pending>0) {
                    // Time in the SQL outbox, independent of provider time or a replayed receipt.
                    var oldest=rs.getTimestamp(2).toInstant();
                    health.withDetail("oldestPendingCreatedAt",oldest.toString())
                            .withDetail("oldestPendingMillis",java.time.Duration.between(oldest,rs.getTimestamp(3).toInstant()).toMillis());
                }
                return health.build();
            });
        } catch (org.springframework.dao.DataAccessException unavailable) {
            return Health.down().withDetail("sql","UNAVAILABLE").withDetail("publication","UNKNOWN").build();
        }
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
            unconfirmed=false;
        } catch (Exception failure) {
            unconfirmed=true;
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new IllegalStateException("Dhan outbox delivery unconfirmed, retaining SQL evidence");
        }
    }
}
