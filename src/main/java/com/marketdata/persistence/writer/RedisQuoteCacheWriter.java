package com.marketdata.persistence.writer;

import com.marketdata.observability.metrics.PathTiming;
import static com.marketdata.observability.metrics.PathTiming.Step.*;
import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.connectivity.ownership.QuoteOrder;
import com.marketdata.connectivity.ownership.QuoteOrder.Outcome;
import com.marketdata.connectivity.ownership.QuoteOrder.Capability;
import static com.marketdata.persistence.writer.QuoteRecovery.nanos;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.ArrayList;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Submission is tentative. The managed gateway validates both Redis aliases and
 * a committed PostgreSQL receipt on every read, including L1 and aggregate reads.
 * The raw Redis keys are cache material and confer no business authority alone.
 */
@Component
public class RedisQuoteCacheWriter {

    private static final Logger log = LoggerFactory.getLogger(RedisQuoteCacheWriter.class);
    private static final String REDIS_KEY_PREFIX = "mds:quote:";
    private static final String REDIS_TOKEN_NAMESPACE = "token:";
    private static final String TS_SUFFIX = ":ts";
    private static final Duration QUOTE_TTL = Duration.ofHours(18);
    private static final long FAILURE_LOG_THROTTLE_MILLIS = 30_000L;

    // Atomic GET-compare-SET: rejects the write (returns 0) when a strictly newer timestamp is
    // already stored, otherwise durably stores both the epoch-millis marker and the JSON quote
    // payload with a shared TTL in a single round trip.
    private static final byte[] CAS_SCRIPT = ("""
            local tsKey = KEYS[1]
            local dataKey = KEYS[2]
            -- Keep integer milliseconds compatible with old markers. Compare sub-ms
            -- digits separately because Lua doubles cannot represent epoch nanos.
            local function parts(ts)
                local stamp, scope, pos, event = string.match(ts, '^([^|]+)|([^|]+)|(%d+)|(%d*)$')
                local ms, ns = string.match(stamp or ts, '^(-?%d+)%.?(%d*)$')
                return tonumber(ms), tonumber(ns) or 0, scope, pos, event
            end
            local newTs, newNs, scope, pos, event = parts(ARGV[1])
            local ttlSeconds = ARGV[3]
            for i = 1, #KEYS, 2 do
            local oldRevision = redis.call('GET', KEYS[i+1] .. ':authority')
            if oldRevision and (not ARGV[4] or oldRevision >= ARGV[4]) then return 0 end
            local existingTsRaw = redis.call('GET', KEYS[i])
            -- A receipt from a different gateway uses a different position domain.
            -- SQL validates continuity and the economic floor before this transition.
            local rotated = oldRevision and ARGV[4] and (ARGV[5]=='2' or ARGV[5]=='1'
                    and string.sub(oldRevision,1,19) < string.sub(ARGV[4],1,19))
            if existingTsRaw and not rotated then
                local oldTs, oldNs, oldScope, oldPos, oldEvent = parts(existingTsRaw)
                if not oldTs or oldTs > newTs or (oldTs == newTs and oldNs > newNs) then return 0 end
                if oldScope then
                    if not scope or oldPos >= pos then return 0 end
                    if oldScope ~= scope then
                        local base = string.match(scope, '^(.+:)[%x%-]+$')
                        if not base or oldScope ~= base .. 'null' then return 0 end
                    end
                    if oldEvent ~= '' and oldEvent > event then return 0 end
                elseif oldTs == newTs and oldNs == newNs then
                    return 0
                end
            end
            end
            for i = 1, #KEYS, 2 do
                redis.call('SET', KEYS[i], ARGV[1], 'EX', ttlSeconds)
                redis.call('SET', KEYS[i+1], ARGV[2], 'EX', ttlSeconds)
                if ARGV[4] then
                    redis.call('SET', KEYS[i+1] .. ':authority', ARGV[4], 'EX', ttlSeconds)
                end
            end
            return 1
            """).getBytes(StandardCharsets.UTF_8);

    // Required in the Spring application. Standalone repository fixtures have no live context.
    private static final byte[] MATCH_SCRIPT = ("""
            for i=1,#KEYS,2 do
                if redis.call('GET',KEYS[i]) ~= ARGV[1]
                    or redis.call('GET',KEYS[i+1]) ~= ARGV[2]
                    or redis.call('GET',KEYS[i+1] .. ':authority') ~= ARGV[3] then return 0 end
            end
            return 1
            """).getBytes(StandardCharsets.UTF_8);

    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.connectivity.ownership.LiveGatewayOwnership gateway;

    // Standalone pre-V56 contexts have no activation service. The full
    // application requires the authority bean and installs the V56 schema.
    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private com.marketdata.instrument.kite.KiteMappingAuthority mapping;
    private final RedisTemplate<String, Object> redisTemplate;
    private final Executor virtualThreadExecutor;
    private final MarketDataMetricsFacade metricsFacade;
    private final StringRedisSerializer stringSerializer = new StringRedisSerializer();
    private final AtomicLong lastFailureLogMillis = new AtomicLong(0);

    // Ultra-fast L1 In-Memory Quote Cache (keyed by raw provider token: always present,
    // regardless of canonical-mapping resolution state).
    private final Map<Long, QuoteSnapshot> l1QuoteCache = new ConcurrentHashMap<>(4096);

    public RedisQuoteCacheWriter(
            RedisTemplate<String, Object> redisTemplate,
            @Qualifier("virtualThreadExecutor") Executor virtualThreadExecutor,
            MarketDataMetricsFacade metricsFacade
    ) {
        this.redisTemplate = redisTemplate;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.metricsFacade = metricsFacade;
    }

    // Constructor-only fixtures have no managed gateway. All managed producers and
    // cold readers share the same order, including after a registration outage.
    private final QuoteOrder local = new QuoteOrder(4096);

    private QuoteOrder order() {
        var shared = gateway == null ? null : gateway.quoteOrder();
        return shared == null ? local : shared;
    }

    public QuoteOrder.State publicationState(long token) {
        return order().state(token);
    }

    public void updateQuoteCache(QuoteSnapshot snapshot) {
        if (snapshot == null || snapshot.lastUpdated()==null) {
            order().record(Outcome.INVALID);
            return;
        }
        var e=snapshot.evidence();
        if (e!=null && e.delivery()!=null) {
            if (e.exchangeFloor()!=null && e.exchangeFloor().isAfter(snapshot.lastUpdated())) {
                order().record(Outcome.INVALID);
                return;
            }
            if (snapshot.canonicalInstrumentId()!=null && (e.masterVersion()==null
                    || !validMapping(snapshot.canonicalInstrumentId()))) {
                order().record(Outcome.IDENTITY_CONFLICT);
                order().failed(snapshot);
                return;
            }
        }
        // The standalone constructor has no live authority. Preserve the isolated
        // reader/serializer contract for callers without Spring gateway wiring.
        if (gateway==null && e!=null && e.delivery()!=null
                && !l1QuoteCache.containsKey(snapshot.instrumentToken())
                && !loadCold(snapshot.instrumentToken(),true)) return;
        if (gateway != null && !gateway.acceptsLiveWork()) {
            order().record(Outcome.AUTHORITY_REVOKED);
            order().failed(snapshot);
            unavailable(new IllegalStateException("Quote admission fenced"));
            return;
        }
        order().submitPublication(snapshot, virtualThreadExecutor, this::publish, this::unavailable);
    }

    /** Batch variant: dispatches each snapshot through the same CAS path. No single-caller
     * use case currently produces true multi-key batches on the ingestion hot path (ticks
     * arrive one at a time from PersistenceEventListener); this is provided so a future
     * batch producer (e.g. snapshot replay/backfill) does not need to reimplement the CAS
     * semantics. Each key is still independently atomic; this is NOT a single pipelined
     * Redis round trip. */
    public void updateQuoteCacheBatch(List<QuoteSnapshot> snapshots) {
        if (snapshots == null || snapshots.isEmpty()) {
            return;
        }
        for (QuoteSnapshot snapshot : snapshots) {
            updateQuoteCache(snapshot);
        }
    }

    private boolean isStrictlyNewer(QuoteSnapshot incoming, QuoteSnapshot existing) {
        Instant incomingTs = incoming.lastUpdated();
        Instant existingTs = existing.lastUpdated();
        if (incomingTs == null) {
            return false;
        }
        if (existingTs == null) {
            return true;
        }
        if (incomingTs.isBefore(existingTs)) return false;
        var old = existing.evidence();
        var next = incoming.evidence();
        if (old == null || old.delivery() == null) return incomingTs.isAfter(existingTs);
        if (next == null || next.delivery() == null || !old.delivery().provider().equals(next.delivery().provider())
                || !old.delivery().generation().equals(next.delivery().generation())
                || !java.util.Objects.equals(old.masterVersion(), next.masterVersion())) return false;
        return next.delivery().comparePosition(old.delivery()) > 0
                && (event(old).isEmpty() || event(next).isEmpty() || event(old).compareTo(event(next)) <= 0);
    }

    private static boolean validMapping(String id) {
        try {
            return java.util.UUID.fromString(id).toString().equalsIgnoreCase(id);
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static String scope(QuoteSnapshot value) {
        var e = value.evidence();
        var d = e.delivery();
        return d.provider() + ":" + d.generation() + ":" + e.masterVersion() + ":" + value.instrumentToken()
                + ":" + value.canonicalInstrumentId();
    }

    private static String event(QuoteSnapshot.Evidence e) {
        if (e.exchangeFloor() == null) return "";
        return String.format(java.util.Locale.ROOT, "%019d%09d", e.exchangeFloor().getEpochSecond(), e.exchangeFloor().getNano());
    }

    private static String suffix(QuoteSnapshot snapshot) {
        if (snapshot.evidence() == null || snapshot.evidence().delivery() == null) return "";
        var d = snapshot.evidence().delivery();
        return "|" + scope(snapshot) + "|" + String.format(java.util.Locale.ROOT, "%019d%010d%010d",
                d.frame(), d.packet(), d.component()) + "|" + event(snapshot.evidence());
    }

    private record Head(long generation,long revision,byte[] payload,Long activation) {
        String coordinate() {
            return String.format(java.util.Locale.ROOT,"%019d%019d",generation,revision);
        }
    }

    private Head head(JdbcTemplate jdbc,long token) {
        return jdbc.query("""
                SELECT generation,revision,payload,%s FROM gateway_quote_head
                WHERE instrument_token=? AND valid_until>clock_timestamp()
                """.formatted(mapping==null?"NULL::bigint":"kite_activation"),
                rs-> rs.next()?new Head(rs.getLong(1),rs.getLong(2),rs.getBytes(3),rs.getObject(4,Long.class)):null,token);
    }

    private static QuoteSnapshot decode(Head proof,long token) {
        try {
            QuoteSnapshot result=QuoteReader.JSON.readValue(proof.payload(),QuoteSnapshot.class);
            if (result.instrumentToken()!=token || result.lastUpdated()==null)
                throw new IllegalStateException("Invalid cache token binding");
            return result;
        } catch (java.io.IOException invalid) {
            throw new IllegalStateException("Invalid quote receipt",invalid);
        }
    }

    // The immutable receipt and master select the activation even through ABA.
    // Pin the live decision until the Redis command and SQL proof finish.
    private record Result(QuoteSnapshot quote, Outcome outcome) {
        Result(Outcome outcome) { this(null,outcome); }
    }

    private Outcome publish(QuoteSnapshot input, QuoteOrder.Gap gap) {
        Result result;
        try {
            if (gateway==null) {
                synchronized (l1QuoteCache) {
                    result=write(null,input,gap);
                    if (result.quote()!=null) l1QuoteCache.put(input.instrumentToken(),result.quote());
                }
            } else {
                try (var interval=PathTiming.start(CACHE_CHECK)) {
                    gateway.checkBatch();
                }
                result=gateway.withQuotePin(jdbc->write(jdbc,input,gap));
                if (result.quote()!=null) l1QuoteCache.put(input.instrumentToken(),result.quote());
            }
        } catch (QuoteRecovery.MappingFailure unavailable) {
            result=new Result(Outcome.MAPPING_UNAVAILABLE);
        } catch (org.springframework.transaction.TransactionException | org.springframework.dao.QueryTimeoutException failure) {
            result=new Result(Outcome.INDETERMINATE);
        } catch (org.springframework.dao.TransientDataAccessException failure) {
            result=new Result(Outcome.RETRYABLE);
        } catch (org.springframework.dao.DataAccessException failure) {
            result=new Result(Outcome.DEPENDENCY_UNAVAILABLE);
        } catch (RuntimeException failure) {
            result=new Result(gateway!=null && !gateway.acceptsLiveWork()?Outcome.AUTHORITY_REVOKED:Outcome.UNEXPECTED);
            log.warn("Quote transaction failed ({})",failure.getClass().getSimpleName());
        }
        Outcome outcome=result.outcome();
        if (outcome==Outcome.COMMITTED) metricsFacade.incrementRedisQuoteWrites();
        else if (outcome==Outcome.STALE) metricsFacade.incrementRedisQuoteStaleRejected();
        else if (mapping!=null && outcome.failure() && QuoteOrder.material(input)) {
            // A failed write transaction must roll back first. Record its conservative
            // bound separately. A failure here still leaves the owner's local barrier.
            try {
                boolean recorded=gateway.withQuotePin(db->QuoteRecovery.record(
                        db,mapping,input,gateway.generation(),outcome));
                if (!recorded) order().record(Outcome.UNRECORDED);
            } catch (RuntimeException unavailable) {
                order().record(Outcome.UNRECORDED);
                unavailable(unavailable);
            }
        }
        return outcome;
    }

    private void unavailable(RuntimeException failure) {
        metricsFacade.incrementRedisQuoteWriteFailures();
        long now=System.currentTimeMillis(),last=lastFailureLogMillis.get();
        if (now-last>FAILURE_LOG_THROTTLE_MILLIS && lastFailureLogMillis.compareAndSet(last,now))
            log.warn("Quote cache authority unavailable ({})",failure.getClass().getSimpleName());
    }

    // Different capture generations have no common ordinal. Only an explicitly
    // new gateway may cross that boundary, without carrying old quote fields.
    private boolean eligibleSuccessor(QuoteSnapshot next,QuoteSnapshot old) {
        var a=next.evidence();
        var b=old.evidence();
        if (a==null || b==null || a.delivery()==null || b.delivery()==null)
            return isStrictlyNewer(next,old) && java.util.Objects.equals(
                    next.canonicalInstrumentId(),old.canonicalInstrumentId());
        if (a.delivery().generation().equals(b.delivery().generation()) && !isStrictlyNewer(next,old))
            return false;
        return next.lastUpdated().isAfter(old.lastUpdated()) && next.available()
                && next.canonicalInstrumentId()!=null && next.canonicalInstrumentId().equals(old.canonicalInstrumentId())
                && a.delivery().provider().equals(b.delivery().provider())
                && a.masterVersion()!=null && a.masterVersion().equals(b.masterVersion())
                && a.venue()!=null && a.venue().equals(b.venue())
                && a.segment()!=null && a.segment().equals(b.segment())
                && (event(b).isEmpty() || (!event(a).isEmpty() && event(a).compareTo(event(b))>=0));
    }

    // Claim the canonical clock inside the same transaction as the V55 receipt.
    // A later command failure rolls both back. This carries no price or prior data.
    private boolean advanceClock(JdbcTemplate jdbc,QuoteSnapshot quote) {
        return jdbc.update("""
                INSERT INTO kite_quote_clock AS prior(canonical_instrument_id,receipt_ns,exchange_floor_ns,valid_until)
                VALUES(?,?,?,clock_timestamp()+? * interval '1 second')
                ON CONFLICT (canonical_instrument_id) DO UPDATE SET receipt_ns=excluded.receipt_ns,
                    exchange_floor_ns=excluded.exchange_floor_ns,valid_until=excluded.valid_until
                WHERE (excluded.receipt_ns>=prior.receipt_ns AND (prior.exchange_floor_ns IS NULL OR
                       excluded.exchange_floor_ns>=prior.exchange_floor_ns))
                """,java.util.UUID.fromString(quote.canonicalInstrumentId()),nanos(quote.lastUpdated()),
                nanos(quote.evidence().exchangeFloor()),QUOTE_TTL.toSeconds())==1;
    }

    @SuppressWarnings("unchecked")
    private Result write(JdbcTemplate jdbc,QuoteSnapshot input,QuoteOrder.Gap gap) {
        long token=input.instrumentToken();
        var binding=mapping==null ? null : QuoteRecovery.qualify(mapping,input);
        if (binding!=null && binding.refusal()!=null) return new Result(binding.refusal());
        Long activation=binding==null ? null : binding.binding().activation();
        UUID id=binding==null ? null : binding.binding().canonical();
        var shape=id==null ? Capability.DERIVATIVE : QuoteRecovery.capability(jdbc,id);
        if (shape==Capability.UNKNOWN) return new Result(Outcome.CAPABILITY_UNKNOWN);
        if (id!=null && QuoteRecovery.invalid(input,shape)) return new Result(Outcome.INVALID);
        Head old=null;
        QuoteSnapshot prior;
        if (jdbc==null) prior=l1QuoteCache.get(token);
        else {
            // Serialize even the first update of a token. The lock is transaction-local.
            jdbc.execute("SET LOCAL synchronous_commit = on");
            jdbc.query("SELECT pg_advisory_xact_lock(?)",rs->{rs.next();return true;},token);
            old=head(jdbc,token);
            prior=old==null?null:decode(old,token);
        }
        boolean rotate=jdbc!=null && (old==null || old.generation()!=gateway.generation());
        boolean rebind=activation!=null && old!=null && !activation.equals(old.activation());
        var previous=prior==null || prior.evidence()==null ? null : prior.evidence().delivery();
        var incoming=input.evidence()==null ? null : input.evidence().delivery();
        if (incoming!=null && incoming.equals(previous)) {
            return new Result(QuoteRecovery.exact(input,prior)?Outcome.DUPLICATE:Outcome.IDENTITY_CONFLICT);
        }
        if (prior!=null && input.lastUpdated().isBefore(prior.lastUpdated())) return new Result(Outcome.STALE);
        boolean sourceChange=id!=null && previous!=null && !incoming.generation().equals(previous.generation());
        if (sourceChange && !incoming.generation().equals(com.marketdata.observation.Delivery.generationInProcess()))
            return new Result(Outcome.IDENTITY_CONFLICT);
        var pending=id==null ? null : QuoteRecovery.pending(jdbc,id);
        // gateway_execution is committed before admission, even if a crash prevents
        // V57 recording. An expired or evicted head is not evidence of a clean start.
        boolean successor=id!=null && rotate && (old!=null || gateway.generation()>1);
        if (gap!=null && !gap.repairs(input,shape,id!=null)
                || pending!=null && (!shape.complete(input) || !pending.allows(input))
                || (sourceChange || successor) && !shape.complete(input))
            return new Result(Outcome.UNRESOLVED_PREDECESSOR);
        if (rebind || sourceChange) {
            if (!input.lastUpdated().isAfter(prior.lastUpdated())) return new Result(Outcome.STALE);
            if (input.canonicalInstrumentId().equals(prior.canonicalInstrumentId()) && prior.evidence()!=null
                    && event(prior.evidence()).compareTo(event(input.evidence()))>0)
                return new Result(Outcome.STALE);
            prior=null;
        }
        if (prior!=null && !(rotate?eligibleSuccessor(input,prior):isStrictlyNewer(input,prior)))
            return new Result(Outcome.STALE);
        var selected=prior==null || rotate || gap!=null && gap.history() || pending!=null ? input : input.advance(prior);
        // A prior canonical key can also outlive its raw token. Only one
        // currently qualified token may legitimately take over this alias.
        boolean moved=id!=null && old==null && Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS(SELECT FROM kite_quote_clock WHERE canonical_instrument_id=? AND valid_until>clock_timestamp())
                """,Boolean.class,id));
        if (moved && (!shape.complete(input) || jdbc.queryForObject("""
                SELECT count(*) FROM kite_activation_binding WHERE activation=? AND canonical_instrument_id=?
                """,Integer.class,activation,id)!=1)) return new Result(Outcome.UNRESOLVED_PREDECESSOR);
        if (activation!=null && !advanceClock(jdbc,selected)) return new Result(Outcome.STALE);
        byte[] data=((RedisSerializer<Object>)redisTemplate.getValueSerializer()).serialize(selected);
        if (data==null) throw new IllegalStateException("No serialized value");
        Head proof=jdbc==null ? null : new Head(gateway.generation(),
                jdbc.queryForObject("SELECT nextval('gateway_quote_revision')",Long.class),data,activation);
        if (proof!=null) {
            if (!decode(proof,token).equals(selected)) throw new IllegalStateException("Lossy quote codec");
            gateway.requireLiveWork();
        }
        if (!command(selected,data,proof,rebind || sourceChange || moved?"2":rotate?"1":"0",false)) {
            if (jdbc!=null) throw new IllegalStateException("Quote destination did not confirm selection");
            return new Result(Outcome.STALE);
        }
        if (jdbc!=null) {
            int inserted=jdbc.update("""
                    INSERT INTO gateway_quote_head(instrument_token,generation,revision,payload,valid_until)
                    VALUES(?,?,?,?,clock_timestamp()+? * interval '1 second')
                    ON CONFLICT (instrument_token) DO UPDATE SET generation=excluded.generation,
                        revision=excluded.revision,payload=excluded.payload,valid_until=excluded.valid_until
                    WHERE gateway_quote_head.revision<excluded.revision
                    """,token,proof.generation(),proof.revision(),data,QUOTE_TTL.toSeconds());
            if (inserted!=1) throw new IllegalStateException("Conflicting cache receipt");
            if (activation!=null && jdbc.update("""
                    UPDATE gateway_quote_head SET kite_activation=? WHERE instrument_token=? AND revision=?
                    """,activation,token,proof.revision())!=1)
                throw new IllegalStateException("Conflicting activation receipt");
        }
        if (pending!=null) QuoteRecovery.repaired(jdbc,id,proof.revision(),pending);
        return new Result(selected,Outcome.COMMITTED);
    }

    private boolean command(QuoteSnapshot value,byte[] data,Head proof,String rotation,boolean read) {
        String key=redisKeyFor(value);
        String alias=REDIS_KEY_PREFIX+REDIS_TOKEN_NAMESPACE+value.instrumentToken();
        var args=new ArrayList<byte[]>();
        for (String name : key.equals(alias) || (proof==null &&
                (value.evidence()==null || value.evidence().delivery()==null)) ? List.of(key) : List.of(key,alias)) {
            args.add(stringSerializer.serialize(name+TS_SUFFIX));
            args.add(stringSerializer.serialize(name));
        }
        int keys=args.size();
        args.add(stringSerializer.serialize(value.lastUpdated().toEpochMilli()+"."
                +String.format(java.util.Locale.ROOT,"%06d",value.lastUpdated().getNano()%1_000_000)+suffix(value)));
        args.add(data);
        if (!read) args.add(stringSerializer.serialize(String.valueOf(QUOTE_TTL.toSeconds())));
        if (proof!=null) {
            args.add(stringSerializer.serialize(proof.coordinate()));
            if (!read) args.add(stringSerializer.serialize(rotation));
        }
        try (var interval=PathTiming.start(CACHE_COMMAND)) {
            Long result=redisTemplate.execute((RedisCallback<Long>) connection ->
                    connection.scriptingCommands().eval(read?MATCH_SCRIPT:CAS_SCRIPT,ReturnType.INTEGER,
                            keys,args.toArray(byte[][]::new)));
            if (result==null) throw new IllegalStateException("Unknown Redis command result");
            return result==1L;
        }
    }

    /** A composite read must keep the same owner lock and database transaction throughout. */
    public Optional<QuoteSnapshot> getPinnedQuote(JdbcTemplate jdbc,long token) {
        gateway.lockCurrentOwner();
        return eligible(jdbc,token);
    }

    private Optional<QuoteSnapshot> eligible(JdbcTemplate jdbc,long token) {
        if (!order().readable(token)) return Optional.empty();
        Head proof=head(jdbc,token);
        if (proof==null || proof.generation()!=gateway.generation()) return Optional.empty();
        var quote=decode(proof,token);
        if (mapping!=null) {
            var decision=QuoteRecovery.qualify(mapping,quote);
            if (decision.refusal()!=null || proof.activation()==null
                    || !proof.activation().equals(decision.binding().activation())
                    || QuoteRecovery.pending(jdbc,decision.binding().canonical())!=null) return Optional.empty();
        }
        if (!quote.available() || !command(quote,proof.payload(),proof,null,true)) return Optional.empty();
        return Optional.of(quote);
    }

    private String redisKeyFor(QuoteSnapshot snapshot) {
        if (snapshot.canonicalInstrumentId() != null) {
            return REDIS_KEY_PREFIX + snapshot.canonicalInstrumentId();
        }
        return REDIS_KEY_PREFIX + REDIS_TOKEN_NAMESPACE + snapshot.instrumentToken();
    }

    /** Require verified routing context for authority. The legacy token lookup is last-known evidence. */
    public Optional<QuoteSnapshot> getBoundQuote(com.marketdata.observation.MarketObservation.Scope scope) {
        if (scope.role() != com.marketdata.observation.MarketObservation.Role.LIVE) return Optional.empty();
        return getLatestQuote(scope.securityId()).filter(q -> {
            var e = q.evidence();
            return q.instrumentToken() == scope.securityId() && q.lastUpdated() != null
                    && e != null && e.delivery() != null && scope.provider().equals(e.delivery().provider())
                    && scope.generation().equals(e.delivery().generation()) && scope.master().equals(e.masterVersion())
                    && scope.venue().equals(e.venue()) && scope.segment().equals(e.segment())
                    && scope.canonical().toString().equals(q.canonicalInstrumentId())
                    && scope.session().equals(q.lastUpdated().atZone(
                            com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID).toLocalDate());
        });
    }

    public Optional<QuoteSnapshot> getLatestQuote(long instrumentToken) {
        if (gateway!=null) {
            if (!gateway.acceptsLiveWork()) return Optional.empty();
            try {
                var result=gateway.withQuotePin(jdbc->eligible(jdbc,instrumentToken));
                result.ifPresent(q->l1QuoteCache.put(instrumentToken,q));
                return result;
            } catch (RuntimeException failure) {
                unavailable(failure);
                return Optional.empty();
            }
        }
        if (!order().readable(instrumentToken)) return Optional.empty();
        if (!l1QuoteCache.containsKey(instrumentToken)) loadCold(instrumentToken, false);
        return Optional.ofNullable(l1QuoteCache.get(instrumentToken)).filter(QuoteSnapshot::available);
    }

    // Only a confirmed miss permits a fresh binding. An outage can hide a newer
    // durable winner or an exchange floor preserved across clockless updates.
    private boolean loadCold(long token, boolean admitting) {
        try {
            String key = REDIS_KEY_PREFIX + REDIS_TOKEN_NAMESPACE + token;
            if (Boolean.TRUE.equals(redisTemplate.hasKey(key+":authority"))) return false;
            Object cached = redisTemplate.opsForValue().get(key);
            if (cached == null) return !admitting || Boolean.FALSE.equals(redisTemplate.hasKey(key + TS_SUFFIX));
            if (cached instanceof Map<?, ?> fields)
                cached = QuoteReader.JSON.convertValue(fields, QuoteSnapshot.class);
            if (!(cached instanceof QuoteSnapshot qs) || qs.instrumentToken() != token)
                throw new IllegalStateException("Invalid cached token binding");
            l1QuoteCache.putIfAbsent(token, qs);
            return true;
        } catch (Exception e) {
            metricsFacade.incrementRedisQuoteWriteFailures();
            log.warn("Quote history unavailable for token {} ({})", token, e.getClass().getSimpleName());
            return false;
        }
    }

    private static final class QuoteReader {
        static final com.fasterxml.jackson.databind.ObjectMapper JSON =
                new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules()
                        .disable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    public Map<Long, QuoteSnapshot> getAllL1Quotes() {
        if (gateway!=null) {
            if (!gateway.acceptsLiveWork()) return Map.of();
            try {
                return gateway.withQuotePin(jdbc->{
                    var result=new java.util.HashMap<Long,QuoteSnapshot>();
                    for (long token:l1QuoteCache.keySet())
                        eligible(jdbc,token).ifPresent(q->result.put(token,q));
                    return Map.copyOf(result);
                });
            } catch (RuntimeException failure) {
                unavailable(failure);
                return Map.of();
            }
        }
        return l1QuoteCache.entrySet().stream().filter(e -> order().readable(e.getKey()) && e.getValue().available())
                .collect(java.util.stream.Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
    }
}