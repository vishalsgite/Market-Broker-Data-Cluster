package com.marketdata.dhan;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.dhan.DhanInstrumentMappingSyncService;
import com.marketdata.observation.MarketObservation;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.rustsidecar.nativefeed.NativeWire;
import org.springframework.beans.factory.annotation.*;
import org.springframework.context.annotation.Conditional;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.net.http.HttpClient;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;

/** Java operational receiver. Rust receives no second copy of this feed. */
@Component
@Conditional(DhanAcquisition.class)
public final class DhanGateway implements org.springframework.boot.actuate.health.HealthIndicator {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;
    private final ApplicationProperties.Dhan config;
    private final LiveGatewayOwnership owner;
    private final DhanSettings settings;
    private final DhanInstrumentMappingSyncService master;
    private final CanonicalInstrumentMappingService mappings;
    private final DhanAuthService auth;
    private final DhanStore store;
    private final WebSocketLivenessHealthIndicator liveness;
    private final DhanRest rest;
    private final DhanSpecialists specialists;
    private final AtomicReference<BigDecimal> price = new AtomicReference<>();
    private final java.util.concurrent.ConcurrentMap<String,UUID> sources = new java.util.concurrent.ConcurrentHashMap<>();
    // A move away from a strike and back can reuse the very same socket incarnation.
    private final Map<DhanInstrumentKey,UUID> observedPrices = new java.util.concurrent.ConcurrentHashMap<>();
    // Diagnostic receipt clocks are not exchange clocks or broker acknowledgements.
    // Keep these bounded to active keys and socket IDs, independently of quote selection.
    private record Seen(UUID source, String attempt, String delivery, Instant receipt, long frame, int member) {}
    private record Barrier(UUID source, long frame, int member) {
        boolean covers(Seen price) {
            return source.equals(price.source()) && (frame > price.frame()
                    || (frame == price.frame() && member > price.member()));
        }
    }
    private final Map<DhanInstrumentKey,Seen> priceReceipts = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<String,Barrier> barriers = new java.util.concurrent.ConcurrentHashMap<>();
    private volatile DhanRoster current;
    private volatile Set<DhanInstrumentKey> subscribed = Set.of();
    private DhanWebSocketConnectionManager sockets;
    private volatile boolean closed;
    private volatile boolean receiverFailed;

    // Called under a socket monitor. The roster worker owns retirement and replay.
    public void receiverFailed() {
        receiverFailed = true;
        interrupted();
    }
    private final java.util.concurrent.atomic.AtomicBoolean scheduling = new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicBoolean reload = new java.util.concurrent.atomic.AtomicBoolean();

    public DhanGateway(ApplicationProperties properties, DhanSettings settings, LiveGatewayOwnership owner,
                       DhanInstrumentMappingSyncService master, CanonicalInstrumentMappingService mappings,
                       DhanAuthService auth, DhanStore store, WebSocketLivenessHealthIndicator liveness,
                       @Qualifier("wsHttpClient") HttpClient http,
                       @Value("${marketdata.rust-sidecar.enabled:false}") boolean sidecar) {
        config = properties.provider().dhan();
        if (!config.liveFeedEnabled() || sidecar || properties.provider().angelOne() != null
                && properties.provider().angelOne().liveFeedEnabled()
                || !"wss://api-feed.dhan.co".equals(config.websocketUrl()))
            throw new IllegalStateException("Dhan selection requires explicit JVM v2 feed without another Dhan ingress");
        settings.validate(config.maxWebsocketConnections());
        this.owner = owner;
        this.settings = settings;
        this.master = master;
        this.mappings = mappings;
        this.auth = auth;
        this.store = store;
        this.liveness = liveness;
        this.rest = new DhanRest(http,auth,store,"https://api.dhan.co/v2");
        this.specialists = new DhanSpecialists(http,auth,store,owner);
    }

    @Value("${marketdata.hybrid.enabled:false}")
    private boolean hybrid;
    private volatile UUID snapshotRun;
    private final Map<DhanInstrumentKey,Instant> subscribedSince = new java.util.concurrent.ConcurrentHashMap<>();
    private Clock clock = Clock.systemUTC();
    private Duration initialDelay;
    private Duration maxDelay;
    private int burst;
    private Duration cooldown;
    private int failures;
    private volatile Instant retryAt;
    private volatile String refresh = "AWAITING_MASTER";

    @Autowired
    void retryPolicy(@Value("${marketdata.provider.dhan.pro.retry-initial:PT5S}") Duration initial,
                     @Value("${marketdata.provider.dhan.pro.retry-maximum:PT2M}") Duration maximum,
                     @Value("${marketdata.provider.dhan.pro.retry-burst:5}") int burst,
                     @Value("${marketdata.provider.dhan.pro.retry-cooldown:PT10M}") Duration cooldown) {
        if (initial.compareTo(Duration.ofSeconds(1)) < 0 || maximum.compareTo(initial)<0
                || cooldown.compareTo(maximum)<0 || cooldown.compareTo(Duration.ofDays(1))>0
                || burst<1 || burst>30) throw new IllegalArgumentException("Invalid Dhan master retry policy");
        this.initialDelay = initial;
        this.maxDelay = maximum;
        this.burst = burst;
        this.cooldown = cooldown;
    }

    public synchronized void start(DhanWebSocketConnectionManager manager) {
        sockets = manager;
        refreshMaster();
    }

    @Scheduled(cron="${marketdata.provider.dhan.pro.master-cron:0 10 8 * * *}", zone="Asia/Kolkata")
    void requestMaster() { reload.set(true); }

    private LocalDate today() { return clock.instant().atZone(IST_ZONE_ID).toLocalDate(); }

    private void retire() {
        current = null;
        kiteIndependentLiveness(false);
        rest.stop();
        specialists.stop();
        subscribed = Set.of();
        try {
            // Disconnect fences attempts under the same connection monitor as
            // onBinary. Wait for old callbacks before discarding their prices.
            sockets.clearRoster();
        } finally {
            price.set(null);
            sources.clear();
            receiverFailed = false;
            observedPrices.clear();
            priceReceipts.clear();
            barriers.clear();
            subscribedSince.clear();
        }
    }

    private void failed(RuntimeException failure) {
        boolean invalid = failure instanceof IllegalArgumentException
                || failure instanceof org.springframework.dao.DataIntegrityViolationException;
        if (current == null) interrupted();
        if (invalid) {
            refresh = "CANDIDATE_REJECTED";
            retryAt = null;
        } else {
            var delay = initialDelay.multipliedBy(1L << failures);
            if (delay.compareTo(maxDelay)>0) delay = maxDelay;
            if (++failures >= burst) {
                delay = cooldown;
                failures = 0;
            }
            retryAt = clock.instant().plus(delay);
            refresh = "RETRY_PENDING";
        }
        org.slf4j.LoggerFactory.getLogger(DhanGateway.class).warn(
                "Dhan acquisition {} ({})",refresh,failure.getClass().getSimpleName());
    }

    private void refreshMaster() {
        boolean replacing = false;
        try {
            owner.requireLiveWork();
            store.recover();
            if (auth.dataDenied()) {
                refresh = "ENTITLEMENT_DENIED";
                retryAt = null;
                return;
            }
            if (owner.companion()!=null && !owner.companion().valid(Instant.now()))
                throw new IllegalArgumentException("Dhan authorization expired");
            var credential=auth.current().filter(s -> !s.clientId().isBlank()).orElseThrow(
                    () -> new IllegalStateException("Dhan session unavailable"));
            if (credential.managed() && !auth.claim(settings.requiredSockets(config.maxWebsocketConnections())))
                throw new IllegalStateException("Dhan connection allocation unavailable");
            var day = today();
            if (hybrid && store.mappingActivationBusy()) {
                refresh = "WAITING_FOR_MAPPINGS";
                retryAt = clock.instant().plus(initialDelay);
                return;
            }
            refresh = "PREPARING";
            // A failed download or rolled-back candidate cannot disturb a working session.
            var download = hybrid ? master.download() : null;
            var rows = hybrid ? download.rows() : master.downloadRoster();
            if (hybrid && download.run() == null) throw new IllegalStateException("Missing Dhan master evidence");
            var first=sessions==null ? day : sessions.firstLiveExpiry(day,clock.instant());
            var eligible=rows.stream().filter(e -> e.attributes().expiryDate()==null
                    || !e.attributes().expiryDate().isBefore(first)).toList();
            var roster = store.install(() -> {
                if (hybrid) store.requireRun(download.run(),day,rows.size());
                var candidate = new DhanRoster(settings,day,eligible,mappings::registerMapping);
                candidate.bind(credential);
                candidate.qualify(owner.companion());
                long maxKeys = candidate.plan(null).size() + 2L*candidate.expiries.size()
                        *(1+settings.strikesBelow()+settings.strikesAbove());
                if (maxKeys > (long)config.maxWebsocketConnections()*config.maxTokensPerConnection())
                    throw new IllegalArgumentException("Insufficient Dhan capacity for configured ATM window");
                if (!day.equals(today()) || closed || !auth.permitsData(credential))
                    throw new IllegalStateException("Dhan activation expired");
                return candidate;
            });
            replacing = true;
            owner.requireLiveWork();
            if (current != null) interrupted();
            retire();
            if (!day.equals(today()) || closed || !auth.permitsData(credential))
                throw new IllegalStateException("Dhan activation expired");
            if (credential.managed() && !auth.drained())
                throw new IllegalStateException("Waiting for Dhan transport closure");
            var plan=roster.plan(null);
            roster.requireAuthorized(plan);
            installPlan(plan);
            rest.plan(roster,subscribed);
            owner.requireLiveWork();
            snapshotRun = hybrid ? download.run() : null;
            current = roster;
            if (!auth.permitsData(credential)) throw new IllegalStateException("Dhan session replaced");
            sockets.startConnections();
            specialists.plan(roster);
            refresh = "INSTALLED";
            retryAt = null;
            failures = 0;
        } catch (RuntimeException failure) {
            // A commit with unknown outcome cannot be treated like a confirmed rollback.
            if (replacing || failure instanceof org.springframework.transaction.TransactionException
                    || !canConnect()) retire();
            failed(failure);
        }
    }

    private synchronized void cycle() {
        if (sockets == null || closed) return;
        if (current != null && (receiverFailed || !store.ready())) {
            interrupted();
            refresh = "CUSTODY_PENDING";
            retryAt = clock.instant().plus(initialDelay);
            retire();
        }
        // Sealed frames are owed to their original roster even while an old
        // socket is still charged. This makes no broker request and restores
        // neither credentials, subscription authority nor quote freshness.
        if (current == null && !store.ready() && owner.acceptsLiveWork()
                && (retryAt == null || !clock.instant().isBefore(retryAt))) {
            store.recover();
        }
        if (auth.dataDenied()) {
            refresh = "ENTITLEMENT_DENIED";
            retryAt = null;
            if (current != null) {
                interrupted();
                retire();
            }
            return;
        }
        if (current!=null && sessions!=null && current.day.equals(today())
                && current.all.values().stream().anyMatch(b->current.day.equals(b.instrument().expiryDate()))
                && sessions.firstLiveExpiry(current.day,clock.instant()).isAfter(current.day)) {
            interrupted();
            retire();
            retryAt=null;
            reload.set(true);
        }
        var session=auth.current();
        if (current!=null && session.filter(current::accepts).isEmpty()) {
            interrupted();
            retire();
            retryAt=null;
            reload.set(true);
        }
        if (!owner.acceptsLiveWork() || session.isEmpty()) {
            if (current != null) {
                interrupted();
                retire();
                retryAt = clock.instant().plus(initialDelay);
            }
            refresh = "AUTHORITY_UNAVAILABLE";
            return;
        }
        if (current==null && config.managed() && !auth.drained()) {
            if ("AUTHORITY_UNAVAILABLE".equals(refresh)) reload.set(true);
            refresh="TRANSPORT_CLOSURE_PENDING";
            return;
        }
        if (current==null && "AUTHORITY_UNAVAILABLE".equals(refresh)) {
            retryAt=null;
            reload.set(true);
        }
        if (current!=null && !current.permitted()) {
            interrupted();
            retire();
            refresh="AUTHORIZATION_EXPIRED";
            return;
        }
        if (current != null && !current.day.equals(today())) {
            interrupted();
            retire();
            refresh = "AWAITING_MASTER";
        }
        // A queued cron signal cannot punch through an outage cooldown.
        if (retryAt == null || !clock.instant().isBefore(retryAt)) {
            if (reload.getAndSet(false) || retryAt != null) refreshMaster();
        }
        reconcile();
    }

    @Override public org.springframework.boot.actuate.health.Health health() {
        var health = "INSTALLED".equals(refresh) && connected()
                ? org.springframework.boot.actuate.health.Health.up() : org.springframework.boot.actuate.health.Health.down();
        if (sockets != null) {
            var waiting = sockets.recoveryWaits();
            if (!waiting.isEmpty()) health.withDetail("transportWaits", waiting);
        }
        var held = specialists.recoveryWaits();
        if (!held.isEmpty()) health.withDetail("specialistClosurePending",held);
        var due = retryAt;
        if (due != null) health.withDetail("nextAttempt",due.toString());
        var grant=owner.companion();
        if (grant!=null && grant.digest()!=null)
            health.withDetail("restrictedCompanion",grant.approved() ? "APPROVED" : "EXPIRED");
        if (auth.dataDenied()) {
            health.withDetail("entitlement","DENIED");
            if (auth.dataDenialReason()==902) health.withDetail("httpError","DH-902");
            else if (auth.dataDenialReason()==806) health.withDetail("disconnectReason",806);
            else health.withDetail("denialLedger","UNAVAILABLE");
        }
        return health.withDetail("custody",store.ready() ? "AVAILABLE" : "UNRESOLVED")
                .withDetail("pendingReceipts",store.pendingReceipts())
                .withDetail("recoveredReceipts",store.recoveredReceipts())
                .withDetail("master",refresh).withDetail("rosterActive",canConnect()).build();
    }

    private void installPlan(Set<DhanInstrumentKey> next) {
        if (next.size() > config.maxWebsocketConnections() * config.maxTokensPerConnection())
            throw new IllegalArgumentException("Dhan roster exceeds configured capacity");
        var remove = new LinkedHashSet<>(subscribed);
        remove.removeAll(next);
        try {
            sockets.unsubscribe(remove);
            remove.forEach(observedPrices::remove);
            remove.forEach(priceReceipts::remove);
            if (hybrid) {
                remove.forEach(subscribedSince::remove);
                var now = clock.instant();
                next.forEach(key -> subscribedSince.putIfAbsent(key,now));
            }
            subscribed = Set.copyOf(next);
            sockets.subscribe(next);
        } catch (RuntimeException failed) {
            // A failed send leaves the provider's subscription set unknown.
            interrupted();
            retire();
            throw new IllegalStateException("Dhan subscription replacement unconfirmed",failed);
        }
    }

    public void requireSubscription(Collection<DhanInstrumentKey> keys) {
        var grant=owner.companion();
        if (grant==null || grant.digest()==null) return;
        owner.requireLiveWork();
        if (!grant.approved() || !subscribed.containsAll(keys))
            throw new IllegalStateException("Dhan subscription outside approved roster");
    }
    public boolean authorized(DhanAuthService.Session session) {
        var roster=current;
        return roster!=null && roster.accepts(session) && canConnect() && current==roster;
    }

    public boolean canConnect() {
        var roster = current;
        return !closed && !receiverFailed && !auth.dataDenied() && roster != null && roster.day.equals(today()) && store.ready() && roster.permitted()
                && owner.acceptsLiveWork() && auth.current().filter(roster::accepts).isPresent();
    }

    @Scheduled(fixedDelayString="${marketdata.provider.dhan.pro.selection-delay-ms:1000}")
    void tick() {
        // Keep network and roster work off the shared scheduler running the authority check.
        if (!scheduling.compareAndSet(false,true)) return;
        Thread.ofVirtual().name("dhan-roster").start(() -> {
            try {
                cycle();
            } catch (RuntimeException failure) {
                synchronized (this) {
                    if (current == null) failed(failure);
                    else {
                        interrupted();
                        org.slf4j.LoggerFactory.getLogger(DhanGateway.class).warn(
                                "Dhan reconciliation unavailable ({})",failure.getClass().getSimpleName());
                    }
                }
            } finally { scheduling.set(false); }
        });
    }

    synchronized void reconcile() {
        if (current == null) return;
        if (!canConnect()) {
            interrupted();
            retire();
            failed(new IllegalStateException("Dhan authority changed"));
            return;
        }
        sockets.resumeDeferred();
        if (!connected()) kiteIndependentLiveness(false);
        BigDecimal latest = price.get();
        if (latest != null && settings.options()) {
            var next = current.plan(latest);
            current.requireAuthorized(next);
            if (!next.equals(subscribed)) {
                installPlan(next);
                rest.snapshots(current,subscribed);
            }
        }
        specialists.reconnect();
        rest.poll(current);
    }

    private boolean connected() {
        if (!canConnect() || subscribed.isEmpty()) return false;
        return sockets.getConnections().stream().allMatch(c -> sockets.allocatedInstruments(c.getConnectionId()).isEmpty()
                || c.getState()==ConnectionState.CONNECTED);
    }

    private void kiteIndependentLiveness(boolean connected) {
        if (!hybrid) liveness.updateConnectionState(connected);
    }

    public void transportInterrupted() {
        kiteIndependentLiveness(false);
        owner.dhanTransportInterrupted();
    }

    public void interrupted() {
        kiteIndependentLiveness(false);
        if (auth.dataDenied() && store.ready() && owner.acceptsLiveWork()) owner.dhanTransportInterrupted();
        else owner.coverageLost();
    }

    public void receive(String connection, UUID source, long frame, Instant receipt, long monotonic, byte[] raw) {
        var roster = current;
        if (roster == null || !canConnect() || !roster.day.equals(receipt.atZone(IST_ZONE_ID).toLocalDate())) {
            interrupted();
            throw new IllegalStateException("No active Dhan roster");
        }
        if (!hybrid) liveness.recordPacketReceived();
        kiteIndependentLiveness(connected());
        int index = 0;
        var buffer = ByteBuffer.wrap(raw).order(ByteOrder.LITTLE_ENDIAN);
        String socketId = connection.substring(0,connection.lastIndexOf('/'));
        var assigned = sockets.allocatedInstruments(com.marketdata.connectivity.model.ConnectionIdentifier.of(socketId));
        sources.put(socketId,source);
        String digest = NativeWire.digest(connection.getBytes(StandardCharsets.UTF_8));
        var samples=new ArrayList<DhanStore.Sample>();
        if (!buffer.hasRemaining()) {
            interrupted();
            samples.add(new DhanStore.Sample(source+"/"+frame+"/empty",source,receipt,"QUARANTINE",null,
                    Map.of("connection",digest),raw,List.of()));
        }
        while (buffer.hasRemaining()) {
            int offset = buffer.position();
            int size = buffer.remaining() < 8 ? 0 : Short.toUnsignedInt(buffer.getShort(offset+1));
            byte[] member = new byte[size < 8 || size > buffer.remaining() ? buffer.remaining() : size];
            buffer.get(member);
            int ordinal = index++;
            try {
                var key = new DhanInstrumentKey(DhanExchangeSegment.fromCode(Byte.toUnsignedInt(member[3])).orElseThrow(),
                        Integer.toUnsignedLong(buffer.getInt(offset+4)));
                var binding = subscribed.contains(key) && assigned.contains(key) ? roster.all.get(key) : null;
                int code = Byte.toUnsignedInt(member[0]);
                if (code == 7 || code == 50) {
                    if (size != member.length || size != (code==7 ? 8 : 10))
                        throw new IllegalArgumentException("Invalid Dhan control");
                    var metadata = new LinkedHashMap<String,Object>();
                    metadata.put("code",code);
                    metadata.put("connection",digest);
                    if (code==50) metadata.put("reason", Short.toUnsignedInt(buffer.getShort(offset+8)));
                    samples.add(new DhanStore.Sample(source+"/"+frame+"/"+ordinal,source,
                            receipt,code==7?"STATUS":"DISCONNECT",null,metadata,member,List.of()));
                    continue;
                }
                if (binding == null) throw new IllegalArgumentException("Unmapped Dhan packet");
                var capture = new NativeWire.Capture("DHAN",source,frame,digest,roster.day.toString(),roster.master,
                        binding.version(),receipt.getEpochSecond(),receipt.getNano(),monotonic,
                        3,settings.topic(),roster.master.toString());
                var packet = NativeWire.decodeDhan(capture,ordinal,member,binding.canonical());
                if (packet.kind().equals("DEPTH") && !settings.standaloneDepth())
                    throw new IllegalArgumentException("Standalone Dhan depth disabled");
                if (key.segment() == DhanExchangeSegment.IDX_I && Set.of("FULL","DEPTH").contains(packet.kind()))
                    throw new IllegalArgumentException("Index book not supported");
                if (!Set.of("OBSERVED","DEPTH_WIDTH").contains(packet.quality()))
                    throw new IllegalArgumentException("Unqualified Dhan packet");
                var observations = packet.dhanLive(binding.instrument().exchange(),key.segment().wireName(),receipt);
                var sample = new DhanStore.Sample(packet.delivery(),source,receipt,packet.kind(),
                        binding,packet,member,observations);
                samples.add(sample);
            } catch (RuntimeException invalid) {
                interrupted();
                samples.add(new DhanStore.Sample(source+"/"+frame+"/"+ordinal+"/rejected",
                        source,receipt,"QUARANTINE",null,Map.of("connection",digest,
                        "failure",invalid.getClass().getSimpleName()),member,List.of()));
            }
        }
        // One forced receipt and one transaction for the whole frame. Infrastructure
        // failure must never be reclassified as a decoder rejection.
        if (!store.save(roster,samples) || current!=roster || !canConnect()) return;
        int member=0;
        for (var sample:samples) {
            if ("QUARANTINE".equals(sample.product())) barriers.put(socketId,new Barrier(source,frame,member));
            for (var observation:sample.observations()) {
                if (observation.fields().get(MarketObservation.Field.PRICE) instanceof MarketObservation.Scalar value) {
                    observedPrices.put(sample.binding().key(),source);
                    priceReceipts.put(sample.binding().key(),new Seen(source,digest,sample.id(),receipt,frame,member));
                    if (sample.binding().equals(roster.spot()) && value.number().signum()>0) price.set(value.number());
                }
            }
            member++;
        }
    }

    public record Allocation(String connection, long attempt, ConnectionState state) {}
    public record InstrumentStatus(String segment, long securityId, UUID canonical, Long mappingVersion,
                                   String requestedMode, boolean desired, List<Allocation> allocations,
                                   String status, UUID source, String delivery, Instant receipt, Long ageMillis) {}
    public record OrdinaryReport(String provider, UUID master, long gatewayGeneration, Instant sampledAt,
                                 long maxAgeMillis, boolean analyticsEligible, List<InstrumentStatus> instruments) {}

    /** Inspect local ordinary feed coverage only. A successful send is not proof of broker acceptance. */
    synchronized Optional<OrdinaryReport> ordinary(long maxAgeMillis) {
        if (maxAgeMillis <= 0) throw new IllegalArgumentException("Positive receipt age required");
        var roster=installed();
        if (roster==null || sockets==null) return Optional.empty();
        var assigned=new HashMap<DhanInstrumentKey,List<Allocation>>();
        var seen=new HashMap<DhanInstrumentKey,Seen>();
        var withheld=new HashSet<DhanInstrumentKey>();
        for (var socket:sockets.getConnections()) {
            synchronized (socket) {
                var id=socket.getConnectionId();
                var allocation=new Allocation(id.value(),socket.dhanAttempt(),socket.getState());
                var attempt=NativeWire.digest((id.value()+"/"+allocation.attempt()).getBytes(StandardCharsets.UTF_8));
                var barrier=barriers.get(id.value());
                for (var key:sockets.allocatedInstruments(id)) {
                    assigned.computeIfAbsent(key,k -> new ArrayList<>()).add(allocation);
                    var price=priceReceipts.get(key);
                    if (price!=null && attempt.equals(price.attempt())
                            && price.source().equals(sources.get(id.value()))) {
                        seen.put(key,price);
                        if (barrier!=null && barrier.covers(price)) withheld.add(key);
                    }
                }
            }
        }
        var now=clock.instant();
        var keys=new TreeSet<>(Comparator.comparingLong(DhanInstrumentKey::compositeToken));
        keys.addAll(subscribed);
        keys.addAll(assigned.keySet());
        var result=new ArrayList<InstrumentStatus>();
        for (var key:keys) {
            boolean desired=subscribed.contains(key);
            var binding=desired ? roster.all.get(key) : null;
            var connections=assigned.getOrDefault(key,List.of());
            var price=desired && connections.size()==1 ? seen.get(key) : null;
            var age=price==null ? null : Duration.between(price.receipt(),now);
            String status;
            if (!desired) status="EXTRA";
            else if (binding==null) status="MISSING_MAPPING";
            else if (connections.isEmpty()) status="MISSING_ALLOCATION";
            else if (connections.size()>1) status="DUPLICATE_ALLOCATION";
            else if (connections.getFirst().state()!=ConnectionState.CONNECTED) status="DISCONNECTED";
            else if (price==null) status="MISSING_PRICE";
            else if (withheld.contains(key)) status="QUARANTINE_BARRIER";
            else if (age.isNegative()) status="CLOCK_UNAVAILABLE";
            else if (age.toMillis()>=maxAgeMillis) status="STALE";
            else status="OBSERVED";
            String mode=key.segment()==DhanExchangeSegment.IDX_I ? "TICKER" : config.subscriptionMode();
            result.add(new InstrumentStatus(key.segment().wireName(),key.securityId(),
                    binding==null ? null : binding.canonical(),binding==null ? null : binding.version(),
                    desired ? mode : null,desired,List.copyOf(connections),status,
                    price==null ? null : price.source(),price==null ? null : price.delivery(),
                    price==null ? null : price.receipt(),age==null || age.isNegative() ? null : age.toMillis()));
        }
        return installed()==roster ? Optional.of(new OrdinaryReport("DHAN",roster.master,owner.generation(),
                now,maxAgeMillis,false,List.copyOf(result))) : Optional.empty();
    }

    /** Latest received price packet, preserving current absence and original LTT. No trade inference. */
    public Optional<com.fasterxml.jackson.databind.JsonNode> quote(DhanInstrumentKey key) {
        var roster = current;
        if (roster == null || !canConnect() || !subscribed.contains(key)) return Optional.empty();
        var binding = roster.all.get(key);
        if (binding == null) return Optional.empty();
        for (var socket : sockets.getConnections()) {
            synchronized (socket) {
                var id = socket.getConnectionId();
                if (!sockets.allocatedInstruments(id).contains(key)
                        || socket.getState() != com.marketdata.connectivity.model.ConnectionState.CONNECTED) continue;
                var source = sources.get(id.value());
                if (source == null || !source.equals(observedPrices.get(key))) return Optional.empty();
                String attempt = NativeWire.digest((id.value()+"/"+socket.dhanAttempt()).getBytes(StandardCharsets.UTF_8));
                var result=store.quote(roster,binding,source,attempt);
                return current==roster && canConnect() ? result : Optional.empty();
            }
        }
        return Optional.empty();
    }

    public record Book(UUID connection, int capacity,
                       Optional<com.fasterxml.jackson.databind.JsonNode> bid,
                       Optional<com.fasterxml.jackson.databind.JsonNode> ask) {}

    public Optional<Book> depth(DhanInstrumentKey key) {
        if (!canConnect() || !subscribed.contains(key)) return Optional.empty();
        return specialists.book(key,Instant.now());
    }

    public void refreshSnapshots() { rest.requestRefresh(); }

    @jakarta.annotation.PreDestroy
    void stop() {
        closed = true;
        kiteIndependentLiveness(false);
        rest.stop();
        specialists.stop();
    }

    record Subscription(UUID roster, UUID run, UUID source, String connection, Instant since) {}

    DhanRoster installed() { return canConnect() ? current : null; }

    // Capture authority without holding a database lock across a socket callback.
    Subscription subscription(DhanRoster roster, DhanInstrumentKey key) {
        if (!hybrid || roster == null || installed()!=roster || !subscribed.contains(key)) return null;
        for (var socket : sockets.getConnections()) {
            synchronized (socket) {
                var id = socket.getConnectionId();
                if (!sockets.allocatedInstruments(id).contains(key)
                        || socket.getState()!=ConnectionState.CONNECTED || socket.getSocket()==null) continue;
                var source = sources.get(id.value());
                var since = subscribedSince.get(key);
                if (since==null || source==null || !source.equals(observedPrices.get(key))) return null;
                var digest = NativeWire.digest((id.value()+"/"+socket.dhanAttempt()).getBytes(StandardCharsets.UTF_8));
                return installed()==roster ? new Subscription(roster.master,snapshotRun,source,digest,since) : null;
            }
        }
        return null;
    }
}
