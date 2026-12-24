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
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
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
@ConditionalOnProperty(name="marketdata.provider.live-selection", havingValue="DHAN")
public final class DhanGateway {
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
    private volatile DhanRoster current;
    private volatile Set<DhanInstrumentKey> subscribed = Set.of();
    private DhanWebSocketConnectionManager sockets;
    private volatile boolean closed;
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
            throw new IllegalStateException("Dhan selection requires explicit exclusive v2 live feed");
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

    public synchronized void start(DhanWebSocketConnectionManager manager) {
        sockets = manager;
        install();
    }

    @Scheduled(cron="${marketdata.provider.dhan.pro.master-cron:0 10 8 * * *}", zone="Asia/Kolkata")
    void requestMaster() { reload.set(true); }

    private synchronized void install() {
        if (sockets == null || closed) return;
        owner.requireLiveWork();
        if (!auth.hasUsableCredentials()) throw new IllegalStateException("Dhan session unavailable");
        liveness.updateConnectionState(false);
        current = null;
        rest.stop();
        specialists.stop();
        sockets.clearRoster();
        subscribed = Set.of();
        price.set(null);
        sources.clear();
        observedPrices.clear();
        var roster = new DhanRoster(settings,LocalDate.now(IST_ZONE_ID),master.downloadRoster(),
                request -> owner.withQuotePin(db -> mappings.registerMapping(request)));
        owner.requireLiveWork();
        var initial = roster.plan(null);
        long maxKeys = initial.size() + 2L*roster.expiries.size()*(1+settings.strikesBelow()+settings.strikesAbove());
        if (maxKeys > (long) config.maxWebsocketConnections()*config.maxTokensPerConnection())
            throw new IllegalArgumentException("Insufficient Dhan capacity for configured ATM window");
        installPlan(initial);
        store.save(roster,List.of(new DhanStore.Sample(roster.master+"/roster",roster.master,Instant.now(),
                "ROSTER",null,roster.all.values(),null,List.of())));
        rest.plan(roster,subscribed);
        current = roster;
        sockets.startConnections();
        specialists.plan(roster);
    }

    private void installPlan(Set<DhanInstrumentKey> next) {
        if (next.size() > config.maxWebsocketConnections() * config.maxTokensPerConnection())
            throw new IllegalArgumentException("Dhan roster exceeds configured capacity");
        var remove = new LinkedHashSet<>(subscribed);
        remove.removeAll(next);
        try {
            sockets.unsubscribe(remove);
            remove.forEach(observedPrices::remove);
            subscribed = Set.copyOf(next);
            sockets.subscribe(next);
        } catch (RuntimeException failed) {
            interrupted();
            // Discard ambiguous provider-side allocations before retrying from the master.
            current = null;
            rest.stop();
            specialists.stop();
            sockets.clearRoster();
            throw failed;
        }
    }

    public boolean canConnect() {
        var roster = current;
        return !closed && roster != null && roster.day.equals(LocalDate.now(IST_ZONE_ID))
                && owner.acceptsLiveWork() && auth.hasUsableCredentials();
    }

    @Scheduled(fixedDelayString="${marketdata.provider.dhan.pro.selection-delay-ms:1000}")
    void tick() {
        // Keep network and roster work off the shared scheduler running the authority check.
        if (!scheduling.compareAndSet(false,true)) return;
        Thread.ofVirtual().name("dhan-roster").start(() -> {
            try {
                if (reload.getAndSet(false)) install();
                reconcile();
            } catch (RuntimeException failure) {
                interrupted();
                org.slf4j.LoggerFactory.getLogger(DhanGateway.class).error(
                        "Dhan roster reconciliation unavailable ({})",failure.getClass().getSimpleName());
            } finally { scheduling.set(false); }
        });
    }

    synchronized void reconcile() {
        if (current == null) return;
        if (!canConnect()) {
            rest.stop();
            specialists.stop();
            sockets.clearRoster();
            current = null;
            interrupted();
            return;
        }
        if (!connected()) liveness.updateConnectionState(false);
        BigDecimal latest = price.get();
        if (latest != null && settings.options()) {
            var next = current.plan(latest);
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

    public void interrupted() {
        liveness.updateConnectionState(false);
        owner.coverageLost();
    }

    public void receive(String connection, UUID source, long frame, Instant receipt, long monotonic, byte[] raw) {
        var roster = current;
        if (roster == null || !canConnect() || !roster.day.equals(receipt.atZone(IST_ZONE_ID).toLocalDate())) {
            interrupted();
            throw new IllegalStateException("No active Dhan roster");
        }
        liveness.recordPacketReceived();
        liveness.updateConnectionState(connected());
        int index = 0;
        var buffer = ByteBuffer.wrap(raw).order(ByteOrder.LITTLE_ENDIAN);
        String socketId = connection.substring(0,connection.lastIndexOf('/'));
        var assigned = sockets.allocatedInstruments(com.marketdata.connectivity.model.ConnectionIdentifier.of(socketId));
        sources.put(socketId,source);
        String digest = NativeWire.digest(connection.getBytes(StandardCharsets.UTF_8));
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
                    store.save(roster,List.of(new DhanStore.Sample(source+"/"+frame+"/"+ordinal,source,
                            receipt,code==7?"STATUS":"DISCONNECT",null,metadata,member,List.of())));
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
                if (!"OBSERVED".equals(packet.quality()))
                    throw new IllegalArgumentException("Unqualified Dhan packet");
                var observations = packet.dhanLive(binding.instrument().exchange(),key.segment().wireName(),receipt);
                var sample = new DhanStore.Sample(packet.delivery(),source,receipt,packet.kind(),
                        binding,packet,member,observations);
                store.save(roster,List.of(sample));
                for (var observation : observations) {
                    if (observation.fields().get(MarketObservation.Field.PRICE) instanceof MarketObservation.Scalar value) {
                        observedPrices.put(key,source);
                        if (binding.equals(roster.spot()) && value.number().signum() > 0) price.set(value.number());
                    }
                }
            } catch (RuntimeException invalid) {
                interrupted();
                store.save(roster,List.of(new DhanStore.Sample(source+"/"+frame+"/"+ordinal+"/rejected",
                        source,receipt,"QUARANTINE",null,Map.of("connection",digest,
                        "failure",invalid.getClass().getSimpleName()),member,List.of())));
            }
        }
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
                return store.quote(roster,binding,source,attempt);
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
        liveness.updateConnectionState(false);
        rest.stop();
        specialists.stop();
    }
}
