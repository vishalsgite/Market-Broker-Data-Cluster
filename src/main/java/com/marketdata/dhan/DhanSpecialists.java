package com.marketdata.dhan;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.net.*;
import java.net.http.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletionStage;
import static com.marketdata.connectivity.dhan.DhanExchangeSegment.*;
import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;

/** Independent Dhan channels. A new listener owns the whole book incarnation after reconnect. */
final class DhanSpecialists {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(DhanSpecialists.class);
    private final HttpClient http;
    private final DhanAuthService auth;
    private final DhanStore store;
    private final LiveGatewayOwnership owner;
    private final List<Channel> channels = new ArrayList<>();
    private DhanRoster roster;
    // Retired channels can outlive a plan. Never reuse a slot on a local
    // failure alone, even when other channels have spare capacity.
    private final Map<UUID,Integer> waiting = new java.util.concurrent.ConcurrentHashMap<>();
    Map<UUID,Integer> recoveryWaits() { return Map.copyOf(waiting); }

    DhanSpecialists(HttpClient http, DhanAuthService auth, DhanStore store, LiveGatewayOwnership owner) {
        this.http = http;
        this.auth = auth;
        this.store = store;
        this.owner = owner;
    }

    synchronized void plan(DhanRoster roster) {
        stop();
        this.roster = roster;
        group(roster.config.depth200(),200,1);
        group(roster.config.depth20(),20,50);
        group(roster.config.auction(),0,100);
        reconnect();
    }

    private void group(List<String> list, int depth, int size) {
        for (int i=0; i<list.size(); i+=size) {
            channels.add(new Channel(depth,list.subList(i,Math.min(i+size,list.size())).stream()
                    .map(roster.symbols::get).toList()));
        }
    }

    synchronized void stop() {
        for (var ch : channels) if (ch.attempt != null) ch.attempt.close();
        channels.clear();
    }

    synchronized Optional<DhanGateway.Book> book(DhanInstrumentKey key, Instant asOf) {
        for (var channel : channels) if (channel.depth > 0 && channel.attempt != null) {
            var result = channel.attempt.book(key,asOf);
            if (result.isPresent()) return result;
        }
        return Optional.empty();
    }

    synchronized void reconnect() {
        for (var ch : channels) if (ch.attempt == null || ch.attempt.ended && !ch.attempt.charged && !ch.suspended
                && Instant.now().isAfter(ch.retry)) {
            ch.attempt = new Listener(ch,roster);
            ch.attempt.open();
        }
    }

    static final class Channel {
        final int depth;
        final List<DhanRoster.Binding> subscriptions;
        volatile boolean suspended;
        volatile Instant retry = Instant.MIN;
        volatile Listener attempt;

        Channel(int depth, List<DhanRoster.Binding> subscriptions) {
            this.depth = depth;
            this.subscriptions = subscriptions;
        }

        Map<String,Object> request() {
            var list = subscriptions.stream().map(b -> Map.of("ExchangeSegment",b.key().segment().wireName(),
                    "SecurityId",b.key().securityIdString())).toList();
            var request = new LinkedHashMap<String,Object>();
            request.put("RequestCode",23);
            if (depth==200) request.putAll(list.getFirst());
            else {
                request.put("InstrumentCount",list.size());
                request.put("InstrumentList",list);
            }
            return request;
        }
    }

    final class Listener implements WebSocket.Listener {
        private final Channel channel;
        private final DhanRoster master;
        private final UUID source = UUID.randomUUID();
        private final ByteArrayOutputStream fragments = new ByteArrayOutputStream();
        private volatile boolean ended;
        private volatile boolean charged;
        private WebSocket socket;
        private DhanAuthService.Session session;
        private DhanAuthService.Permit permit;
        private long position;
        private final Map<DhanInstrumentKey,Map<String,DhanStore.Sample>> latest = new HashMap<>();

        synchronized Optional<DhanGateway.Book> book(DhanInstrumentKey key, Instant asOf) {
            if (ended || !auth.permitsData(session) || !latest.containsKey(key)) return Optional.empty();
            var sides = latest.get(key);
            var bid = sides.get("BID");
            var ask = sides.get("ASK");
            return Optional.of(new DhanGateway.Book(source,channel.depth,
                    fresh(bid,asOf),fresh(ask,asOf)));
        }

        private Optional<com.fasterxml.jackson.databind.JsonNode> fresh(DhanStore.Sample sample,Instant now) {
            if (sample == null || now.isBefore(sample.receipt()) || !now.isBefore(((Side)sample.data()).staleAt()))
                return Optional.empty();
            return Optional.of(store.mapper().valueToTree(sample));
        }

        Listener(Channel channel,DhanRoster master) { this.channel=channel; this.master=master; }

        void open() {
            master.requireAuthorized(channel.subscriptions.stream().map(DhanRoster.Binding::key).toList());
            String url = switch(channel.depth) {
                case 20 -> "wss://depth-api-feed.dhan.co/twentydepth?";
                case 200 -> "wss://full-depth-api.dhan.co/?";
                default -> "wss://api-feed.dhan.co?version=2&";
            };
            try {
                owner.requireLiveWork();
                session=auth.current().filter(master::accepts).orElseThrow();
                var uri = URI.create(url+"token="+URLEncoder.encode(session.token(),StandardCharsets.UTF_8)
                        +"&clientId="+URLEncoder.encode(session.clientId(),StandardCharsets.UTF_8)+"&authType=2");
                var reservation=auth.reserve(session);
                charged=session.managed();
                permit=() -> {
                    synchronized (this) {
                        reservation.closed();
                        charged=false;
                        waiting.remove(source);
                    }
                };
                http.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(10)).buildAsync(uri,this)
                        .exceptionally(failure -> {
                            auth.failedHandshake(session,permit,failure);
                            close();
                            return null;
                        });
            } catch (RuntimeException failure) {
                if (permit!=null) permit.closed();
                close();
            }
        }

        synchronized void close() {
            if (ended) return;
            if (fragments.size()>0 || session!=null && session.managed()) owner.dhanTransportInterrupted();
            channel.retry = Instant.now().plusSeconds(10);
            ended = true;
            if (charged) waiting.put(source, channel.depth);
            if (socket!=null) {
                if (session.managed()) retire(socket);
                else socket.abort();
            }
            LOG.warn("Dhan specialist channel ended (levels={}, suspended={})",channel.depth,channel.suspended);
        }

        private void retire(WebSocket ws) {
            if (!ws.isOutputClosed()) {
                try {
                    ws.sendClose(WebSocket.NORMAL_CLOSURE,"Retired").exceptionally(e -> null);
                    ws.request(1);
                } catch (RuntimeException ignored) { owner.coverageLost(); }
            }
        }

        @Override public synchronized void onOpen(WebSocket ws) {
            if (ended || !owner.acceptsLiveWork() || !master.permitted() || !auth.permitsData(session)) {
                retire(ws);
                close();
                return;
            }
            socket = ws;
            try {
                ws.sendText(store.mapper().writeValueAsString(channel.request()),true)
                        .whenComplete((s,failure) -> { if (failure==null) ws.request(1); else close(); });
            } catch (Exception e) { close(); }
        }

        @Override public CompletionStage<?> onClose(WebSocket ws,int code,String reason) {
            permit.closed();
            close();
            return null;
        }
        @Override public void onError(WebSocket ws,Throwable failure) { close(); }

        // Throwing out of a JDK WebSocket callback can suppress a subsequent
        // onClose. Retire and keep receiving solely to witness the peer close.
        private void receiptFailed(long frame, RuntimeException failure) {
            owner.coverageLost();
            close();
            LOG.error("Dhan specialist receipt unavailable source={} frame={} type={}",
                    source, frame, failure.getClass().getSimpleName());
        }

        @Override public synchronized CompletionStage<?> onBinary(WebSocket ws, ByteBuffer data, boolean last) {
            if (ended || socket!=ws || !auth.permitsData(session) || !owner.acceptsLiveWork() || !master.permitted() || !master.day.equals(LocalDate.now(IST_ZONE_ID))) {
                close();
                if (session != null && session.managed() && !ws.isInputClosed()) ws.request(1);
                return null;
            }
            if (data.remaining() > 1_048_576-fragments.size()) { owner.coverageLost(); close(); return null; }
            byte[] part = new byte[data.remaining()];
            data.get(part);
            fragments.writeBytes(part);
            if (last) {
                byte[] raw = fragments.toByteArray();
                fragments.reset();
                Instant now = Instant.now();
                long frame = ++position;
                List<DhanStore.Sample> batch;
                try {
                    batch = parse(master,channel,source,frame,now,raw);
                } catch (RuntimeException invalid) {
                    owner.coverageLost();
                    close();
                    try {
                        store.save(master,List.of(new DhanStore.Sample(source+"/"+frame+"/error",source,now,
                                "QUARANTINE",null,Map.of("depth",channel.depth),raw,List.of())));
                    } catch (RuntimeException failure) {
                        receiptFailed(frame, failure);
                    }
                    return null;
                }
                // Respect a subscription denial even when its evidence is awaiting SQL recovery.
                for (var s : batch) if (s.product().equals("SPECIAL_DISCONNECT")
                        && DhanFeedDisconnect.isEntitlementDenial((int)s.data())) {
                    auth.denyData(session);
                    channel.suspended = true;
                }
                try {
                    if (!store.save(master,batch)) { close(); return null; }
                    for (var s : batch) if (s.data() instanceof Side side)
                        latest.computeIfAbsent(s.binding().key(),k -> new HashMap<>()).put(side.side(),s);
                    for (var s : batch) if (s.product().equals("SPECIAL_DISCONNECT")) {
                        int reason = (int)s.data();
                        if (DhanFeedDisconnect.isAuthenticationFailure(reason)) auth.reject(session,reason);
                        channel.suspended = DhanFeedDisconnect.isNonRetryable(reason);
                        close();
                    }
                } catch (RuntimeException failure) {
                    receiptFailed(frame, failure);
                }
            }
            if (!ended) ws.request(1);
            return null;
        }
    }

    record Rank(int rank, BigDecimal price, long quantity, long orders) {}
    record Side(String side,int capacity,long headerWord,List<Rank> levels,Instant staleAt) {}
    record Auction(BigDecimal indicative,int buy,int sell,List<Rank> bids,List<Rank> asks,
                   int imbalance,BigDecimal reference) {}

    static List<DhanStore.Sample> parse(DhanRoster master,Channel channel,UUID source,long position,
                                        Instant now,byte[] raw) {
        var data = ByteBuffer.wrap(raw).order(ByteOrder.LITTLE_ENDIAN);
        var batch = new ArrayList<DhanStore.Sample>();
        check(data.hasRemaining());
        while (data.hasRemaining()) {
            var buf = data.slice().order(ByteOrder.LITTLE_ENDIAN);
            boolean named = channel.depth==0 && buf.getShort(0)==33;
            boolean sizeFirst = named || channel.depth!=0;
            int len = Short.toUnsignedInt(buf.getShort(sizeFirst?0:1));
            check(len>=8 && len<=buf.remaining());
            buf.limit(len);
            int code = Byte.toUnsignedInt(buf.get(sizeFirst?2:0));
            int segment = Byte.toUnsignedInt(buf.get(3));
            byte[] member = new byte[len];
            data.get(member);
            String id = source+"/"+position+"/"+batch.size();
            if (code==50 && !named) {
                check(len==10 || len==12);
                batch.add(new DhanStore.Sample(id,source,now,"SPECIAL_DISCONNECT",null,
                        len==12 ? Math.toIntExact(u32(buf,8)) : Short.toUnsignedInt(buf.getShort(8)),member,List.of()));
                continue;
            }
            var binding = named ? master.symbols.get(new String(member,4,21,StandardCharsets.US_ASCII)
                    .replace("\u0000","").trim()) : master.all.get(new DhanInstrumentKey(
                            DhanExchangeSegment.fromCode(segment).orElseThrow(),Integer.toUnsignedLong(buf.getInt(4))));
            check(binding!=null && channel.subscriptions.contains(binding) && binding.key().segment().code()==segment);
            Object body;
            String product;
            if (channel.depth>0) {
                check((code==41 || code==51) && (segment==1 || segment==2) && len>=12 && (len-12)%16==0);
                int n = (len-12)/16;
                long header = u32(buf,8);
                check(n<=channel.depth && (channel.depth==20 || header==n));
                var levels = new ArrayList<Rank>();
                for (int i=0; i<n; i++) {
                    int p = 12+16*i;
                    levels.add(new Rank(i+1,positive(BigDecimal.valueOf(buf.getDouble(p))),u32(buf,p+8),u32(buf,p+12)));
                }
                String side = code==41 ? "BID" : "ASK";
                body = new Side(side,channel.depth,header,levels,now.plus(master.config.sideValidity()));
                product = "DEPTH_"+channel.depth+"_"+side;
            } else if (named || code==10) {
                check(segment==IDX_I.code() && (named || len==12));
                body = named ? positive(BigDecimal.valueOf(buf.getDouble(25))) : price(buf,8);
                product = "CAS_INDEX";
            } else {
                check(code==9 && len==128 && segment==NSE_EQ.code());
                var bids = new ArrayList<Rank>();
                var asks = new ArrayList<Rank>();
                for (int i=0; i<5; i++) {
                    int p = 20+20*i;
                    bids.add(new Rank(i+1,price(buf,p+12),u32(buf,p),Short.toUnsignedInt(buf.getShort(p+8))));
                    asks.add(new Rank(i+1,price(buf,p+16),u32(buf,p+4),Short.toUnsignedInt(buf.getShort(p+10))));
                }
                body = new Auction(price(buf,8),buf.getInt(12),buf.getInt(16),bids,asks,buf.getInt(120),price(buf,124));
                product = "CAS_AUCTION";
            }
            batch.add(new DhanStore.Sample(id,source,now,product,binding,body,member,List.of()));
        }
        return batch;
    }

    private static long u32(ByteBuffer b,int i) { return Integer.toUnsignedLong(b.getInt(i)); }
    private static BigDecimal price(ByteBuffer b,int i) { return positive(new BigDecimal(Float.toString(b.getFloat(i)))); }
    private static BigDecimal positive(BigDecimal n) { check(n.signum()>=0); return n; }
    private static void check(boolean ok) {
        if (!ok) throw new IllegalArgumentException("Unexpected Dhan specialist packet");
    }
}
