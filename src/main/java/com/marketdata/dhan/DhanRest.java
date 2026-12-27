package com.marketdata.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.instrument.model.OptionType;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static com.marketdata.dhan.DhanSettings.Product.*;
import static com.marketdata.dhan.DhanSettings.Product;
import static com.marketdata.dhan.DhanStore.Sample;

/** Request queue contains at most one plan per family. No timer per strike or instrument. */
final class DhanRest {
    record Request(Product product, Map<String,Object> parameters, List<DhanRoster.Binding> bindings) {}
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(DhanRest.class);
    private final HttpClient client;
    private final DhanAuthService auth;
    private final DhanStore store;
    private final String url;
    private final Deque<Request> jobs = new ArrayDeque<>();
    private final AtomicBoolean refresh = new AtomicBoolean();
    private final AtomicBoolean busy = new AtomicBoolean();
    private Set<DhanInstrumentKey> keys = Set.of();
    private Instant nextChain = Instant.MIN;
    private Instant nextData = Instant.MIN;
    private volatile DhanRoster active;
    private volatile Set<LocalDate> available = Set.of();

    DhanRest(HttpClient client, DhanAuthService auth, DhanStore store, String url) {
        this.client = client;
        this.auth = auth;
        this.store = store;
        this.url = url;
    }

    void requestRefresh() { refresh.set(true); }

    synchronized void snapshots(DhanRoster roster, Set<DhanInstrumentKey> selected) {
        keys = Set.copyOf(selected);
        requestRefresh();
    }

    synchronized void stop() {
        active = null;
        jobs.clear();
    }

    synchronized void plan(DhanRoster roster, Set<DhanInstrumentKey> selected) {
        jobs.clear();
        nextChain = nextData = Instant.MIN;
        available = Set.of();
        snapshots(roster,selected);
        active = roster;
    }

    synchronized List<Request> requests(DhanRoster r, Instant now) {
        var c = r.config;
        var additions = new ArrayList<Request>();
        if (refresh.getAndSet(false)) {
            var list = keys.stream().sorted(Comparator.comparingLong(DhanInstrumentKey::compositeToken))
                    .map(r.all::get).toList();
            for (Product p : c.products()) if (p.quote()) {
                for (int i=0; i<list.size(); i+=1000) {
                    var part = list.subList(i,Math.min(i+1000,list.size()));
                    Map<String,List<Long>> ids = new TreeMap<>();
                    for (var b : part) ids.computeIfAbsent(b.key().segment().wireName(),k -> new ArrayList<>())
                            .add(b.key().securityId());
                    additions.add(new Request(p,Map.copyOf(ids),part));
                }
            }
        }
        if (!now.isBefore(nextChain) && (c.products().contains(CHAIN) || c.products().contains(EXPIRIES))) {
            nextChain = now.plus(c.chainPeriod());
            var base = r.spot().key();
            Map<String,Object> args = Map.of("UnderlyingScrip",base.securityId(),"UnderlyingSeg",base.segment().wireName());
            additions.add(new Request(EXPIRIES,args,List.of(r.spot())));
            if (c.products().contains(CHAIN)) for (var expiry : r.expiries) {
                var params = new LinkedHashMap<>(args);
                params.put("Expiry",expiry.toString());
                additions.add(new Request(CHAIN,params,List.of(r.spot())));
            }
        }
        if (!now.isBefore(nextData)) {
            nextData = now.plus(c.referencePeriod());
            var stocks = c.constituents().stream().map(r.symbols::get).toList();
            if (c.products().contains(NEWS)) additions.add(new Request(NEWS,Map.of("categories",List.of("COMPANIES"),
                    "stockList",stocks.stream().map(b -> b.key().securityIdString()).toList(),"limit",c.limit()),stocks));
            if (c.products().contains(MOVERS)) {
                for (var category : List.of("PRICE_GAINERS","PRICE_LOSERS"))
                    additions.add(new Request(MOVERS,Map.of("category",category,"instrument",List.of("EQUITY"),
                            "universe","NIFTY_50","exchangeSegment","NSE_EQ","limit",c.limit()),stocks));
                r.all.values().stream().filter(b -> b.instrument().expiryDate()!=null)
                        .map(b -> Map.of("instrument",List.of(b.instrument().optionType()==null?"FUTIDX":"OPTIDX"),
                                "expiry",b.instrument().expiryDate().toString())).distinct().forEach(group -> {
                            for (String category : List.of("TOP_VOLUME","OI_GAINERS","OI_LOSERS","HIGHEST_OI")) {
                                if (category.equals("HIGHEST_OI") && group.get("instrument").equals(List.of("FUTIDX"))) continue;
                                additions.add(new Request(MOVERS,Map.of("category",category,
                                        "instrument",group.get("instrument"),"expiry",group.get("expiry"),
                                        "exchangeSegment","NSE_FNO","limit",c.limit()),List.of()));
                            }
                        });
            }
            for (var b : r.all.values()) {
                if (b.instrument().expiryDate()!=null) continue;
                var symbol = b.key();
                boolean stock = stocks.contains(b);
                var arg = Map.<String,Object>of("securityId",symbol.securityIdString(),
                        "exchangeSegment",symbol.segment().wireName(),"instrument",stock?"EQUITY":"INDEX");
                if (stock && c.products().contains(COMPANY)) {
                    var request = new HashMap<>(arg);
                    request.put("metrics",List.of("CO","RATIOS","SHP"));
                    additions.add(new Request(COMPANY,request,List.of(b)));
                }
                if (c.products().contains(TECHNICAL)) {
                    var request = new HashMap<>(arg);
                    request.put("timeframe",c.timeframe());
                    request.put("indicators",c.indicators());
                    additions.add(new Request(TECHNICAL,request,List.of(b)));
                }
            }
        }
        return additions;
    }

    synchronized void poll(DhanRoster r) {
        if (auth.dataDenied() || busy.get() || active != r || r.config.products().isEmpty()) return;
        var additions = requests(r,Instant.now());
        if (additions.stream().anyMatch(j -> j.product().quote())) jobs.removeIf(j -> j.product().quote());
        for (var job : additions) if (!jobs.contains(job)) jobs.addLast(job);
        for (var cursor = jobs.iterator(); cursor.hasNext();) {
            var job = cursor.next();
            boolean chain = job.product()==CHAIN || job.product()==EXPIRIES;
            if (!store.reserve(chain ? "CHAIN" : "DATA",Duration.ofSeconds(chain ? 3 : 1))) continue;
            cursor.remove();
            busy.set(true);
            Thread.ofVirtual().name("dhan-snapshot").start(() -> {
                try { execute(r,job); }
                catch (Exception failure) { LOG.warn("Dhan {} unavailable ({})",job.product(),failure.getClass().getSimpleName()); }
                finally { busy.set(false); }
            });
            return;
        }
    }

    void execute(DhanRoster r, Request job) throws Exception {
        if (active != r) return;
        if (auth.dataDenied()) throw new IllegalStateException("Dhan Data API entitlement denied");
        r.requireAuthorized(job.bindings().stream().map(DhanRoster.Binding::key).toList());
        var session=auth.current().filter(r::accepts)
                .orElseThrow(() -> new IllegalStateException("Dhan request session unavailable"));
        synchronized (this) {
            if (active!=r) return;
            if (job.product()==EXPIRIES) available = Set.of();
        }
        if (job.product()==CHAIN && !available.contains(LocalDate.parse(job.parameters().get("Expiry").toString())))
            throw new IllegalArgumentException("Unconfirmed Dhan expiry");
        var request = HttpRequest.newBuilder(URI.create(url+job.product().path)).timeout(Duration.ofSeconds(15))
                .header("access-token",session.token()).header("client-id",session.clientId())
                .header("Content-Type","application/json").header("Accept","application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(store.mapper().writeValueAsBytes(job.parameters()))).build();
        var response = client.send(request,HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode()!=200) {
            if (response.statusCode()==429 && auth.permitsData(session)) {
                String family=job.product()==CHAIN || job.product()==EXPIRIES ? "CHAIN" : "DATA";
                response.headers().firstValue("Retry-After")
                        .ifPresent(value -> store.defer(family,retryAfter(value)));
            }
            int reason = DhanAuthService.dataApiError(response.statusCode(),response.body());
            if (reason==902) auth.denyData(session,902);
            else if (reason!=0) auth.reject(session,reason);
            throw new IllegalStateException("Dhan HTTP unavailable");
        }
        var receipt = Instant.now();
        accept(r, job, session, response, receipt);
    }

    private static Duration retryAfter(String value) {
        try {
            return Duration.ofSeconds(Integer.toUnsignedLong(Integer.parseUnsignedInt(value)));
        } catch (NumberFormatException date) {
            try {
                var until=ZonedDateTime.parse(value,java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME);
                return Duration.between(Instant.now(),until.toInstant());
            } catch (DateTimeException invalid) {
                return Duration.ZERO; // keep the existing family reservation
            }
        }
    }

    private synchronized void accept(DhanRoster r, Request job, DhanAuthService.Session session,
                                     HttpResponse<byte[]> response, Instant receipt) throws Exception {
        if (active!=r || !auth.permitsData(session) || !r.permitted()) {
            store.interruption();
            throw new IllegalStateException("Response from retired Dhan request");
        }
        UUID capture = UUID.randomUUID();
        com.fasterxml.jackson.databind.JsonNode tree;
        try {
            tree = store.mapper().readTree(response.body());
        } catch (java.io.IOException malformed) {
            store.save(r,List.of(new Sample(capture+"/error",capture,receipt,"QUARANTINE",null,job,response.body(),List.of())));
            throw malformed;
        }
        if (tree!=null && "DH-902".equals(tree.path("errorCode").asText())) {
            auth.denyData(session,902);
            throw new IllegalStateException("Dhan Data API entitlement denied");
        }
        if (tree == null || !"success".equalsIgnoreCase(tree.path("status").asText("success"))
                || !tree.hasNonNull("data")) {
            if (tree != null && "DH-901".equals(tree.path("errorCode").asText())) auth.reject(session,901);
            throw new IllegalArgumentException("Dhan request refused");
        }
        var batch = new ArrayList<Sample>();
        try {
            require(active == r);
            batch.add(new Sample(capture+"/raw",capture,receipt,"RESPONSE",null,job,response.body(),List.of()));
            var data = tree.path("data");
            if (job.product().quote()) quotes(job,data,batch);
            else if (job.product()==CHAIN) chain(r,job,data,batch);
            else {
                if (job.product()==EXPIRIES) {
                    require(data.isArray());
                    var dates = new HashSet<LocalDate>();
                    for (var e : data) require(dates.add(LocalDate.parse(e.asText())));
                    if (r == active) available = Set.copyOf(dates);
                }
                var b = job.bindings().size()==1 && job.product()!=NEWS && job.product()!=MOVERS
                        ? job.bindings().getFirst() : null;
                add(batch,job,b,data);
            }
        } catch (RuntimeException failure) {
            if (job.product()==EXPIRIES) available = Set.of();
            store.save(r,List.of(new Sample(capture+"/error",capture,receipt,"QUARANTINE",null,job,response.body(),List.of())));
            throw failure;
        }
        try {
            if (!auth.permitsData(session)) {
                store.interruption();
                throw new IllegalStateException("Session expired during Dhan response");
            }
            store.save(r,batch);
        } catch (RuntimeException failure) {
            if (job.product()==EXPIRIES) available=Set.of();
            throw failure;
        }
    }

    private static void add(List<Sample> batch, Request job, DhanRoster.Binding b, Object data) {
        Sample raw = batch.getFirst();
        batch.add(new Sample(raw.source()+"/"+batch.size(),raw.source(),raw.receipt(),job.product().quote() ? "REST_"+job.product() : job.product().name(),b,
                Map.of("request",job.parameters(),"result",data),null,List.of()));
    }

    private static void require(boolean ok) {
        if (!ok) throw new IllegalArgumentException("Dhan response shape or identity mismatch");
    }

    private static void validate(JsonNode item) {
        require(item.path("last_price").isNumber() && item.path("last_price").decimalValue().signum() >= 0);
        for (var key : List.of("oi","previous_oi","volume","previous_volume","top_bid_quantity","top_ask_quantity"))
            if (item.hasNonNull(key)) require(item.get(key).isIntegralNumber() && item.get(key).canConvertToLong()
                    && item.get(key).longValue()>=0);
    }

    private void quotes(Request job, JsonNode data, List<Sample> batch) {
        int count = 0;
        for (var group : data) count += group.size();
        require(count==job.bindings().size());
        for (var b : job.bindings()) {
            var item = data.path(b.key().segment().wireName()).path(b.key().securityIdString());
            validate(item);
            if (job.product()==OHLC || job.product()==QUOTE) {
                var ohlc = item.path("ohlc");
                for (var field : List.of("open","high","low","close"))
                    require(ohlc.path(field).isNumber() && ohlc.path(field).decimalValue().signum()>=0);
            }
            add(batch,job,b,item);
        }
    }

    private void chain(DhanRoster r, Request job, JsonNode data, List<Sample> batch) {
        var expiry = LocalDate.parse(job.parameters().get("Expiry").toString());
        var oc = data.path("oc");
        require(oc.isObject() && !oc.isEmpty());
        var underlying = data.path("last_price");
        if (r.config.selectedStrikesOnly() || data.hasNonNull("last_price"))
            require(underlying.isNumber() && underlying.decimalValue().signum()>0);
        var seen = new HashSet<DhanRoster.Contract>();
        Set<DhanInstrumentKey> selected = r.config.selectedStrikesOnly()
                ? r.plan(data.path("last_price").decimalValue()) : r.all.keySet();
        for (var it=oc.fields(); it.hasNext();) {
            var row = it.next();
            var strike = new BigDecimal(row.getKey());
            for (var side : OptionType.values()) {
                var leg = row.getValue().path(side.name().toLowerCase(Locale.ROOT));
                if (leg.isMissingNode() || leg.isNull() || leg.isObject() && leg.isEmpty()) continue;
                var contract = new DhanRoster.Contract(expiry,strike,side);
                var binding = r.contracts.get(contract);
                require(binding!=null && seen.add(contract));
                if (!selected.contains(binding.key())) continue;
                validate(leg);
                if (leg.hasNonNull("security_id")) require(binding.key().securityIdString().equals(leg.get("security_id").asText()));
                if (leg.hasNonNull("greeks")) {
                    require(leg.get("greeks").isObject());
                    for (var greek : leg.get("greeks")) require(greek.isNull() || greek.isNumber());
                }
                add(batch,job,binding,Map.of("underlying",r.spot(),"underlyingPrice",data.path("last_price"),
                        "strike",strike,"side",side,"providerLeg",leg));
            }
        }
        require(batch.size()>1);
        var missing = r.contracts.keySet().stream().filter(k -> k.expiry().equals(expiry)
                && selected.contains(r.contracts.get(k).key()) && !seen.contains(k)).toList();
        var raw = batch.getFirst();
        batch.add(new Sample(raw.source()+"/coverage",raw.source(),raw.receipt(),"CHAIN_COVERAGE",r.spot(),
                Map.of("expiry",expiry,"missing",missing,"observed",batch.size()-1),null,List.of()));
    }
}
