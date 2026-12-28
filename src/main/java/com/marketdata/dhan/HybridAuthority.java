package com.marketdata.dhan;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.kite.KiteMappingAuthority;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.time.*;
import java.util.*;

import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;
import static com.marketdata.dhan.HybridSelection.*;

/** Authenticated pull contract. The old tick, candle, Redis and Dhan v1 contracts stay disjoint. */
@RestController
@RequestMapping("/api/v1/hybrid")
@ConditionalOnProperty(name="marketdata.hybrid.enabled",havingValue="true")
public class HybridAuthority {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;
    private final HybridPolicy policy;
    private final DhanSettings settings;
    private final LiveGatewayOwnership owner;
    private final HybridSources sources;
    private final KiteMappingAuthority kite;
    private final HistoricalContracts contracts;
    private final ObjectMapper json;
    private final JdbcTemplate jdbc;
    private final String configuration;

    public HybridAuthority(HybridPolicy policy, DhanSettings settings, LiveGatewayOwnership owner,
                           HybridSources sources, KiteMappingAuthority kite, HistoricalContracts contracts,
                           ApplicationProperties app, JdbcTemplate jdbc,
                           com.marketdata.subscription.selection.SelectionProperties selection) {
        if (!policy.enabled() || !"KITE".equalsIgnoreCase(app.provider().liveSelection())
                || !app.provider().dhan().liveFeedEnabled() || !app.isDhanLiveFeedConfigurationValid()
                || !app.provider().isKiteIdentityConfigured())
            throw new IllegalArgumentException("Hybrid requires the Kite gateway and a configured Dhan live role");
        var universe=selection.getUniverse();
        if (!universe.getUnderlyings().equals(List.of(settings.underlying()))
                || !Objects.equals(universe.spotSymbol(settings.underlying()),policy.kiteSpot())
                || universe.effectiveBenchmarkSymbols().stream()
                    .anyMatch(s -> !s.equals(policy.kiteSpot()) && !s.equals(policy.kiteContext()))
                || app.historical().enabled() && app.historical().options().enabled()
                    && !app.historical().options().underlyings().equals(universe.getUnderlyings()))
            throw new IllegalArgumentException("Hybrid requires one consistent configured underlying and approved anchors");
        policy.validate(settings,ApplicationProperties.DhanSubscriptionMode.parse(app.provider().dhan().subscriptionMode()));
        this.policy=policy;
        this.settings=settings;
        this.owner=owner;
        this.sources=sources;
        this.kite=kite;
        this.contracts=contracts;
        this.jdbc=jdbc;
        this.json=sources.store().mapper();
        ObjectNode config=json.createObjectNode();
        config.set("policy",json.valueToTree(policy));
        config.put("mode",app.provider().dhan().subscriptionMode()).put("sideValidity",settings.sideValidity().toString());
        config.put("underlying",settings.underlying()).put("spot",settings.spot()).put("context",settings.context())
                .put("roster",settings.constituentVersion()).put("history",app.provider().historicalSelection());
        config.set("constituents",json.valueToTree(settings.constituents()));
        config.set("depth20",json.valueToTree(settings.depth20()));
        config.set("depth200",json.valueToTree(settings.depth200()));
        configuration=config.toString();
        // Startup fails on an attempted in-place change of a published policy.
        owner.withQuotePin(db -> {
            db.update("INSERT INTO hybrid_reference_policy VALUES (?,?::jsonb) ON CONFLICT DO NOTHING",
                    policy.version(),configuration);
            if (!Boolean.TRUE.equals(db.queryForObject(
                    "SELECT policy=?::jsonb FROM hybrid_reference_policy WHERE version=?",
                    Boolean.class,configuration,policy.version())))
                throw new IllegalStateException("Hybrid policy changed without a new version");
            return true;
        });
    }

    private static ResponseStatusException withheld(String reason) {
        return new ResponseStatusException(HttpStatus.CONFLICT,reason);
    }

    @PostMapping("/current/{token}")
    public JsonNode current(@PathVariable long token, @RequestParam UUID canonical) {
        return owner.withQuotePin(db -> {
            db.execute("SET LOCAL synchronous_commit=on");
            var active=kite.live(token,true).filter(b -> b.canonical().equals(canonical))
                    .orElseThrow(() -> withheld("Kite contract not currently bound"));
            // One serial transition for each economic instrument, independent of token reuse.
            db.query("SELECT pg_advisory_xact_lock(hashtextextended(?,7))",r -> { r.next(); return true; },canonical.toString());
            var cut=Instant.now();
            if (owner.companion()!=null && !owner.companion().valid(cut))
                throw withheld("Restricted hybrid authorization expired");
            var day=cut.atZone(IST_ZONE_ID).toLocalDate();
            var proof=contracts.at(ProviderName.KITE,token,cut,cut.plusNanos(1),cut)
                    .filter(s -> s.bindings().size()==1 && s.bindings().getFirst().activation()==active.activation()
                        && s.instrument().canonicalInstrumentId().equals(canonical))
                    .orElseThrow(() -> withheld("No applied contract vintage"));
            var binding=proof.bindings().getFirst();
            var rule=policy.rule(proof.instrument(),settings);
            if (rule==null) throw withheld("Outside the approved hybrid universe");
            var a=sources.kiteLink(token,active.master());
            var b=sources.link(proof.instrument(),rule.group());
            var left=sources.kite(db,token,proof,a);
            var right=sources.dhan(db,owner.generation(),b,binding.start());
            var previous=db.query("""
                    SELECT decision_id,transition::text FROM hybrid_reference_decision
                    WHERE canonical=? AND trading_date=? ORDER BY decision_id DESC LIMIT 1
                    """,(r,i) -> new Saved(r.getLong(1),state(r.getString(2))),canonical,day)
                    .stream().findFirst().orElse(null);
            var now=Instant.now();
            if (!day.equals(now.atZone(IST_ZONE_ID).toLocalDate()) || now.isBefore(cut)
                    || !now.isBefore(binding.end())) throw withheld("Contract changed during selection");
            var plan=sessions==null ? null : sessions.at(day,token,canonical,now);
            if (plan!=null && !plan.permits(cut,now.plusNanos(1)))
                throw withheld("Outside continuous session or unresolved status");
            var start=plan==null ? day.atStartOfDay(IST_ZONE_ID).toInstant() : plan.continuousFrom(now);
            left=inSession(left,day,start);
            right=inSession(right,day,start);
            var selection=decide(policy,rule,now,owner.generation(),previous==null ? State.EMPTY : previous.state,
                    left,right);
            var data=json.createObjectNode().put("schema",1).put("purpose","CURRENT_REFERENCE")
                    .put("policy",policy.version()).put("gateway",owner.generation()).put("token",token)
                    .put("session",day.toString()).put("continuity","UNPROVEN").put("analyticsEligible",false)
                    .put("candleEligible",false).put("priceEligible",selection.selected().containsKey(Product.PRICE));
            if (owner.companion()!=null && owner.companion().digest()!=null)
                data.put("companionManifest",owner.companion().digest());
            if (plan!=null) data.put("calendar",plan.version()).put("continuousFrom",start.toString());
            data.set("contract",json.valueToTree(proof));
            data.set("rule",json.valueToTree(rule));
            data.set("kiteSession",json.valueToTree(a));
            data.put("kiteStatus",left.observations().isEmpty() ? "UNAVAILABLE" : "CONFIRMED");
            data.put("dhanStatus",b==null ? "NO_QUALIFIED_SUBSCRIPTION"
                    : right.observations().isEmpty() ? "NO_VERIFIED_INPUT" : "CONFIRMED");
            if (b!=null) {
                data.set("dhanBinding",json.valueToTree(b.binding()));
                data.set("dhanSession",json.valueToTree(b.socket()));
            }
            ObjectNode view=json.valueToTree(selection);
            view.remove("next");
            data.set("selection",view);
            if (rule.depth()==HybridPolicy.Book.ASSIGNED) data.set("specialist",depth(b,right,now,rule));
            if (!Objects.equals(a,sources.kiteLink(token,active.master()))
                    || !Objects.equals(b,sources.link(proof.instrument(),rule.group())))
                throw withheld("Subscription replaced during selection");

            // An identical poll reuses the existing decision. Its original cut never moves.
            String transition=json.valueToTree(selection.next()).toString();
            if (previous!=null && Boolean.TRUE.equals(db.queryForObject("""
                    SELECT evidence=?::jsonb AND transition=?::jsonb
                    FROM hybrid_reference_decision WHERE decision_id=?
                    """,Boolean.class,data.toString(),transition,previous.id))) return envelope(previous.id,data,false);
            Long id=db.queryForObject("""
                    INSERT INTO hybrid_reference_decision(provider_token,canonical,trading_date,gateway,
                        activation,policy_version,evidence,transition)
                    VALUES(?,?,?,?,?,?,?::jsonb,?::jsonb) RETURNING decision_id
                    """,Long.class,token,canonical,day,owner.generation(),active.activation(),policy.version(),
                    data.toString(),transition);
            return envelope(id,data,false);
        });
    }

    static Inputs inSession(Inputs in, LocalDate day, Instant start) {
        var current=in.observations().stream().filter(m -> m.scope().session().equals(day)
                && !m.clocks().receipt().isBefore(start)
                && (m.clocks().economic()==null || !m.clocks().economic().isBefore(start))).toList();
        return new Inputs(in.baseline()+"@"+start,current,start);
    }

    private JsonNode depth(HybridSources.Link link, Inputs inputs, Instant now, HybridPolicy.Rule rule) {
        var data=json.createObjectNode().put("provider","DHAN").put("simultaneous",false)
                .put("unit","INR_PROVIDER_QUANTITY_ORDERS").put("status","UNAVAILABLE");
        if (link==null || inputs.observations().isEmpty()) return data;
        var symbol=link.binding().instrument().tradingSymbol();
        int capacity=settings.depth200().contains(symbol) ? 200 : settings.depth20().contains(symbol) ? 20 : 0;
        if (capacity==0) return data.put("status","UNASSIGNED");
        data.put("requested",capacity);
        var book=sources.gateway().depth(link.binding().key()).orElse(null);
        if (book==null || book.capacity()!=capacity) return data;
        data.put("connection",book.connection().toString());
        boolean bid=side(data,"BID",book.bid(),capacity,now,rule,inputs.start());
        boolean ask=side(data,"ASK",book.ask(),capacity,now,rule,inputs.start());
        return data.put("status",bid && ask ? "TWO_INDEPENDENT_SIDES" : "PARTIAL_OR_STALE");
    }

    private boolean side(ObjectNode output,String name,Optional<JsonNode> input,int capacity,
                         Instant now,HybridPolicy.Rule rule,Instant start) {
        if (input.isEmpty()) return false;
        var sample=input.get();
        var receipt=Instant.parse(sample.path("receipt").asText());
        var data=sample.path("data");
        if (!name.equals(data.path("side").asText()) || receipt.isAfter(now) || receipt.isBefore(start)
                || !now.isBefore(receipt.plus(rule.freshness()))
                || !now.isBefore(Instant.parse(data.path("staleAt").asText()))) return false;
        var levels=data.path("levels");
        var side=output.putObject(name).put("delivery",sample.path("id").asText())
                .put("receipt",receipt.toString()).put("actual",levels.size());
        side.set("data",data);
        boolean valid=levels.size()==capacity;
        java.math.BigDecimal last=null;
        int i=0;
        for (var level:levels) {
            var price=level.path("price").decimalValue();
            if (level.path("rank").asInt()!=++i || level.path("quantity").asLong()<=0 || price.signum()<=0
                    || last!=null && (name.equals("BID") ? price.compareTo(last)>=0 : price.compareTo(last)<=0))
                valid=false;
            last=price;
        }
        side.put("complete",valid);
        return valid;
    }

    private record Saved(long id, State state) {}

    private JsonNode envelope(long id,JsonNode data,boolean replay) {
        ObjectNode result=json.createObjectNode().put("decisionId",id).put("replay",replay);
        result.put("currentPriceEligible",!replay && data.path("priceEligible").asBoolean());
        result.set("decision",data);
        return result;
    }

    private State state(String text) {
        try { return json.readValue(text,State.class); }
        catch (java.io.IOException ex) { throw new IllegalStateException("Unreadable reference transition",ex); }
    }

    private JsonNode parse(String text) {
        try { return json.readTree(text); }
        catch (java.io.IOException ex) { throw new IllegalStateException("Unreadable reference evidence",ex); }
    }

    @GetMapping("/decisions/{id}")
    public JsonNode replay(@PathVariable long id) {
        return jdbc.query("SELECT evidence::text,decided_at,policy FROM hybrid_reference_decision d " +
                "JOIN hybrid_reference_policy p ON p.version=d.policy_version WHERE decision_id=?",
                (rs,i) -> {
                    var result=(ObjectNode)envelope(id,parse(rs.getString(1)),true);
                    result.put("recordedAt",rs.getTimestamp(2).toInstant().toString());
                    result.set("policy",parse(rs.getString(3)));
                    return (JsonNode)result;
                },id).stream().findFirst().orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    @GetMapping("/dhan/{canonical}/{product}")
    public List<JsonNode> evidence(@PathVariable UUID canonical, @PathVariable String product,
                                   @RequestParam long after, @RequestParam int limit) {
        return sources.store().history(canonical,product,after,limit);
    }

    @GetMapping("/context/{product}")
    public List<JsonNode> context(@PathVariable String product,@RequestParam long after,@RequestParam int limit) {
        if (!("NEWS".equals(product) || "MOVERS".equals(product)) || after<0 || limit<1 || limit>1000)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        return jdbc.query("""
                SELECT admission,evidence::text FROM dhan_acquisition WHERE canonical IS NULL
                  AND product=? AND admission>? ORDER BY admission LIMIT ?
                """,(rs,i) -> ((ObjectNode)parse(rs.getString(2))).put("admission",rs.getLong(1)),product,after,limit);
    }
}
