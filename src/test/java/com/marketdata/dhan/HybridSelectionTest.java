package com.marketdata.dhan;

import com.marketdata.observation.Delivery;
import com.marketdata.connectivity.dhan.DhanExchangeSegment;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.observation.MarketObservation;
import com.marketdata.observation.MarketObservation.*;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;

import static com.marketdata.dhan.HybridPolicy.*;
import static com.marketdata.dhan.HybridPolicy.Source.*;
import static com.marketdata.dhan.HybridSelection.*;
import static com.marketdata.observation.MarketObservation.Field.*;
import static org.junit.jupiter.api.Assertions.*;

class HybridSelectionTest {
    static final Instant T = Instant.parse("2026-12-22T05:00:00Z");
    static final Duration TTL = Duration.ofSeconds(10);
    static final Rule FUT = new Rule(Group.FUTURE,KITE,KITE,DHAN,null,Book.NONE,TTL,true);
    static final HybridPolicy POLICY = policy("v1",FUT);

    static HybridPolicy policy(String version,Rule... rules) {
        return new HybridPolicy(true,version,"offline","SPOT","CONTEXT",true,Duration.ofSeconds(2),List.of(rules));
    }
    static MarketObservation observation(Source source,int n,int receipt,Integer trade,Integer exchange,
                                         Kind kind,Map<Field,Value> fields) {
        var session = new UUID(2,source.ordinal());
        var scope = new Scope(source.name(),session,"NSE","FUT",1,new UUID(1,0),new UUID(0,1),
                LocalDate.of(2026,12,22),Role.LIVE);
        return new MarketObservation(scope,new Delivery(source.name(),session,n,0,0),kind,"fixture",
                new Clocks(T.plusSeconds(receipt),T.plusSeconds(receipt),exchange==null?null:T.plusSeconds(exchange),
                        null,trade==null?null:T.plusSeconds(trade)),fields,null);
    }
    static Scalar value(int n) { return new Scalar(BigDecimal.valueOf(n)); }
    static MarketObservation full(Source source,int n,int receipt,int trade,int price,int volume) {
        return observation(source,n,receipt,trade,source==KITE?trade:null,Kind.FULL,
                Map.of(PRICE,value(price),VOLUME,value(volume),OI,value(5000000)));
    }
    static Inputs feed(MarketObservation... observations) { return new Inputs("one",List.of(observations)); }
    static Result step(State old,int now,Inputs kite,Inputs dhan) {
        return decide(POLICY,FUT,T.plusSeconds(now),7,old,kite,dhan);
    }
    static void price(Result result,Source who,int expected) {
        var p=result.selected().get(Product.PRICE);
        assertEquals(who,p.source());
        assertEquals(expected,p.number(PRICE).intValueExact());
    }
    @Test void delayedPacketsAndSparseUpdatesCannotSubstituteOrDoubleCount() {
        var k=full(KITE,1,1,1,101,1000000);
        var d=full(DHAN,1,1,1,101,1000000);
        var first=step(State.EMPTY,1,feed(k),feed(d));
        price(first,KITE,101);
        assertEquals("EQUAL_VALUE_ONLY",first.comparisonStatus());
        assertEquals(1000000,first.selected().get(Product.VOLUME).number(VOLUME).intValueExact());
        assertEquals(5000000,first.selected().get(Product.OI).number(OI).intValueExact());
        assertEquals("RECEIPT_ONLY",first.selected().get(Product.OI).clock());
        assertEquals(T.plusSeconds(1),first.selected().get(Product.OI).clocks().lastTrade());
        assertEquals(first,step(first.next(),1,feed(k),feed(d)));
        var zero=observation(DHAN,2,2,null,null,Kind.OI_ONLY,Map.of(OI,value(0)));
        var ltp=observation(KITE,2,2,null,null,Kind.LAST_PRICE,Map.of(PRICE,value(111)));
        var sparse=step(first.next(),2,feed(ltp,k),feed(zero,d));
        price(sparse,KITE,101);
        assertEquals("RECEIPT_ONLY",sparse.selected().get(Product.OI).clock());
        assertEquals(0,sparse.selected().get(Product.OI).number(OI).signum());
        assertEquals(k.delivery(),sparse.selected().get(Product.VOLUME).delivery());
        var later=step(sparse.next(),3,feed(full(KITE,3,3,3,101,1000000)),feed(full(DHAN,3,3,3,102,1000000)));
        assertEquals(3,later.selected().get(Product.PRICE).delivery().frame());
        assertEquals("DIFFERENT_SNAPSHOTS",later.comparisonStatus());
        var delayed=step(later.next(),4,feed(full(KITE,4,4,2,80,999999)),feed(full(DHAN,4,4,2,79,999999)));
        assertTrue(delayed.selected().isEmpty());
        assertEquals(later.next().floors(),delayed.next().floors());
        var regressed=step(later.next(),4,feed(full(KITE,5,4,4,102,1)),Inputs.EMPTY);
        assertEquals("UNEXPLAINED_COUNTER_DECREASE",regressed.withheld().get(Product.VOLUME));
        assertNull(regressed.selected().get(Product.OI));
        assertTrue(step(later.next(),20,feed(k),feed(d)).selected().isEmpty());
    }

    @Test void transitionWaitsForFreshComparableEvidenceAndNeverMovesVolume() {
        var k=feed(full(KITE,1,1,1,100,1000));
        var first=step(State.EMPTY,1,k,Inputs.EMPTY);
        var gap=step(first.next(),2,Inputs.EMPTY,feed(full(DHAN,1,2,2,102,2000)));
        assertEquals("FALLBACK_PENDING",gap.priceStatus());
        assertFalse(gap.selected().containsKey(Product.PRICE));
        var bad=step(gap.next(),4,Inputs.EMPTY,feed(full(DHAN,2,4,1,190,2000)));
        assertFalse(bad.selected().containsKey(Product.PRICE));
        assertEquals("NO_COMMON_TRADE_BOUND",bad.priceAssessment().get(DHAN));
        var alternate=feed(full(DHAN,3,5,5,103,2001));
        var fallback=step(bad.next(),5,Inputs.EMPTY,alternate);
        price(fallback,DHAN,103);
        assertEquals("FALLBACK",fallback.priceStatus());
        assertFalse(fallback.selected().containsKey(Product.VOLUME));
        var old=step(fallback.next(),6,feed(full(KITE,2,6,4,75,1010)),alternate);
        price(old,DHAN,103);
        var warming=step(old.next(),7,feed(full(KITE,3,7,7,104,1010)),alternate);
        assertEquals("RESTORE_PENDING",warming.priceStatus());
        price(warming,DHAN,103);
        var quiet=step(warming.next(),9,feed(full(KITE,3,7,7,104,1010)),alternate);
        price(quiet,KITE,104);
        assertEquals("RESTORED",quiet.priceStatus());
        var restored=step(warming.next(),9,feed(full(KITE,4,9,9,105,1015)),alternate);
        price(restored,KITE,105);
        assertEquals("RESTORED",restored.priceStatus());
        assertTrue(step(restored.next(),10,Inputs.EMPTY,Inputs.EMPTY).selected().isEmpty());
        var replacement=decide(POLICY,FUT,T.plusSeconds(7),8,gap.next(),Inputs.EMPTY,alternate);
        assertFalse(replacement.selected().containsKey(Product.PRICE));
        var fresh=step(State.EMPTY,1,Inputs.EMPTY,Inputs.EMPTY);
        assertFalse(step(fresh.next(),5,Inputs.EMPTY,alternate).selected().containsKey(Product.PRICE));
        var weak=observation(KITE,1,1,null,1,Kind.FULL,Map.of(PRICE,value(100)));
        var unknown=step(State.EMPTY,1,feed(weak),Inputs.EMPTY);
        var pending=step(unknown.next(),2,Inputs.EMPTY,Inputs.EMPTY);
        assertFalse(step(pending.next(),5,Inputs.EMPTY,alternate).selected().containsKey(Product.PRICE));
    }
    @Test void changedQuantityPolicyCreatesNewBaselineWithoutArithmetic() {
        var first=step(State.EMPTY,1,feed(full(KITE,1,1,1,100,1500)),Inputs.EMPTY);
        var next=new Rule(Group.FUTURE,KITE,DHAN,KITE,null,Book.NONE,TTL,false);
        var changed=decide(policy("v2",next),next,T.plusSeconds(3),8,first.next(),
                feed(full(KITE,2,2,2,102,1520)),feed(full(DHAN,1,3,3,103,5)));
        assertEquals("NEW_BASELINE",changed.volumeStatus());
        assertEquals(DHAN,changed.selected().get(Product.VOLUME).source());
        assertEquals(5,changed.selected().get(Product.VOLUME).number(VOLUME).intValueExact());
        price(changed,KITE,102);
    }
    @Test void duplicateRulesAndUnsupportedIndexGrantsFailClosed() {
        assertThrows(IllegalArgumentException.class,()->policy("v1",FUT,FUT));
        assertThrows(IllegalArgumentException.class,()->policy("",FUT));
        assertThrows(IllegalArgumentException.class,()->new Rule(Group.SPOT,KITE,null,null,null,Book.ASSIGNED,TTL,false));
        assertThrows(IllegalArgumentException.class,()->new Rule(Group.CONTEXT,DHAN,KITE,null,null,Book.NONE,TTL,false));
    }

    private static boolean option(LocalDate expiry, String strike, OptionType side, int lot,
                                  String tick, String underlying, DhanExchangeSegment segment) {
        var kite = new CanonicalInstrument(new UUID(0,1),InstrumentClass.OPTION,"ROOT",
                LocalDate.of(2026,12,29),BigDecimal.valueOf(25000),OptionType.CE,"NFO","NFO-OPT",65,
                new BigDecimal("0.05"),"A",CanonicalInstrumentStatus.ACTIVE,null,null,T,T);
        var terms = new CanonicalInstrumentAttributes(InstrumentClass.OPTION,underlying,expiry,
                new BigDecimal(strike),side,"NSE","NSE_FNO",lot,new BigDecimal(tick),"B",null,expiry);
        var binding = new DhanRoster.Binding(new DhanInstrumentKey(segment,11),new UUID(0,2),3,terms);
        return HybridSources.matches(kite,Group.CALL,binding,null);
    }
    @Test void sameNativeNumberCannotBridgeIncompatibleContracts() {
        var end=LocalDate.of(2026,12,29);
        var seg=DhanExchangeSegment.NSE_FNO;
        var ce=OptionType.CE;
        assertTrue(option(end,"25000.00",ce,65,"0.050","ROOT",seg));
        assertFalse(option(end.plusWeeks(1),"25000",ce,65,"0.05","ROOT",seg));
        assertFalse(option(end,"25050",ce,65,"0.05","ROOT",seg));
        assertFalse(option(end,"25000",OptionType.PE,65,"0.05","ROOT",seg));
        assertFalse(option(end,"25000",ce,75,"0.05","ROOT",seg));
        assertFalse(option(end,"25000",ce,65,"0.01","ROOT",seg));
        assertFalse(option(end,"25000",ce,65,"0.05","ALT",seg));
        assertFalse(option(end,"25000",ce,65,"0.05","ROOT",DhanExchangeSegment.NSE_EQ));
    }

    @Test void candidateProfileKeepsBothOptInsOffAndBindsOneUniverse() throws Exception {
        var env = new org.springframework.mock.env.MockEnvironment();
        var loader = new org.springframework.boot.env.YamlPropertySourceLoader();
        for (String file:List.of("application-hybrid-reference.yml","application.yml")) {
            loader.load(file,new org.springframework.core.io.ClassPathResource(file))
                    .forEach(env.getPropertySources()::addLast);
        }
        var binder=org.springframework.boot.context.properties.bind.Binder.get(env);
        var candidate=binder.bind("marketdata.hybrid",HybridPolicy.class).get();
        assertFalse(candidate.enabled());
        assertFalse(env.getProperty("marketdata.provider.dhan.live-feed-enabled",Boolean.class));
        assertEquals(6,candidate.rules().size());
        assertTrue(candidate.rules().stream().allMatch(r -> r.price()==KITE && !r.priceFallback()));
        var selection=binder.bind("marketdata.subscription.selection",
                com.marketdata.subscription.selection.SelectionProperties.class).get();
        assertTrue(selection.isPolicyConfigurationValid());
        assertEquals(List.of("NIFTY"),selection.getUniverse().getUnderlyings());
        assertEquals(List.of("NIFTY 50","INDIA VIX"),selection.getUniverse().effectiveBenchmarkSymbols());
        env.setProperty("marketdata.hybrid.enabled","true");
        assertThrows(org.springframework.boot.context.properties.bind.BindException.class,
                ()->binder.bind("marketdata.hybrid",HybridPolicy.class));
        env.setProperty("marketdata.hybrid.version","reviewed");
        env.setProperty("marketdata.hybrid.approval","fixture");
        assertTrue(binder.bind("marketdata.hybrid",HybridPolicy.class).get().enabled());
    }
}
