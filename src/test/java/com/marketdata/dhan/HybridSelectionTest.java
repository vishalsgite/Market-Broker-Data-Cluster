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
        assertNotNull(p,() -> "Price withheld: "+result.withheld());
        assertEquals(who,p.source());
        assertEquals(expected,p.number(PRICE).intValueExact());
    }
    @Test void resumeDoesNotReadAStillFreshHaltedPacketOrRefreshItsTradeClock() {
        var during=full(KITE,1,3,3,109,111);
        var day=during.scope().session();
        var start=T.plusSeconds(4);
        var left=HybridAuthority.inSession(feed(during),day,start);
        var delayed=full(DHAN,2,4,3,112,112);
        var right=HybridAuthority.inSession(feed(delayed),day,start);
        var current=step(State.EMPTY,4,left,right);
        assertNull(current.selected().get(Product.PRICE));
        assertNull(current.selected().get(Product.VOLUME));
        assertEquals(5000000,current.selected().get(Product.OI).number(OI).longValueExact());
        assertEquals("INCOMPLETE",current.comparisonStatus());
        assertTrue(current.comparison().isEmpty());
        var restored=step(current.next(),5,HybridAuthority.inSession(feed(full(KITE,2,5,5,102,145)),day,start),right);
        price(restored,KITE,102);
        assertEquals("NEW_BASELINE",restored.volumeStatus());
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
        var delayed=step(later.next(),4,feed(full(KITE,4,4,2,80,999999)),feed(full(DHAN,2,4,2,79,999999)));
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
    @Test void independentContractsSparseQuotesAndCounterHandover() {
        var primary=feed(full(KITE,1,1,1,25100,1000));
        var fresh=feed(full(DHAN,1,2,2,25102,1150));
        var first=step(State.EMPTY,2,primary,fresh);
        price(first,KITE,25100);
        assertEquals("DIFFERENT_SNAPSHOTS",first.comparisonStatus());
        assertEquals(1000,first.selected().get(Product.VOLUME).number(VOLUME).intValueExact());
        assertNull(first.selected().get(Product.BOOK));
        var silent=step(first.next(),12,primary,Inputs.EMPTY);
        assertFalse(silent.selected().containsKey(Product.PRICE));
        assertTrue(silent.withheld().containsKey(Product.PRICE));
        var independent=step(State.EMPTY,12,feed(full(KITE,1,12,12,25103,1000)),Inputs.EMPTY);
        price(independent,KITE,25103);
        assertNull(independent.selected().get(Product.OI));
        var sparse=feed(observation(KITE,2,2,2,2,Kind.FULL,Map.of(PRICE,value(25100))));
        assertNull(step(State.EMPTY,2,sparse,fresh).selected().get(Product.VOLUME));
        var rule=new Rule(Group.FUTURE,KITE,DHAN,DHAN,null,Book.NONE,TTL,false);
        var next=policy("quantity",rule);
        var switched=decide(next,rule,T.plusSeconds(2),7,first.next(),sparse,fresh);
        assertEquals("NEW_BASELINE",switched.volumeStatus());
        assertEquals(1150,switched.selected().get(Product.VOLUME).number(VOLUME).intValueExact());
        var later=decide(next,rule,T.plusSeconds(3),7,switched.next(),sparse,feed(full(DHAN,2,3,3,25104,1170)));
        assertEquals("CUMULATIVE_ONLY",later.volumeStatus());
        assertEquals(20,later.selected().get(Product.VOLUME).number(VOLUME)
                .subtract(switched.selected().get(Product.VOLUME).number(VOLUME)).intValueExact());
        var gap=decide(next,rule,T.plusSeconds(4),7,later.next(),Inputs.EMPTY,Inputs.EMPTY);
        assertTrue(gap.selected().isEmpty());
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

    static final Rule RECEIPT = new Rule(Group.FUTURE,DHAN,DHAN,DHAN,DHAN,Book.DHAN5,
            Duration.ofSeconds(15),false);
    static Result retained(State old,int second, MarketObservation... rows) {
        return decide(policy("receipt",RECEIPT),RECEIPT,T.plusSeconds(second),7,old,Inputs.EMPTY,feed(rows));
    }
    @Test void fullOpenInterestAgesIndependentlyOfTrade() {
        List<Integer> received = new ArrayList<>();
        for (int age : List.of(0,5,14,15,16,60)) {
            var row=full(DHAN,1,60,60-age,105,145);
            var result=retained(State.EMPTY,60,row);
            assertEquals(age<15,result.selected().containsKey(Product.PRICE));
            var oi=result.selected().get(Product.OI);
            System.out.println("E08 age="+age+" oi="+(oi==null?result.withheld().get(Product.OI):oi.number(OI)));
            if (oi!=null) received.add(age);
        }
        assertEquals(List.of(0,5,14,15,16,60),received);
    }
    @Test void unrelatedTradeCannotEraseReceiptOnlyEvidence() {
        var first=observation(DHAN,1,59,null,null,Kind.OI_ONLY,Map.of(OI,value(5000000)));
        var before=retained(State.EMPTY,59,first);
        var row=full(DHAN,2,60,40,105,145);
        var result=retained(before.next(),60,row,first);
        var oi=result.selected().get(Product.OI);
        System.out.println("E08 prior="+before.selected().get(Product.OI).number(OI)+" after="+
                (oi==null?result.withheld().get(Product.OI):oi.number(OI)));
        assertNotNull(oi);
        assertEquals("RECEIPT_ONLY",oi.clock());
        assertEquals(T.plusSeconds(75),oi.expiresAt());
        assertEquals(row.delivery(),oi.delivery());
        assertEquals(T.plusSeconds(40),oi.clocks().lastTrade());
        assertNull(oi.clocks().exchange());
        assertEquals(5000000,oi.number(OI).intValueExact());
        var sparse=observation(DHAN,3,74,74,null,Kind.LAST_PRICE,Map.of(PRICE,value(110)));
        assertEquals(oi,retained(result.next(),74,sparse,row).selected().get(Product.OI));
        assertFalse(retained(result.next(),75,sparse,row).selected().containsKey(Product.OI));
    }

    @Test void lateTradeHoldsPriceButDoesNotDateOrDiscardSnapshotFields() {
        var original=full(DHAN,3,3,3,102,1000000);
        var first=retained(State.EMPTY,3,original);
        var delayed=full(DHAN,4,4,2,79,999999);
        var after=retained(first.next(),4,delayed,original);
        price(after,DHAN,102);
        assertEquals(original.delivery(),after.selected().get(Product.PRICE).delivery());
        assertEquals(delayed.delivery(),after.selected().get(Product.OI).delivery());
        assertEquals("UNEXPLAINED_COUNTER_DECREASE",after.withheld().get(Product.VOLUME));
        assertNull(retained(first.next(),4,delayed).selected().get(Product.PRICE));
        var invalid=observation(DHAN,5,5,null,null,Kind.OI_ONLY,Map.of(OI,new Missing(Presence.INVALID,"rejected")));
        assertNull(retained(after.next(),5,invalid,original).selected().get(Product.OI));
        var zero=observation(DHAN,6,20,1,null,Kind.FULL,Map.of(OI,value(0),VOLUME,value(145),
                OPEN,value(100),HIGH,value(105),LOW,value(98),DAY_CLOSE,value(102),PRICE,value(102)));
        var fresh=retained(State.EMPTY,20,zero);
        for (var p:List.of(Product.OI, Product.VOLUME, Product.DAY)) {
            assertEquals("RECEIPT_ONLY",fresh.selected().get(p).clock());
            assertEquals(T.plusSeconds(35),fresh.selected().get(p).expiresAt());
        }
        assertEquals(0,fresh.selected().get(Product.OI).number(OI).intValueExact());
        assertFalse(fresh.selected().containsKey(Product.PRICE));
    }

    @Test void invalidTradeCannotBlockTheNextTwoValidFullPrices() {
        checkFutureTrade(3);
    }

    @Test void impossibleTradeCannotSuppressFiftyNineValidPrices() {
        checkFutureTrade(61);
    }

    private static void checkFutureTrade(int ahead) {
        var invalid = full(DHAN,1,1,ahead,100,1000);
        var first = retained(State.EMPTY,1,invalid);
        assertFalse(first.selected().containsKey(Product.PRICE));
        assertEquals("CLOCK_UNAVAILABLE_OR_STALE", first.withheld().get(Product.PRICE));
        var oi = first.selected().get(Product.OI);
        assertEquals("RECEIPT_ONLY",oi.clock());
        assertEquals(5000000,oi.number(OI).intValueExact());
        assertEquals(T.plusSeconds(ahead),oi.clocks().lastTrade());
        assertEquals(T.plusSeconds(1),oi.clocks().receipt());
        assertEquals(T.plusSeconds(16),oi.expiresAt());
        assertFalse(retained(State.EMPTY,ahead,invalid).selected().containsKey(Product.PRICE));
        var state = first.next();
        var withheld = new LinkedHashMap<Integer,String>();
        for (int second=2; second<=ahead; second++) {
            var valid = full(DHAN,second,second,second,100+second,1000+second);
            var step = retained(state,second,valid,invalid);
            if (!step.selected().containsKey(Product.PRICE)) {
                withheld.put(second,step.withheld().get(Product.PRICE));
            } else {
                price(step,DHAN,100+second);
                assertEquals(valid.delivery(),step.selected().get(Product.PRICE).delivery());
                assertEquals("LAST_TRADE",step.selected().get(Product.PRICE).clock());
                assertEquals(100+second,step.comparison().get(DHAN).number(PRICE).intValueExact());
            }
            state=step.next();
        }
        System.out.printf("E08R1 trade=%d valid=%d withheld=%d reason=%s final=%s%n",ahead,ahead-1,
                withheld.size(),withheld.get(2),state.floors().get(Product.PRICE).number());
        assertTrue(withheld.isEmpty(),withheld::toString);
    }

    @Test void strongestPlausiblePriceSurvivesDelayedFullAndOiOnly() {
        var impossible=full(DHAN,1,1,61,100,1000);
        var good=full(DHAN,2,2,2,102,1200);
        var delayed=full(DHAN,3,3,1,98,1500);
        var raw=retained(State.EMPTY,3,delayed,good,impossible);
        price(raw,DHAN,102);
        assertEquals(good.delivery(),raw.selected().get(Product.PRICE).delivery());
        assertEquals(delayed.delivery(),raw.selected().get(Product.OI).delivery());
        var changed=full(DHAN,4,4,2,103,1500);
        var tie=retained(raw.next(),4,changed,delayed,good,impossible);
        price(tie,DHAN,103);
        assertEquals(changed.delivery(),tie.selected().get(Product.PRICE).delivery());
        var update=observation(DHAN,5,5,null,null,Kind.OI_ONLY,Map.of(OI,value(0)));
        var sparse=retained(tie.next(),5,update,changed,impossible);
        price(sparse,DHAN,103);
        assertEquals(0,sparse.selected().get(Product.OI).number(OI).intValueExact());
        assertEquals(T.plusSeconds(17),sparse.selected().get(Product.PRICE).expiresAt());
        assertEquals("CLOCK_UNAVAILABLE_OR_STALE",retained(sparse.next(),17,update,changed,impossible)
                .withheld().get(Product.PRICE));
        var invalid=full(DHAN,6,6,6,0,1600);
        assertEquals("INCOMPLETE_OR_INVALID",retained(sparse.next(),6,invalid,changed,impossible)
                .withheld().get(Product.PRICE));
    }

    @Test void timePassingDoesNotRepairAnImpossibleClockOrSupplyAMissingOne() {
        var future=full(DHAN,1,1,3,100,1);
        var clockless=observation(DHAN,2,2,null,null,Kind.LAST_PRICE,Map.of(PRICE,value(101)));
        var zero=observation(DHAN,3,3,null,null,Kind.OI_ONLY,Map.of(OI,value(0)));
        var none=retained(State.EMPTY,4,zero,clockless,future);
        assertEquals("CLOCK_UNAVAILABLE_OR_STALE",none.withheld().get(Product.PRICE));
        assertFalse(none.selected().containsKey(Product.PRICE));
        assertFalse(none.comparison().containsKey(DHAN));
        assertEquals(0,none.selected().get(Product.OI).number(OI).signum());
        var current=full(DHAN,4,4,4,104,10);
        var unknown=new MarketObservation(current.scope(),current.delivery(),current.kind(),current.shape(),
                new Clocks(T.plusSeconds(4),T.plusSeconds(6),null,null,T.plusSeconds(4)),current.fields(),null);
        assertEquals("STALE_OR_NOT_KNOWN",retained(none.next(),5,unknown,future).withheld().get(Product.PRICE));
        price(retained(none.next(),6,unknown,future),DHAN,104);
    }
}
