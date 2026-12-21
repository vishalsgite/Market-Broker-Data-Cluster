package com.marketdata.observation;

import com.marketdata.candle.model.MutableCandleBucket;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.common.models.DepthEntry;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.ingestion.parser.KiteObservationTest;
import com.marketdata.observation.MarketObservation.*;
import com.marketdata.observation.TemporalMarketState.*;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

import static com.marketdata.observation.MarketObservation.Field.*;
import static com.marketdata.observation.MarketObservation.Kind.*;
import static org.junit.jupiter.api.Assertions.*;

class ObservationStateTest {
    static final Instant START = Instant.parse("2026-12-15T05:00:00Z");
    static final UUID GEN = new UUID(1,2), MASTER = new UUID(2,3);
    // Synthetic NIFTY CE, exact expiry 2026-12-29, strike 25000. Never a broker identifier.
    static final Scope S = new Scope("FIXTURE",GEN,"NFO","NFO-OPT",257,new UUID(4,5),MASTER,
            LocalDate.of(2026,12,15),Role.LIVE);
    static Scalar v(long x) { return new Scalar(BigDecimal.valueOf(x)); }
    static Side book(int price) { return new Side(List.of(new DepthEntry(4,BigDecimal.valueOf(price),2))); }
    static MarketObservation msg(Scope scope, int frame, int source, Kind kind, Map<Field,Value> fields, Delivery old) {
        var id = new Delivery(scope.provider(),scope.generation(),frame,0,0);
        var receipt = START.plusSeconds(frame);
        return new MarketObservation(scope,id,kind,"synthetic/1",new Clocks(receipt,receipt.plusNanos(123),
                source < 0 ? null : START.plusSeconds(source), null, START.minusSeconds(300)),fields,old);
    }
    static MarketObservation msg(int frame, Kind kind, Map<Field,Value> fields) {
        return msg(S,frame,frame,kind,fields,null);
    }
    static TemporalMarketState assigned() {
        var state = new TemporalMarketState(1);
        state.assign(S);
        return state;
    }
    static List<MarketObservation> timeline() {
        return List.of(
            msg(1,FULL,Map.of(PRICE,v(125),VOLUME,v(10000),OI,v(50000),BIDS,book(124),ASKS,book(126))),
            msg(2,OI_ONLY,Map.of(OI,v(50300))),
            msg(3,LAST_PRICE,Map.of(PRICE,v(126))),
            msg(4,QUOTE,Map.of(PRICE,v(126),VOLUME,v(10500))),
            msg(5,OI_ONLY,Map.of(OI,v(0))),
            msg(6,FULL,Map.of(PRICE,v(127),VOLUME,v(11000),OI,v(700),BIDS,book(126),ASKS,book(128))),
            msg(S,7,2,OI_ONLY,Map.of(OI,v(51000)),null));
    }

    @Test
    void sevenCutsWithRealJournalAndCandle() throws Exception {
        try (var pg = EmbeddedPostgres.builder().start()) {
            var sql = new JdbcTemplate(pg.getPostgresDatabase());
            sql.execute(Files.readString(Path.of("src/main/resources/db/migration/V51__typed_market_observations.sql")));
            var json = new JacksonConfig().objectMapper();
            var journal = new ObservationJournal(sql,json);
            var live = assigned();
            long[][] expected = {
                {125,10000,50000,1,1,1,0}, {125,10000,50300,2,1,1,0},
                {126,10000,50300,2,1,2,0}, {126,10500,50300,2,1,3,500},
                {126,10500,0,5,1,3,500}, {127,11000,700,6,6,4,1000}, {127,11000,700,6,6,4,1000}};
            var bucket = new MutableCandleBucket(257,START,START.plusSeconds(60),TimeFrame.ONE_MINUTE);
            int i=0;
            for (var event : timeline()) {
                var prior=live.latest(S);
                var cut=event.clocks().knownAt();
                assertTrue(journal.append(event));
                assertFalse(journal.append(event));
                var update=live.apply(event);
                var current=update.state();
                var restart=new ObservationJournal(sql,json);
                assertEquals(prior,restart.asOf(S,cut.minusNanos(1)));
                assertEquals(current,restart.asOf(S,cut));
                assertEquals(event,json.readValue(json.writeValueAsBytes(event),MarketObservation.class));
                assertEquals(i==6?Result.LATE:Result.APPLIED,update.result());
                assertEquals(i==0||i==2||i==3||i==5,update.contributesPrice(cut,Duration.ofSeconds(1)));
                if(update.contributesPrice(cut,Duration.ofSeconds(1))) {
                    var price=(Scalar)event.fields().get(PRICE);
                    var volume=(Scalar)event.fields().get(VOLUME);
                    var oi=(Scalar)event.fields().get(OI);
                    bucket.updateWithTick(price.number(),volume==null?null:volume.number().longValueExact(),
                            oi==null?null:oi.number().longValueExact());
                } else assertFalse(event.fields().containsKey(PRICE));
                var e=expected[i++];
                assertEquals(v(e[0]),current.get(PRICE).value());
                assertEquals(v(e[1]),current.get(VOLUME).value());
                assertEquals(v(e[2]),current.get(OI).value());
                assertEquals(START.plusSeconds(e[3]),current.get(OI).origin().clocks().exchange());
                assertEquals(e[4],current.get(BIDS).origin().delivery().frame());
                assertEquals(e[4],current.get(ASKS).origin().delivery().frame());
                assertEquals(i!=e[3], current.get(OI).carriedBy(event));
                var bar=bucket.toImmutable(false);
                assertEquals(e[5],bar.tickCount());
                assertEquals(e[6],bar.volume());
                assertEquals(BigDecimal.valueOf(125),bar.open());
                assertEquals(BigDecimal.valueOf(125),bar.low());
                assertEquals(BigDecimal.valueOf(e[0]),bar.high());
                assertEquals(bar.high(),bar.close());
                assertEquals(i<6?50000L:700L,bar.openInterest());
                System.out.println("PROBE T"+i+" "+Arrays.toString(e)+" "+update.result());
            }
            assertThrows(IllegalStateException.class,()->journal.append(msg(5,OI_ONLY,Map.of(OI,v(111)))));
            assertEquals(7,sql.queryForObject("SELECT count(*) FROM typed_market_observations",Integer.class));
            var correction=msg(S,8,6,CORRECTION,Map.of(OI,v(682)),timeline().get(5).delivery());
            var withdraw=msg(S,9,6,WITHDRAWAL,Map.of(OI,new Missing(Presence.WITHDRAWN,"void")),correction.delivery());
            for(var m:List.of(correction,withdraw)) {
                assertTrue(journal.append(m));
                var u=live.apply(m);
                assertEquals(Result.APPLIED,u.result());
                assertFalse(u.contributesPrice());
                assertEquals(u.state(),journal.asOf(S,m.clocks().knownAt()));
            }
            assertEquals(Eligibility.WITHDRAWN,live.latest(S).get(OI).eligibility(START.plusSeconds(20),null));
            var recovered=new TemporalMarketState(1);
            recovered.restore(journal,S,START.plusSeconds(20));
            assertEquals(live.latest(S),recovered.latest(S));
            assertEquals(Result.REDELIVERY,recovered.accept(journal,timeline().getFirst()).result());
            var fresh=msg(21,OI_ONLY,Map.of(OI,v(712)));
            assertEquals(Result.APPLIED,recovered.accept(journal,fresh).result());
            assertEquals(recovered.latest(S),journal.asOf(S,fresh.clocks().knownAt()));
            var previous=recovered.latest(S);
            assertThrows(IllegalStateException.class,()->recovered.accept(journal,msg(21,OI_ONLY,Map.of(OI,v(713)))));
            sql.execute("ALTER TABLE typed_market_observations RENAME TO offline_fixture");
            assertThrows(org.springframework.dao.DataAccessException.class,
                    ()->recovered.accept(journal,msg(22,OI_ONLY,Map.of(OI,v(714)))));
            assertEquals(previous,recovered.latest(S));
        }
    }

    @Test
    void beforeFirstPriceAndTemporalAuthority() {
        var s=assigned();
        var first=msg(1,OI_ONLY,Map.of(OI,v(1001)));
        assertFalse(s.apply(first).contributesPrice());
        assertEquals(Result.REDELIVERY,s.apply(first).result());
        assertThrows(IllegalStateException.class,()->s.apply(msg(1,OI_ONLY,Map.of(OI,v(1002)))));
        s.apply(msg(2,OI_ONLY,Map.of(OI,v(1017))));
        s.apply(msg(3,PREVIOUS_OI,Map.of(PRIOR_OI,v(900))));
        s.apply(msg(4,PREVIOUS_CLOSE,Map.of(PRIOR_CLOSE,v(99))));
        assertEquals(3,s.latest(S).size());
        assertEquals(v(1017),s.latest(S).get(OI).value());
        var missing=msg(5,OI_ONLY,Map.of(OI,new Missing(Presence.PROVIDER_UNAVAILABLE,"unknown")));
        assertEquals(Result.NO_UPDATE,s.apply(missing).result());
        assertEquals(Result.INVALID,s.apply(msg(6,OI_ONLY,Map.of(OI,v(-1)))).result());
        var zero=msg(7,OI_ONLY,Map.of(OI,v(0)));
        assertEquals(Presence.PRESENT_ZERO,zero.presence(OI));
        assertEquals(Presence.ABSENT_BY_MODE,zero.presence(VOLUME));
        var cell=s.apply(zero).state().get(OI);
        var cut=zero.clocks().knownAt();
        assertEquals(Eligibility.NOT_KNOWN,cell.eligibility(cut.minusNanos(1),null));
        assertEquals(Eligibility.NO_BUDGET,cell.eligibility(cut,null));
        assertEquals(Eligibility.ELIGIBLE,cell.eligibility(cut,Duration.ofSeconds(1)));
        assertEquals(Eligibility.STALE,cell.eligibility(cut.plusSeconds(1),Duration.ofSeconds(1)));
        assertEquals(Result.FUTURE,s.apply(msg(S,8,9,OI_ONLY,Map.of(OI,v(5)),null)).result());
        var noClock=msg(S,9,-1,DEPTH,Map.of(BIDS,book(121)),null);
        assertEquals(Eligibility.UNKNOWN_AUTHORITY,s.apply(noClock).state().get(BIDS).eligibility(START.plusSeconds(10),null));
        assertEquals(Result.INVALID,s.apply(msg(10,OI_ONLY,Map.of(OI,new Scalar(new BigDecimal("9223372036854775808"))))).result());
    }

    @Test
    void validityAndSpecialists() {
        var s=assigned();
        assertEquals(Result.APPLIED,s.apply(msg(1,OHLC,Map.of(OPEN,v(100),HIGH,v(103),LOW,v(95)))).result());
        assertEquals(Result.INVALID,s.apply(msg(2,OHLC,Map.of(DAY_CLOSE,v(0)))).result());
        assertEquals(Result.NO_UPDATE,s.apply(msg(3,OHLC,Map.of(DAY_CLOSE,
                new Missing(Presence.PROVIDER_UNAVAILABLE,"fixture zero placeholder")))).result());
        assertEquals(Result.INVALID,s.apply(msg(4,OHLC,Map.of(HIGH,v(94),LOW,v(95)))).result());
        assertEquals(Result.APPLIED,s.apply(msg(5,OHLC,Map.of(OPEN,v(100),HIGH,v(103),LOW,v(95),DAY_CLOSE,v(98)))).result());
        assertEquals(Result.APPLIED,s.apply(msg(6,FULL,Map.of(PRICE,v(100),VOLUME,v(10),SETTLEMENT,v(90),PRIOR_CLOSE,v(94)))).result());
        assertEquals(Result.VOLUME_DECREASE,s.apply(msg(7,QUOTE,Map.of(PRICE,v(101),VOLUME,v(9)))).result());
        assertEquals(v(100),s.latest(S).get(PRICE).value());
        for(var item:List.of(msg(8,AUCTION,Map.of(INDICATION,v(123))),msg(9,STATUS,Map.of(MARKET_STATUS,new Text("closed"))),
                msg(10,OPTION_CHAIN,Map.of(CHAIN,new Text("synthetic-snapshot-reference"))),
                msg(11,DEPTH,Map.of(ASKS,book(104))),msg(12,UNSUPPORTED,Map.of(REASON,new Text("unsupported")))))
            assertFalse(s.apply(item).contributesPrice());
        assertThrows(IllegalArgumentException.class,()->msg(13,OI_ONLY,Map.of(PRICE,v(100))));
        assertThrows(IllegalArgumentException.class,()->msg(14,HISTORICAL,Map.of(PRICE,v(100))));
        assertEquals(Presence.NOT_APPLICABLE,msg(15,INDEX,Map.of(PRICE,v(100))).presence(VOLUME));
        assertFalse(msg(16,OHLC,Map.of(HIGH,v(100))).sameBusinessState(msg(17,OHLC,Map.of(HIGH,v(101)))));
    }

    @Test
    void independentReferenceReducer() {
        var s=assigned();
        var random=new Random(270215L);
        long expectedOi=0, expectedVolume=0, expectedPrice=0;
        int accepted=0;
        for(int i=1;i<=5000;i++) {
            int op=i==1?0:random.nextInt(7);
            long price=100+random.nextInt(100), oi=random.nextInt(101);
            var m=switch(op) {
                case 0 -> msg(i,FULL,Map.of(PRICE,v(price),VOLUME,v(expectedVolume+1),OI,v(oi)));
                case 1 -> msg(i,OI_ONLY,Map.of(OI,v(0)));
                case 2 -> msg(i,LAST_PRICE,Map.of(PRICE,v(price)));
                case 3 -> msg(i,OI_ONLY,Map.of(OI,v(-1)));
                case 4 -> msg(i,OI_ONLY,Map.of(OI,new Missing(Presence.UNKNOWN,"fixture")));
                case 5 -> msg(i,QUOTE,Map.of(PRICE,v(price),VOLUME,v(expectedVolume+1)));
                default -> msg(S,i,0,OI_ONLY,Map.of(OI,v(oi)),null);
            };
            var expected=switch(op) {
                case 3 -> Result.INVALID;
                case 4 -> Result.NO_UPDATE;
                case 6 -> Result.LATE;
                default -> Result.APPLIED;
            };
            if(op==0||op==5)expectedVolume++;
            if(op==0||op==2||op==5)expectedPrice=price;
            if(op==0||op==1)expectedOi=op==0?oi:0;
            var update=s.apply(m);
            assertEquals(expected,update.result(),"seed 270215 step "+i);
            if(expected==Result.APPLIED)accepted++;
            assertEquals(v(expectedOi),update.state().get(OI).value());
            assertEquals(v(expectedVolume),update.state().get(VOLUME).value());
            assertEquals(v(expectedPrice),update.state().get(PRICE).value());
        }
        System.out.println("PROBE generated=5000 seed=270215 applied="+accepted+" other="+(5000-accepted));
    }

    @Test
    void isolationCapacityAndConcurrency() throws Exception {
        var state=new TemporalMarketState(2);
        state.assign(S);
        var other=new Scope("SHADOW",GEN,S.venue(),S.segment(),257,S.canonical(),MASTER,S.session(),Role.SHADOW);
        state.assign(other);
        var history=new Scope("SHADOW",GEN,S.venue(),S.segment(),257,S.canonical(),MASTER,S.session(),Role.HISTORICAL);
        assertThrows(IllegalStateException.class,()->state.assign(history));
        var shadow=msg(other,1,1,FULL,Map.of(OI,v(33),VOLUME,v(54),PRICE,v(130)),null);
        assertFalse(state.apply(shadow).contributesPrice());
        try(var workers=Executors.newFixedThreadPool(4)) {
            var tasks=new ArrayList<Future<?>>();
            for(int j=1;j<=500;j++) {
                int i=j;
                tasks.add(workers.submit(()->state.apply(msg(i,OI_ONLY,Map.of(OI,v(i))))));
            }
            for(var task:tasks)task.get(10,TimeUnit.SECONDS);
        }
        assertEquals(v(500),state.latest(S).get(OI).value());
        assertEquals(v(33),state.latest(other).get(OI).value());
        assertThrows(UnsupportedOperationException.class,()->state.latest(other).clear());
        assertThrows(UnsupportedOperationException.class,()->book(1).levels().clear());
        state.retire(other);
        assertThrows(IllegalStateException.class,()->state.apply(shadow));
        state.assign(history);
        assertFalse(state.apply(msg(history,2,2,HISTORICAL,Map.of(PRICE,v(145)),null)).contributesPrice());
        assertFalse(state.latest(S).containsKey(PRICE));
        state.retire(S);
        for(var next:List.of(new Scope("FIXTURE",GEN,S.venue(),S.segment(),257,S.canonical(),MASTER,S.session().plusDays(1),Role.LIVE),
                new Scope("FIXTURE",GEN,S.venue(),S.segment(),257,new UUID(90,1),new UUID(8,9),S.session(),Role.LIVE),
                new Scope("FIXTURE",new UUID(9,10),S.venue(),S.segment(),257,S.canonical(),MASTER,S.session(),Role.LIVE))) {
            state.assign(next);
            assertTrue(state.latest(next).isEmpty());
            assertThrows(IllegalStateException.class,()->state.apply(timeline().getFirst()));
            state.retire(next);
        }
    }

    @Test
    void realQuoteProjection() {
        for(int size:new int[]{8,28,32,44,184,188}) {
            var t=KiteObservationTest.tick(KiteObservationTest.frame(size));
            var wire=t.wireObservation();
            var scope=new Scope("KITE",wire.delivery().generation(),"NSE","TEST",257,S.canonical(),MASTER,
                    LocalDate.of(2025,6,15),Role.LIVE);
            assertThrows(IllegalArgumentException.class,()->TickObservationAdapter.project(t,scope,t.systemIngressTimestamp()));
            var w=new com.marketdata.common.models.WireObservation(wire.protocol(),MASTER,wire.packetIndex(),wire.fields(),wire.delivery());
            var bound=new com.marketdata.common.models.NormalizedTick(257,t.systemIngressTimestamp(),t.lastPrice(),
                    t.lastTradedQuantity(),t.totalVolume(),t.averagePrice(),t.openInterest(),t.oiDayHigh(),t.oiDayLow(),
                    t.exchangeTimestamp(),t.timestampSource(),t.marketDepth(),t.totalBuyQuantity(),t.totalSellQuantity(),
                    t.lastTradedTimestamp(),w);
            var m=TickObservationAdapter.project(bound,scope,t.systemIngressTimestamp().plusSeconds(5));
            assertEquals(wire.delivery(),m.delivery());
            assertEquals(size>=184,m.fields().containsKey(OI));
            assertEquals(size>=44,m.fields().containsKey(VOLUME));
            assertEquals(size>=184,m.fields().containsKey(ASKS));
            assertEquals(size==32||size>=184,m.clocks().exchange()!=null);
            assertEquals(size==28||size==32,m.fields().containsKey(INDEX_CHANGE));
            assertFalse(m.fields().containsKey(DAY_CLOSE));
        }
    }

    @Test
    void scopeAndClockMutations() {
        var a=timeline().getFirst();
        for (var f:List.of(PRICE,OPEN,HIGH,LOW,DAY_CLOSE,PRIOR_CLOSE,LAST_QUANTITY,AVERAGE,OI,PRIOR_OI,
                VOLUME,BUY_TOTAL,SELL_TOTAL,OI_HIGH,OI_LOW,BIDS,ASKS)) {
            var changed=new EnumMap<Field,Value>(Field.class);
            changed.putAll(a.fields());
            changed.put(f,f==BIDS||f==ASKS?book(123):v(77));
            assertFalse(a.sameBusinessState(msg(1,FULL,changed)),f.toString());
        }
        var repeat=msg(2,FULL,a.fields());
        assertNotEquals(a.delivery(),repeat.delivery());
        var delayed=new MarketObservation(S,repeat.delivery(),FULL,a.shape(),
                new Clocks(START.plusSeconds(500),START.plusSeconds(510),START.plusSeconds(1),null,
                        START.minusSeconds(300)),a.fields(),null);
        assertTrue(a.sameBusinessState(delayed));
        var state=assigned();
        assertEquals(Eligibility.STALE,state.apply(delayed).state().get(BIDS)
                .eligibility(START.plusSeconds(510),Duration.ofSeconds(30)));
        var next=new MarketObservation(S,new Delivery(S.provider(),GEN,3,0,0),DEPTH,"synthetic",
                new Clocks(START.plusSeconds(511),START.plusSeconds(511),null,START.plusSeconds(510),
                        START.minusSeconds(300)),Map.of(BIDS,book(122)),null);
        assertEquals(Eligibility.ELIGIBLE,state.apply(next).state().get(BIDS)
                .eligibility(START.plusSeconds(511),Duration.ofSeconds(2)));
        assertEquals(Result.REVISION_MISMATCH,state.apply(msg(S,4,1,CORRECTION,Map.of(OI,v(345)),a.delivery())).result());
        var open=msg(1,OHLC,Map.of(OPEN,v(120)));
        var another=assigned();
        another.apply(open);
        assertTrue(another.apply(msg(S,2,1,CORRECTION,Map.of(OPEN,v(119)),open.delivery())).state().get(OPEN).corrected());
    }

    @Test
    void packetOrderBeatsQueueOrderForTiedCandle() {
        var bucket=new MutableCandleBucket(257,START,START.plusSeconds(60),TimeFrame.ONE_MINUTE);
        assertTrue(bucket.tryUpdateWithTick(BigDecimal.valueOf(12002,2),null,null,START,START,new Delivery("FIXTURE",GEN,1,1,0)));
        assertTrue(bucket.tryUpdateWithTick(BigDecimal.valueOf(12001,2),null,null,START,START,new Delivery("FIXTURE",GEN,1,0,0)));
        assertEquals(BigDecimal.valueOf(12001,2),bucket.toImmutable(false).open());
        assertEquals(BigDecimal.valueOf(12002,2),bucket.getClose());
    }
}
