package com.marketdata.historical.coverage;

import com.marketdata.calendar.model.*;
import com.marketdata.calendar.provider.NseHolidayProvider;
import com.marketdata.calendar.repository.TradingCalendarRepository;
import com.marketdata.calendar.resolver.*;
import com.marketdata.calendar.service.*;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.reconstruction.SessionBuckets;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.file.*;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import java.util.stream.IntStream;

import static com.marketdata.calendar.model.MarketSegment.*;
import static com.marketdata.calendar.service.ContractSessions.Status.*;
import static com.marketdata.candle.model.TimeFrame.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ContractSessionsTest {
    static final LocalDate DATE=LocalDate.of(2026,12,8);
    static final Instant OPEN=Instant.parse("2026-12-08T03:45:00Z");
    static final Instant CLOSE=OPEN.plusSeconds(375*60);
    static final UUID FIRST=new UUID(1,1);
    final TradingCalendarRepository repo=mock(TradingCalendarRepository.class);
    final TradingDayCalculator days=new TradingDayCalculator(repo);
    final MarketSessionResolver state=new MarketSessionResolver(days,repo);
    final TradingCalendarService calendar=new TradingCalendarServiceImpl(repo,null,days,null,state,null,Clock.systemUTC());

    @Test void mixedTradingDateAndAllFrames() throws Exception {
        try(var pg=EmbeddedPostgres.builder().start()) {
            var db=new JdbcTemplate(pg.getPostgresDatabase());
            setup(db);
            var service=new ContractSessions(calendar,repo,db,Set.of("NIFTY"));
            var ledger=mock(CoverageLedgerRepository.class);
            var coverage=new HistoricalCoverageGapDetectionService(days,calendar,ledger,.90);
            ReflectionTestUtils.setField(coverage,"sessions",service);
            var cut=Instant.now();
            assertEquals(DATE,service.firstLiveExpiry(DATE,CLOSE.minusNanos(1)));
            assertEquals(DATE.plusDays(1),service.firstLiveExpiry(DATE,CLOSE));
            for(int i=1;i<=7;i++) {
                var schedule=service.at(DATE,(long)i,null,cut);
                boolean extended=i==3 || i==4;
                boolean derivative=i>=2 && i<=5;
                int count=extended?390:375;
                assertEquals(new UUID(1,i),schedule.canonical());
                assertEquals(OPEN,schedule.open());
                assertEquals(OPEN.plusSeconds(count*60L),schedule.close());
                for (int second:new int[]{-1,0,22499,22500,22501,22800,23399,23400,23401,86400}) {
                    var time=OPEN.plusSeconds(second);
                    assertEquals(second>=0 && second<count*60,schedule.permits(time,time.plusSeconds(1)));
                }
                if (i==2 || i==5) assertEquals(CLOSE.minusSeconds(1800),schedule.settlementReferenceStart());
                if (i==7) assertEquals(CLOSE.plusSeconds(600),schedule.auctionEnd());
                for(TimeFrame frame:TimeFrame.values()) {
                    if(frame==ONE_DAY) continue;
                    int width=frame.getSeconds()/60;
                    var entries=IntStream.iterate(0,k->k<count,k->k+width).mapToObj(k->OPEN.plusSeconds(k*60)).toList();
                    when(ledger.countCandlesForDay(i,frame,DATE)).thenReturn(CandleDayCount.observed(entries));
                    var outcome=coverage.reconcileDay(i,"fixture",derivative,frame,DATE);
                    assertEquals(CoverageStatus.COMPLETE,outcome.status());
                    assertEquals(entries.size(),outcome.expectedCandleCount());
                    assertEquals(count%width==0 ? SessionBuckets.Alignment.FULL : SessionBuckets.Alignment.PARTIAL,
                            SessionBuckets.check(schedule.hours(),frame,entries.getLast()));
                }
                when(ledger.countCandlesForDay(i,ONE_MINUTE,DATE)).thenReturn(CandleDayCount.observed(
                        IntStream.range(0,extended?375:390).mapToObj(k->OPEN.plusSeconds(k*60L)).toList()));
                assertEquals(CoverageStatus.PARTIAL,coverage.reconcileDay(i,"fixture",derivative,ONE_MINUTE,DATE).status());
            }
            assertThrows(ContractSessions.MissingTerms.class,()->service.at(DATE,99L,null,cut));
            assertThrows(ContractSessions.MissingTerms.class,()->service.at(DATE,1L,new UUID(1,2),cut));
            assertEquals(LocalTime.of(15,40),calendar.getSessionWindow(DATE.minusDays(4),NSE_FNO).tradingEnd());
            assertEquals(LocalTime.of(15,30),calendar.getSessionWindow(LocalDate.of(2026,7,31),NSE_FNO).tradingEnd());
            assertFalse(calendar.getSessionWindow(DATE.minusDays(2),NSE_FNO).isTradingDay());
            assertEquals(MarketSessionState.REGULAR_TRADING,state.resolveCurrentState(CLOSE.atZone(ZoneOffset.UTC),NSE_FNO));
            assertEquals(MarketSessionState.POST_CLOSE,state.resolveCurrentState(CLOSE.plusSeconds(900).atZone(ZoneOffset.UTC),NSE_FNO));
            var source=new NseHolidayProvider();
            assertTrue(source.fetchOfficialHolidays(2026).stream().anyMatch(h->h.holidayDate().equals(LocalDate.of(2026,1,15))));
            assertEquals(2,source.fetchSpecialSessions(2026).size());
        }
    }

    @Test void auctionScheduleIsNotAnIndexTradeOrAConstituentGrant() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start()) {
            var db=new JdbcTemplate(pg.getPostgresDatabase());
            setup(db);
            var service=new ContractSessions(calendar,repo,db,Set.of("NIFTY"));
            var cut=Instant.now();
            for (long token:List.of(1L,6L)) {
                assertNull(service.at(DATE,token,null,cut).auctionEnd());
                assertNull(service.at(DATE,token,null,cut).confirmationEnd());
            }
            var earlier=DATE.minusDays(4);
            var at=Instant.parse("2026-12-04T09:50:00Z");
            db.execute("UPDATE kite_contract_vintage SET valid_from='2026-12-01', available_at='2026-12-01' WHERE instrument_token=7");
            assertEquals(UNCERTAIN,service.at(earlier,7L,null,cut).status(at,at.plusSeconds(60)));
            assertEquals(ContractSessions.Auction.UNCONFIRMED,service.at(DATE,7L,null,cut).auction());
            db.execute("INSERT INTO market_reviewer VALUES(session_user,'exchange-fixture','STATUS')");
            db.update("""
                INSERT INTO market_day_revision(id,day,canonical,source,evidence,state,opens,closes,auction_end,confirmation_end)
                VALUES (?,?,?,'exchange-fixture','CAS security file','SCHEDULED','09:15','15:15','15:30','15:35')
                """,UUID.randomUUID(),earlier,new UUID(1,7));
            var cas=service.at(earlier,7L,null,Instant.now());
            assertEquals(ContractSessions.Auction.SCHEDULED,cas.auction());
            assertEquals(CLOSED,cas.status(at,at.plusSeconds(60)));
            assertEquals(UNCERTAIN,service.at(earlier,7L,null,cut).status(at,at.plusSeconds(60)));
        }
    }

    @Test void noScheduledBucketsIsDifferentFromMissingOrUncertain() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start()) {
            var db=new JdbcTemplate(pg.getPostgresDatabase());
            setup(db);
            var service=new ContractSessions(calendar,repo,db,Set.of("NIFTY"));
            var ledger=mock(CoverageLedgerRepository.class);
            var coverage=new HistoricalCoverageGapDetectionService(days,calendar,ledger,.90);
            ReflectionTestUtils.setField(coverage,"sessions",service);
            when(ledger.countCandlesForDay(1,ONE_MINUTE,DATE)).thenReturn(CandleDayCount.EMPTY);
            assertEquals(CoverageStatus.MISSING,coverage.reconcileDay(1,"spot",false,ONE_MINUTE,DATE).status());
            db.execute("INSERT INTO market_reviewer VALUES(session_user,'exchange-fixture','STATUS')");
            var incident=UUID.randomUUID();
            var notice=UUID.randomUUID();
            status(db,incident,notice,null,"NO_TRADE",OPEN,CLOSE);
            var excluded=coverage.reconcileDay(1,"spot",false,ONE_MINUTE,DATE);
            assertEquals(0,excluded.expectedCandleCount());
            assertEquals(CoverageStatus.COMPLETE,excluded.status());
            assertEquals(CONFIRMED_NO_TRADE,service.at(DATE,1L,null,Instant.now()).status(OPEN,CLOSE));
            status(db,incident,UUID.randomUUID(),notice,"WITHDRAW",OPEN,CLOSE);
            assertEquals(UNCERTAIN,service.at(DATE,1L,null,Instant.now()).status(OPEN,CLOSE));
            assertEquals(CoverageStatus.MISSING,coverage.reconcileDay(1,"spot",false,ONE_MINUTE,DATE).status());
        }
    }

    private static void setup(JdbcTemplate db) throws Exception {
        // Exact V62 query columns. MarketReviewTest independently runs real V62 with populated masters.
        db.execute("""
                CREATE TABLE gateway_execution(owner_id uuid PRIMARY KEY,fenced_at timestamptz);
                CREATE TABLE canonical_instruments(canonical_instrument_id uuid PRIMARY KEY);
                CREATE TABLE kite_contract_vintage(canonical_instrument_id uuid,instrument_token bigint,
                   instrument_class text,underlying text,expiry_date date,exchange text,lot_size int,tick_size numeric,
                   strike_price numeric, option_type text,available_at timestamptz,valid_from timestamptz,valid_to timestamptz)
                """);
        for(String name:List.of("V60__candle_coverage_evidence","V67__market_evidence"))
            db.execute(Files.readString(Path.of("src/main/resources/db/migration/"+name+".sql")));
        int i=0;
        for(String type:List.of("INDEX","OPTION","OPTION","FUTURE","FUTURE","INDEX","EQUITY")) {
            i++;
            var uuid=new UUID(1,i);
            boolean fo=i>=2 && i<=5;
            db.update("INSERT INTO canonical_instruments VALUES(?)",uuid);
            db.update("""
                   INSERT INTO kite_contract_vintage VALUES (?,?,?,?,?,?,50,.05,?,?,? ,?,NULL)
                   """,uuid,i,type,i==6?"INDIA VIX":"NIFTY",fo?DATE.plusDays(i==2||i==5?0:21):null,
                    fo?"NFO":"NSE",type.equals("OPTION")?25000:null,type.equals("OPTION")?"CE":null,
                    Timestamp.from(OPEN.minusSeconds(60)),Timestamp.from(OPEN.minusSeconds(60)));
        }
    }

    @Test void scopedHaltsCorrectionsAndCalendarCutsSurviveReopen() throws Exception {
        try(var pg=EmbeddedPostgres.builder().start()) {
            var db=new JdbcTemplate(pg.getPostgresDatabase());
            setup(db);
            var service=new ContractSessions(calendar,repo,db,Set.of("NIFTY"));
            var incident=UUID.randomUUID();
            var halt=UUID.randomUUID();
            var start=OPEN.plusSeconds(180);
            var end=start.plusSeconds(120);
            var initial=Instant.now();
            assertThrows(org.springframework.dao.DataAccessException.class,()->status(db,incident,halt,null,"HALT",start,null));
            db.execute("INSERT INTO market_reviewer VALUES(session_user,'exchange-fixture','STATUS')");
            assertThrows(org.springframework.dao.DataAccessException.class,()->status(db,incident,UUID.randomUUID(),halt,"RESUME",start,end));
            status(db,incident,halt,null,"HALT",start,null);
            var during=Instant.now();
            assertEquals(SCHEDULED,service.at(DATE,1L,null,initial).status(start,end));
            assertEquals(HALTED,service.at(DATE,1L,null,during).status(end,end.plusSeconds(1)));
            assertEquals(SCHEDULED,service.at(DATE,6L,null,during).status(start,end));
            var resume=UUID.randomUUID();
            status(db,incident,resume,halt,"RESUME",start,end);
            assertThrows(org.springframework.dao.DataAccessException.class,()->status(db,incident,UUID.randomUUID(),halt,"RESUME",start,end));
            var restored=Instant.now();
            var ledger=mock(CoverageLedgerRepository.class);
            var gaps=new HistoricalCoverageGapDetectionService(days,calendar,ledger,.9);
            ReflectionTestUtils.setField(gaps,"sessions",service);
            var minutes=IntStream.range(0,375).filter(k->k!=3&&k!=4).mapToObj(k->OPEN.plusSeconds(60L*k)).toList();
            when(ledger.countCandlesForDay(1,ONE_MINUTE,DATE)).thenReturn(CandleDayCount.observed(minutes));
            assertEquals(CoverageStatus.COMPLETE,gaps.reconcileDay(1,"spot",false,ONE_MINUTE,DATE).status());
            var corrected=UUID.randomUUID();
            status(db,incident,corrected,resume,"CORRECT",start,end.plusSeconds(60));
            assertEquals(CoverageStatus.PARTIAL,gaps.reconcileDay(1,"spot",false,ONE_MINUTE,DATE).status());
            status(db,incident,UUID.randomUUID(),corrected,"WITHDRAW",start,end.plusSeconds(60));
            var reopened=new ContractSessions(calendar,repo,new JdbcTemplate(pg.getPostgresDatabase()),Set.of("NIFTY"));
            assertEquals(UNCERTAIN,reopened.at(DATE,1L,null,Instant.now()).status(start,end));
            assertEquals(SCHEDULED,reopened.at(DATE,1L,null,restored).status(end,end.plusSeconds(60)));
            assertEquals(HALTED,reopened.at(DATE,1L,null,restored).status(start,end));
            assertEquals(4,db.queryForObject("SELECT count(*) FROM market_notice",Integer.class));
            db.update("""
                INSERT INTO market_day_revision(id,day,canonical,source,evidence,state,opens,closes)
                VALUES (?,?,?,'exchange-fixture','short session','SCHEDULED','09:15','13:00')
                """,UUID.randomUUID(),DATE,FIRST);
            assertEquals(OPEN.plusSeconds(225*60),service.at(DATE,1L,null,Instant.now()).close());
            assertEquals(CLOSE,service.at(DATE,1L,null,restored).close());
        }
    }

    private static void status(JdbcTemplate db,UUID incident,UUID event,UUID predecessor,String action,
                               Instant start,Instant end) {
        db.update("""
            INSERT INTO market_status(event_id,incident,predecessor,source,evidence,segment,canonical,
               action,event_at,received_at,starts_at,ends_at)
            VALUES (?,?,?,'exchange-fixture','signed bulletin','NSE_EQUITY',?,?,?,clock_timestamp(),?,?)
            """,event,incident,predecessor,FIRST,action,Timestamp.from(end==null?start:end),
                Timestamp.from(start),end==null?null:Timestamp.from(end));
    }
}
