package com.marketdata.historical.archive;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.dhan.HybridHistory;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.model.*;
import com.marketdata.instrument.canonical.HistoricalContracts;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import static com.marketdata.historical.archive.ArchiveVintageTest.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.util.ReflectionTestUtils.invokeMethod;

public class DualCharts {
    static final UUID REF = key("NFO|NFO-OPT|OPTION|NIFTY|2027-01-05|25000|CE|NIFTY2027010525000CE");
    static final HistoricalInterval MIN = HistoricalInterval.MINUTE;
    static UUID key(String value) {
        return UUID.nameUUIDFromBytes(value.getBytes(StandardCharsets.UTF_8));
    }
    static UUID event(String provider,Instant start) {
        return key(REF+"|"+provider+"|MINUTE|"+start+"|S1-HISTORICAL-BACKFILL|0");
    }
    static BigDecimal d(String s) {return new BigDecimal(s);}
    static HistoricalCandleRecord candle(String p,Instant t,Long oi,boolean second) {
        return new HistoricalCandleRecord(TOKEN,t,t.plusSeconds(60),MIN,
            d(second?"101.30":"100.15"),d(second?"111.45":"110.25"),
            d(second?"91.55":"90.20"),d(second?"103.50":"102.25"),second?5007:5000,oi,p);
    }
    static HybridHistory charts(Lab f,HistoricalContracts history,String provider) {
        var defaults=HistoricalTestProperties.create();
        boolean dhan=provider.equals("dhan");
        var app=new ApplicationProperties(new ApplicationProperties.Provider(provider,defaults.provider().kite(),
            dhan?new ApplicationProperties.Dhan(true,"synthetic","SECOND","UNIX_1970","EXCLUSIVE","Asia/Kolkata",2,
                false,"","",0,0,"","",false):defaults.provider().dhan()),
            defaults.ingestion(),defaults.buffer(),defaults.health(),new ApplicationProperties.Historical(
                true,"minute",new ApplicationProperties.Underlying(true),new ApplicationProperties.Options(true,List.of("NIFTY")),
                new ApplicationProperties.Futures(true),new ApplicationProperties.Backfill(50,2,3,2)));
        assertTrue(app.isDhanHistoricalConfigurationValid());
        return new HybridHistory(f.db,history,new com.marketdata.config.application.JacksonConfig().objectMapper(),app);
    }
    static void leg(HybridHistory.Leg leg,HistoricalCandleRecord expected) {
        var row=leg.original();
        assertEquals("AVAILABLE",leg.status());
        assertEquals(event(expected.sourceProvider(),expected.bucketStartTime()),leg.event());
        assertEquals(expected.sourceProvider(),row.provider());
        assertEquals(REF.toString(),row.canonicalInstrumentId());
        assertEquals(TOKEN,row.providerInstrumentToken());
        assertEquals("NFO",row.exchange());
        assertEquals("NFO-OPT",row.segment());
        assertEquals("NIFTY2027010525000CE",row.tradingSymbol());
        assertEquals(70,leg.authority().instrument().lotSize());
        assertEquals(0,d("0.05").compareTo(leg.authority().instrument().tickSize()));
        assertEquals(expected.bucketStartTime(),row.bucketStartTime());
        assertEquals(expected.bucketEndTime(),row.bucketEndTime());
        assertEquals(0,expected.open().compareTo(row.open()));
        assertEquals(0,expected.high().compareTo(row.high()));
        assertEquals(0,expected.low().compareTo(row.low()));
        assertEquals(0,expected.close().compareTo(row.close()));
        assertEquals(expected.volume(),row.volume());
        assertEquals(expected.openInterest(),row.openInterest());
        assertEquals(0,row.archiveSequence());
        assertNull(row.knownAt());
    }
    static void publish(Lab f, HistoricalCandleRecord b){
        var id=key("JOB:"+b.sourceProvider()+b.bucketStartTime());
        f.publisher.publishCandleOrThrow(b,id,CHUNK);
        f.publisher.publishCandleOrThrow(b,id,CHUNK);
    }
    public static void main(String[] args) throws Exception {
        try(var f=new Lab()){
            HistoricalContracts history=invokeMethod(ArchiveVintageTest.class,"upgrade",f);
            UUID run=invokeMethod(ArchiveVintageTest.class,"snapshot",f,START.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate(),false);
            long activation=f.db.queryForObject("SELECT min(activation) FROM kite_master_activation",Long.class);
            var left=charts(f,history,"kite");
            var right=charts(f,history,"dhan");
            var k=candle("KITE",START,0L,false);
            var d=candle("DHAN",START,773L,true);
            publish(f,k);
            assertThrows(IllegalStateException.class,()->publish(f,d));
            var missing=right.fixed(TOKEN,REF,MIN,START,true,null);
            assertEquals("NO_RETAINED_BUCKET",missing.status());
            assertNull(missing.selectedEvent());
            assertEquals("ONE_SOURCE",left.fixed(TOKEN,REF,MIN,START,true,null).status());
            for(int id=112;id<=118;id++){
                int nativeId=id;
                assertThrows(org.springframework.dao.DataAccessException.class,()->
                    invokeMethod(ArchiveVintageTest.class,"approve",f,activation,run,nativeId,START,SWITCH));
            }
            invokeMethod(ArchiveVintageTest.class,"approve",f,activation,run,111,START.minusSeconds(120),SWITCH);
            publish(f,d);
            var x=left.fixed(TOKEN,REF,MIN,START,true,null);
            var y=right.fixed(TOKEN,REF,MIN,START,true,null);
            for(var comparison:List.of(x,y)){
                assertEquals("PROVIDER_DIFFERENCE",comparison.status());
                leg(comparison.kite(),k);
                leg(comparison.dhan(),d);
                assertEquals("111",comparison.dhan().authority().bindings().getFirst().securityId());
                assertFalse(comparison.analyticsEligible());
            }
            assertEquals(event("KITE",START),x.selectedEvent());
            assertEquals(event("DHAN",START),y.selectedEvent());
            assertNotEquals(x.selectedEvent(),y.selectedEvent());
            var replay=right.fixed(TOKEN,REF,MIN,START,true,x.selectedEvent());
            assertEquals("REPLAY",replay.purpose());
            assertEquals(x.selectedEvent(),replay.selectedEvent());
            assertEquals("UNRELATED_REVISION",left.fixed(TOKEN,REF,MIN,START,true,new UUID(4,44)).status());
            assertEquals(2,f.db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
            System.out.printf("PASS HYB-22 canonical=%s Kite=%s Dhan=%s source choice and explicit replay fenced. 4 offers -> 2 intents. 7 incompatible approvals denied.%n",REF,x.selectedEvent(),y.selectedEvent());

            var b=START.plusSeconds(60);
            publish(f,candle("KITE",b,0L,false));
            publish(f,candle("DHAN",b,17L,false));
            assertEquals("PROVIDER_DIFFERENCE",left.fixed(TOKEN,REF,MIN,b,true,null).status());
            var c=START.minusSeconds(60);
            publish(f,candle("KITE",c,0L,false));
            publish(f,candle("DHAN",c,null,false));
            var noOi=right.fixed(TOKEN,REF,MIN,c,true,null);
            assertEquals("OI_UNAVAILABLE",noOi.status());
            assertNull(noOi.selectedEvent());
            assertNull(noOi.dhan().original().openInterest());
            assertEquals(0L,noOi.kite().original().openInterest());
            assertEquals(event("DHAN",c),right.fixed(TOKEN,REF,MIN,c,false,null).selectedEvent());

            // Simulate a retained but misbound payload. It must never become the preferred result.
            var t=START.minusSeconds(120);
            publish(f,candle("KITE",t,0L,false));
            var old=y.dhan().original();
            var bad=new HistoricalArchiveRecord(old.schemaVersion(),new UUID(3,4),REF.toString(),"DHAN",TOKEN,
                old.exchange(),old.segment(),"NIFTY2027010525000PE",MIN.name(),t,t.plusSeconds(60),old.open(),
                old.high(),old.low(),old.close(),old.volume(),old.openInterest(),JOB,CHUNK,Instant.now(),old.sourceSystem(),0);
            f.outbox.insertPending(bad);
            var denied=right.fixed(TOKEN,REF,MIN,t,false,null);
            assertEquals("MISSING_ORIGINAL_AUTHORITY",denied.status());
            assertNull(denied.selectedEvent());
            assertNull(denied.dhan().authority());
            assertEquals(event("KITE",t),left.fixed(TOKEN,REF,MIN,t,false,null).selectedEvent());
            assertEquals(8,f.db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));
            System.out.println("PASS HYB-22 only OI differed 0 vs 17. Missing required OI withheld. Wrong-side retained record denied. 8 archival rows over 4 buckets, no analytical promotion.");
        }
    }
}
