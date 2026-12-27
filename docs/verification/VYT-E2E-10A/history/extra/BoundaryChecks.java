package com.marketdata.historical.dhan;

import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.client.*;
import com.marketdata.historical.model.*;
import com.marketdata.historical.rateLimit.HistoricalRateLimiter;
import com.marketdata.instrument.canonical.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zerodhatech.models.HistoricalData;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.util.ReflectionTestUtils.*;

public class BoundaryChecks {
    private static final Instant START = Instant.parse("2024-01-02T03:45:00Z");
    private static final ZoneId IST = ZoneId.of("Asia/Kolkata");
    private static final DateTimeFormatter WIRE = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss",Locale.ROOT).withZone(IST);

    public static void main(String[] args) {
        kiteHistory();
        dhanHistory();
    }

    static void kiteHistory() {
        var auth = mock(BrokerSessionClient.class);
        when(auth.current()).thenReturn(Optional.of(new BrokerSessionClient.Credentials("fixture","synthetic",1,UUID.randomUUID())));
        var history = mock(HistoricalContracts.class);
        var original = mock(CanonicalInstrument.class);
        when(original.canonicalInstrumentId()).thenReturn(new UUID(1,1));
        var other = mock(CanonicalInstrument.class);
        when(other.canonicalInstrumentId()).thenReturn(new UUID(1,2));
        boolean[] rotated = {false};
        when(history.resolve(eq(ProviderName.KITE),eq(12345L),any(),any())).thenAnswer(call ->
            Optional.of(new HistoricalContracts.Selection(rotated[0] ? other : original,null,List.of())));
        var count = new int[1];
        var client = new KiteHistoricalClientImpl(auth,mock(HistoricalRateLimiter.class),
            HistoricalTestProperties.create(), (session,from,to,token,interval,continuous,oi)->{
                count[0]++;
                rotated[0]=true;
                var response = new HistoricalData();
                response.dataArrayList=new ArrayList<>();
                return response;
            });
        setField(client,"vintages",history);
        var midnight = START.atZone(IST).toLocalDate().atStartOfDay(IST).toInstant();
        var invalid = assertThrows(HistoricalClientException.class,()->client.fetchCandles(12345L,midnight,
            midnight.plus(Duration.ofDays(1)),HistoricalInterval.DAY,true,false));
        assertTrue(invalid.getMessage().contains("Continuous"));
        assertThrows(HistoricalClientException.class,()->client.fetchCandles(12345L,START,
            START.plus(Duration.ofDays(1)),HistoricalInterval.DAY,false,false));
        assertEquals(0,count[0]);
        invalid=assertThrows(HistoricalClientException.class,()->client.fetchCandles(12345L,START,
            START.plusSeconds(60),HistoricalInterval.MINUTE,false,false));
        assertTrue(invalid.getMessage().contains("identity changed"));
        assertEquals(1,count[0]);
        verify(history,times(4)).resolve(eq(ProviderName.KITE),eq(12345L),any(),any());
        System.out.println("PASS HIS-02 HIS-04 HIS-16 Kite daily continuous and partial-day 0 calls, in-flight identity swap denied");
    }

    static void dhanHistory(){
        var fixture = new DhanHistoricalClientTest();
        fixture.setUp();
        var client=(DhanHistoricalClient)getField(fixture,"client");
        var mock=(DhanHistoricalHttpTransport)getField(fixture,"transport");
        var bodies=new ArrayList<Map<?,?>>();
        var codec=new ObjectMapper();
        when(mock.post(anyString(),anyString(),any())).thenAnswer(call->{
            Map<?,?> body=call.getArgument(2);
            bodies.add(body);
            Instant timestamp=Instant.from(WIRE.parse((String)body.get("fromDate")));
            return codec.valueToTree(Map.of("timestamp",List.of(timestamp.getEpochSecond()),"volume",List.of(0),
                "open",List.of(100),"high",List.of(105),"low",List.of(98),"close",List.of(102.25)));
        });
        for(int shift:new int[]{0,-1})
            assertThrows(HistoricalClientException.class,()->client.fetchCandles(12345L,START,START.plusSeconds(shift),
                HistoricalInterval.MINUTE,false,false));
        assertThrows(HistoricalClientException.class,()->client.fetchCandles(12345L,START,START.plusSeconds(86400),
            HistoricalInterval.DAY,false,false));
        assertThrows(IllegalArgumentException.class,()->HistoricalInterval.resolve(null,"25m"));
        assertThrows(HistoricalClientException.class,()->client.fetchCandles(12345L,START,START.plusSeconds(86400),
            HistoricalInterval.THIRTY_MINUTE,false,false));
        verifyNoInteractions(mock);
        for(var minutes : List.of(1,5,15,60)){
            Instant end=START.plusSeconds(60L*minutes);
            var interval=HistoricalInterval.resolve(null,minutes==60?"1h":minutes+"m");
            var rows=client.fetchCandles(12345L,START,end,interval,false,false);
            assertEquals(1,rows.size());
            var r=rows.getFirst();
            assertEquals(START,r.bucketStartTime());
            assertEquals(end,r.bucketEndTime());
            assertEquals("DHAN",r.sourceProvider());
            assertEquals(12345L,r.instrumentToken());
            assertEquals(0,r.volume());assertNull(r.openInterest());
            assertEquals(0,r.close().compareTo(new java.math.BigDecimal("102.25")));
            assertEquals(minutes,bodies.getLast().get("interval"));
            assertEquals(WIRE.format(end.minusSeconds(1)),bodies.getLast().get("toDate"));
        }
        System.out.println("PASS HIS-05 HIS-06 HIS-16 Dhan minute widths 1 5 15 60, reversed/equal/partial days + unsupported intervals blocked");
        for(int days : new int[]{89,90,91}){
            bodies.clear();
            var end=START.plus(Duration.ofDays(days));
            var rows=client.fetchCandles(12345L,START,end,HistoricalInterval.MINUTE,false,false);
            assertEquals(days>90?2:1,rows.size());
            assertEquals(rows.size(),bodies.size());
            for(int page=0;page<rows.size();page++){
                var start=START.plus(Duration.ofDays(page*90L));
                var stop=page==rows.size()-1 ? end : START.plus(Duration.ofDays(90));
                assertEquals(start,rows.get(page).bucketStartTime());
                assertEquals(WIRE.format(start),bodies.get(page).get("fromDate"));
                assertEquals(WIRE.format(stop.minusSeconds(1)),bodies.get(page).get("toDate"));
            }
        }
        System.out.println("PASS HIS-19 Dhan 89/90/91 day requests inclusive ends, exact 1/1/2 page cursors");
        for(long offset:new long[]{0,-60}){
            doReturn(codec.valueToTree(Map.of("timestamp", List.of(START.getEpochSecond()+60,START.getEpochSecond()+60+offset),
                "open",List.of(100,100),"high",List.of(105,105),"low",List.of(98,98),"close",List.of(102,101),
                "volume",List.of(0,0)))).when(mock).post(anyString(),anyString(),any());
            var invalid=assertThrows(HistoricalClientException.class,()->client.fetchCandles(12345L,START,
                START.plusSeconds(120),HistoricalInterval.MINUTE,false,false));
            assertTrue(invalid.getMessage().contains("duplicated or out of order"));
        }
        System.out.println("PASS HIS-21 Dhan reversed and conflicting duplicate arrays rejected");
    }
}
