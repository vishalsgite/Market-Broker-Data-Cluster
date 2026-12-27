package com.marketdata.historical.dhan;
import java.time.*;
import java.util.*;
import java.math.BigDecimal;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.model.InstrumentType;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.util.ReflectionTestUtils.getField;

public class SegmentHistory {
    public static void main(String[] args)throws Exception{
        var fixture=new DhanHistoricalClientTest();
        fixture.setUp();
        var client=(DhanHistoricalClient)getField(fixture,"client");
        var transport=(DhanHistoricalHttpTransport)getField(fixture,"transport");
        var resolver=(DhanInstrumentMappingResolver)getField(fixture,"resolver");
        var start=Instant.parse("2024-01-02T03:45:00Z");
        var end=start.plusSeconds(60);
        var id=new UUID(1,1);
        var tick=new BigDecimal("0.05");
        var eq=new DhanInstrumentMapping(111,id,"100","NSE_EQ","EQUITY","NSE","EQ",null,"EQ",
                InstrumentType.EQ,null,null,null,1,tick);
        var fut=new DhanInstrumentMapping(112,id,"100","NSE_FNO","FUTIDX","NFO","NFO-FUT","NIFTY","SYN",
                InstrumentType.FUT,LocalDate.now().plusYears(1),null,null,65,tick);
        when(resolver.resolve(111L,start,end)).thenReturn(eq);
        when(resolver.resolve(112L,start,end)).thenReturn(fut);
        var server=new com.fasterxml.jackson.databind.ObjectMapper().readTree("""
                {"timestamp":[1704167100],"open":[10],"high":[12],"low":[9],"close":[11],"volume":[10],"open_interest":[0]}
                """);
        var segments=new ArrayList<String>();
        when(transport.post(anyString(),anyString(),any())).thenAnswer(call->{
            Map<?,?> body=call.getArgument(2);
            assertEquals("100",body.get("securityId"));
            segments.add((String)body.get("exchangeSegment"));
            return server;
        });
        for(var m:List.of(eq,fut)){
            var response=client.fetchCandles(m.instrumentToken(),start,end,HistoricalInterval.MINUTE,false,true);
            assertEquals(1,response.size());
            var r=response.getFirst();
            assertEquals(m.instrumentToken(),r.instrumentToken());
            assertEquals(0,r.close().compareTo(BigDecimal.valueOf(11)));
            assertEquals(0L,r.openInterest());
            verify(resolver,times(2)).requireWindow(m,start,end);
        }
        assertEquals(List.of("NSE_EQ","NSE_FNO"),segments);
        doNothing().doThrow(new HistoricalClientException("key reassigned")).when(resolver).requireWindow(fut,start,end);
        assertThrows(HistoricalClientException.class,()->client.fetchCandles(112,start,end,HistoricalInterval.MINUTE,false,true));
        assertEquals(3,segments.size());
        System.out.println("PASS ID-09 HIS-09 distinct NSE_EQ and NSE_FNO chart requests for 100, before-after checked, in-flight reassign withheld");
        doThrow(new DhanHttpException(429,true)).doThrow(new DhanHttpException(true))
            .doThrow(new DhanHttpException(true)).doReturn(server).when(transport).post(anyString(),anyString(),any());
        var failure=assertThrows(HistoricalClientException.class,()->client.fetchCandles(111,start,end,HistoricalInterval.MINUTE,false,true));
        assertTrue(failure.retryable());
        doNothing().when(resolver).requireWindow(fut,start,end);
        assertEquals(112,client.fetchCandles(112,start,end,HistoricalInterval.MINUTE,false,true).getFirst().instrumentToken());
        verify(transport,times(7)).post(anyString(),anyString(),any());
        System.out.println("PASS HIS-29 controlled 429 + network + network exhausted visibly, second instrument completes on same adapter");
    }
}