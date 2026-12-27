package com.marketdata.historical.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.model.InstrumentType;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.web.client.RestClient;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import static org.mockito.Mockito.*;

/** Same synthetic dated mapping as LoopbackHistory with an observable registry. */
public final class HistoryMonitor {
    public static void fetch(int port, String synthetic, SimpleMeterRegistry meters) {
        var base=HistoricalTestProperties.create();
        var config=new ApplicationProperties(
                new ApplicationProperties.Provider("dhan",base.provider().kite(),
                        new ApplicationProperties.Dhan(true,synthetic,"SECOND","UNIX_1970","INCLUSIVE",
                                "Asia/Kolkata",3,false,"","",0,0,"","",false)),
                base.ingestion(),base.buffer(),base.health(),base.historical());
        var from=Instant.parse("2024-01-02T03:45:00Z");
        var to=from.plusSeconds(60);
        var mappings=mock(DhanInstrumentMappingResolver.class);
        when(mappings.resolve(11L,from,to)).thenReturn(new DhanInstrumentMapping(11L,UUID.randomUUID(),
                "11","NSE_EQ","EQUITY","NSE","NSE",null,"STOCK",InstrumentType.EQ,null,null,null,1,
                new BigDecimal("0.05")));
        var transport=new RestClientDhanHistoricalHttpTransport(
                RestClient.builder().baseUrl("http://127.0.0.1:"+port).build());
        new DhanHistoricalClient(config,transport,mappings,meters)
                .fetchCandles(11L,from,to,HistoricalInterval.MINUTE,false,false);
    }
}
