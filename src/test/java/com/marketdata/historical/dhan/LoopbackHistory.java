package com.marketdata.historical.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.model.InstrumentType;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.web.client.RestClient;
import static org.mockito.Mockito.*;

/** Dated mapping is supplied by this fixture. The actual chart transport only sees loopback. */
public final class LoopbackHistory {
    private LoopbackHistory() {}

    public static List<HistoricalCandleRecord> read(int port) {
        var base=HistoricalTestProperties.create();
        var config=new ApplicationProperties(
                new ApplicationProperties.Provider("dhan",base.provider().kite(),
                        new ApplicationProperties.Dhan(true,"fixture-history","SECOND","UNIX_1970","INCLUSIVE",
                                "Asia/Kolkata",3,false,"","",0,0,"","",false)),
                base.ingestion(),base.buffer(),base.health(),base.historical());
        var from=Instant.parse("2024-01-02T03:45:00Z");
        var to=from.plusSeconds(60);
        var mappings=mock(DhanInstrumentMappingResolver.class);
        when(mappings.resolve(11L,from,to)).thenReturn(new DhanInstrumentMapping(11L,UUID.randomUUID(),
                "11","NSE_EQ","EQUITY","NSE","NSE",null,"STOCK", InstrumentType.EQ,null,null,null,1,
                new BigDecimal("0.05")));
        var transport=new RestClientDhanHistoricalHttpTransport(
                RestClient.builder().baseUrl("http://127.0.0.1:"+port).build());
        var meters=new SimpleMeterRegistry();
        try {
            return new DhanHistoricalClient(config,transport,mappings,meters)
                    .fetchCandles(11L,from,to,HistoricalInterval.MINUTE,false,false);
        } finally { meters.close(); }
    }
}
