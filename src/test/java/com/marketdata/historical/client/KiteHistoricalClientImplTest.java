package com.marketdata.historical.client;

import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.rateLimit.HistoricalRateLimiter;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.models.HistoricalData;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class KiteHistoricalClientImplTest {
    private static final BrokerSessionClient.Credentials SESSION =
            new BrokerSessionClient.Credentials("fixture-key", "access-token", 1, java.util.UUID.randomUUID());

    @Test
    void parsesKiteOffsetTimestampAndPreservesUnavailableOiAsNull() throws KiteException, IOException {
        BrokerSessionClient authService = mock(BrokerSessionClient.class);
        HistoricalRateLimiter rateLimiter = mock(HistoricalRateLimiter.class);
        HistoricalApiClientFactory apiFactory = mock(HistoricalApiClientFactory.class);
        when(authService.current()).thenReturn(Optional.of(SESSION));
        when(apiFactory.getHistoricalData(eq(SESSION), any(), any(), eq("12345"), eq("minute"), eq(false), eq(false)))
                .thenReturn(response("2024-01-02T09:15:00+0530", 12000.0, 12005.0, 11995.0, 12002.0, 500L, 0L));
        KiteHistoricalClientImpl client = new KiteHistoricalClientImpl(
                authService, rateLimiter, HistoricalTestProperties.create(), apiFactory
        );

        org.junit.jupiter.api.Assertions.assertThrows(HistoricalClientException.class, () -> client.fetchCandles(
                12345L, Instant.EPOCH, Instant.EPOCH.plusSeconds(60), HistoricalInterval.MINUTE, true, false));
        var candles = client.fetchCandles(
                12345L,
                Instant.parse("2024-01-02T03:45:00Z"),
                Instant.parse("2024-01-02T03:46:00Z"),
                HistoricalInterval.MINUTE,
                false,
                false
        );

        assertEquals(1, candles.size());
        assertEquals(Instant.parse("2024-01-02T03:45:00Z"), candles.getFirst().bucketStartTime());
        assertNull(candles.getFirst().openInterest());
        verify(rateLimiter).acquirePermit();
        var fromArgument = org.mockito.ArgumentCaptor.forClass(Date.class);
        verify(apiFactory).getHistoricalData(eq(SESSION), fromArgument.capture(), any(),
                eq("12345"), eq("minute"), eq(false), eq(false));
        assertEquals("2024-01-02 09:15:00", new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(fromArgument.getValue()));
    }

    @Test
    void requestsOiWhenConfiguredForDerivativeData() throws KiteException, IOException {
        BrokerSessionClient authService = mock(BrokerSessionClient.class);
        HistoricalRateLimiter rateLimiter = mock(HistoricalRateLimiter.class);
        HistoricalApiClientFactory apiFactory = mock(HistoricalApiClientFactory.class);
        when(authService.current()).thenReturn(Optional.of(SESSION));
        when(apiFactory.getHistoricalData(eq(SESSION), any(), any(), eq("12345"), eq("minute"), eq(false), eq(true)))
                .thenReturn(response("2024-01-02T09:15:00+0530", 100.0, 105.0, 99.0, 102.0, 300L, 9876L));
        KiteHistoricalClientImpl client = new KiteHistoricalClientImpl(
                authService, rateLimiter, HistoricalTestProperties.create(), apiFactory
        );

        var candle = client.fetchCandles(
                12345L,
                Instant.parse("2024-01-02T03:45:00Z"),
                Instant.parse("2024-01-02T03:46:00Z"),
                HistoricalInterval.MINUTE,
                false,
                true
        ).getFirst();

        assertEquals(9876L, candle.openInterest());
        verify(apiFactory).getHistoricalData(eq(SESSION), any(), any(), eq("12345"), eq("minute"), eq(false), eq(true));
    }

    private HistoricalData response(
            String timestamp,
            double open,
            double high,
            double low,
            double close,
            long volume,
            long oi
    ) {
        HistoricalData item = new HistoricalData();
        item.timeStamp = timestamp;
        item.open = open;
        item.high = high;
        item.low = low;
        item.close = close;
        item.volume = volume;
        item.oi = oi;
        HistoricalData response = new HistoricalData();
        response.dataArrayList = new ArrayList<>(List.of(item));
        return response;
    }
}
