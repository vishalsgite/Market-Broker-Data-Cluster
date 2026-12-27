package com.marketdata.historical.client;

import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.rateLimit.HistoricalRateLimiter;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.models.HistoricalData;
import org.junit.jupiter.api.Test;

import java.io.IOException;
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
        assertEquals(Instant.parse("2024-01-02T03:45:00Z"), fromArgument.getValue().toInstant());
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

    private static final Instant START = Instant.parse("2024-01-02T03:45:00Z");

    private List<com.marketdata.historical.model.HistoricalCandleRecord> readWire(
            String rows, boolean replace, boolean oi) throws Exception {
        return readMinutes(rows,replace,oi,1);
    }

    private List<com.marketdata.historical.model.HistoricalCandleRecord> readMinutes(
            String rows, boolean replace, boolean oi, int minutes) throws Exception {
        return readWireInterval(rows,replace,oi,START,START.plusSeconds(60L*minutes),HistoricalInterval.MINUTE);
    }

    private List<com.marketdata.historical.model.HistoricalCandleRecord> readWireInterval(
            String rows, boolean replace, boolean oi, Instant from, Instant to, HistoricalInterval interval) throws Exception {
        var peer = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        var path = new java.util.concurrent.atomic.AtomicReference<String>();
        var session = new java.util.concurrent.atomic.AtomicReference<>(SESSION);
        peer.createContext("/instruments/historical/12345/"+(interval==HistoricalInterval.MINUTE ? "minute" : "day"), exchange -> {
            try (exchange) {
                path.set(exchange.getRequestURI().getQuery());
                if (replace) session.set(new BrokerSessionClient.Credentials(
                        "fixture-key", "replacement", 2, java.util.UUID.randomUUID()));
                byte[] data = ("{\"status\":\"success\",\"data\":{\"candles\":[" + rows + "]}}")
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, data.length);
                exchange.getResponseBody().write(data);
            }
        });
        peer.start();
        try {
            String url = "http://127.0.0.1:" + peer.getAddress().getPort();
            var settings = mock(com.marketdata.connectivity.session.BrokerSessionProperties.class);
            when(settings.kiteEndpoint(url, false)).thenReturn(java.net.URI.create(url));
            var api = new DefaultHistoricalApiClientFactory(settings, url, java.time.Duration.ofSeconds(4));
            var auth = mock(BrokerSessionClient.class);
            when(auth.current()).thenAnswer(c -> Optional.of(session.get()));
            var client = new KiteHistoricalClientImpl(auth, mock(HistoricalRateLimiter.class),
                    HistoricalTestProperties.create(), api);
            try {
                return client.fetchCandles(12345L, from, to, interval, false, oi);
            } finally {
                assertNotNull(path.get());
                assertTrue(path.get().contains("oi=" + (oi ? 1 : 0)));
                assertTrue(path.get().contains(interval==HistoricalInterval.MINUTE
                        ? "from=2024-01-02 09:15:00" : "from=2024-01-02 00:00:00"));
                verify(auth, never()).reportTokenRejection(anyLong());
            }
        } finally {
            peer.stop(0);
        }
    }

    private static final String ROW = "[\"2024-01-02T09:15:00+0530\",100,105,98,102.25,";

    @Test void closedSessionReconcilesSamplingDifferenceWithoutChangingTheLiveBar() throws Exception {
        // Scheduled independently. The minute at 10:15 has a high absent from the simulated live samples.
        var zone=java.time.ZoneId.of("Asia/Kolkata");
        var fmt=java.time.format.DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ssxx",java.util.Locale.ROOT);
        var rows=new java.util.StringJoiner(",");
        for (int i=0;i<375;i++) {
            String label=fmt.format(START.plusSeconds(60L*i).atZone(zone));
            rows.add("[\""+label+"\","+(100+i)+","+(i==60 ? 166 : 105+i)+","+(98+i)+","+(102+i)+",45,0]");
        }
        var clock=mock(java.time.Clock.class);
        var collector=new com.marketdata.candle.aggregator.InMemoryCandleAggregator(
                new com.marketdata.candle.builder.TimeFrameBucketResolver(),
                new com.marketdata.candle.builder.RollingCandleBuffer(),
                mock(com.marketdata.candle.validator.CandleIntegrityValidator.class),
                mock(com.marketdata.candle.correction.LateTickHandler.class),
                mock(org.springframework.context.ApplicationEventPublisher.class),clock);
        var minute=com.marketdata.candle.model.TimeFrame.ONE_MINUTE;
        var live=new java.util.TreeMap<Instant,com.marketdata.candle.model.CandleBar>();
        for (int i=0;i<375;i++) {
            var bucket=START.plusSeconds(60L*i);
            when(clock.instant()).thenReturn(bucket.plusSeconds(59));
            for (int t=0;t<4;t++) {
                var at=bucket.plusSeconds(t*10L);
                var tick=com.marketdata.common.models.NormalizedTick.withoutDepth(12345,at,
                        java.math.BigDecimal.valueOf(new int[]{100,105,98,102}[t]+i),1,
                        45L*i+new int[]{100,115,115,145}[t],null,0L,null,null,at,
                        com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE);
                collector.processTick(tick);
            }
            var bars=collector.finalizeClosedBuckets(bucket.plusSeconds(60),minute);
            assertEquals(1,bars.size());
            assertNull(live.put(bucket,bars.getFirst()));
        }
        var retained=readMinutes(rows.toString(),false,true,375);
        var missing=new java.util.TreeSet<>(live.keySet());
        var divergence=new java.util.ArrayList<Instant>();
        for (var candle:retained) {
            var at=candle.bucketStartTime();
            assertTrue(missing.remove(at),"duplicate or unexpected chart minute");
            var bar=live.get(at);
            assertEquals(at,bar.bucketStartTime());
            assertEquals(candle.bucketEndTime(),bar.bucketEndTime());
            assertEquals(12345L,candle.instrumentToken());
            assertEquals(0,bar.open().compareTo(candle.open()));
            assertEquals(0,bar.low().compareTo(candle.low()));
            assertEquals(0,bar.close().compareTo(candle.close()));
            assertEquals(45L,candle.volume());
            assertEquals(candle.volume(),bar.volume());
            assertEquals(0L,candle.openInterest());
            assertEquals(candle.openInterest(),bar.openInterest());
            if (bar.high().compareTo(candle.high())!=0) {
                divergence.add(at);
                assertEquals(165,bar.high().intValueExact());
                assertEquals(166,candle.high().intValueExact());
            }
        }
        assertTrue(missing.isEmpty());
        assertEquals(List.of(START.plusSeconds(3600)),divergence);
        assertEquals(16875L,retained.stream().mapToLong(c->c.volume()).sum());
        assertEquals(476,live.lastEntry().getValue().close().intValueExact());
        // Synthetic like-for-like daily reference only. No exchange settlement is asserted.
        var day=Instant.parse("2024-01-01T18:30:00Z");
        var daily=readWireInterval("[\"2024-01-02T00:00:00+0530\",100,479,98,475.50,16875,0]",
                false,true,day,day.plusSeconds(86400),HistoricalInterval.DAY);
        assertEquals(1,daily.size());
        var reported=daily.getFirst();
        assertEquals(12345L,reported.instrumentToken());
        assertEquals(day,reported.bucketStartTime());
        assertEquals(day.plusSeconds(86400),reported.bucketEndTime());
        assertEquals(0,new java.math.BigDecimal("475.50").compareTo(reported.close()));
        assertEquals(16875L,reported.volume());
        assertEquals(0L,reported.openInterest());
    }

    @Test void retiredSuccessfulKiteHistoryResponseCannotBeAccepted() {
        assertThrows(HistoricalClientException.class, () -> readWire(ROW + "0,0]", true, true));
    }

    @Test void kiteWirePreservesOptionalQuantityAndRejectsMissingRequestedOi() throws Exception {
        var absent = readWire(ROW + "0]", false, false).getFirst();
        assertEquals(START, absent.bucketStartTime());
        assertEquals(new java.math.BigDecimal("102.25"), absent.close());
        assertEquals(0, absent.volume());
        assertNull(absent.openInterest());
        assertEquals(0L, readWire(ROW + "0,0]", false, true).getFirst().openInterest());
        assertThrows(HistoricalClientException.class, () -> readWire(ROW + "0]", false, true));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"0.75,9", "10,0.1", "10,18446744073709551617"})
    void invalidKiteWireQuantitiesMustNotBecomePlausibleIntegers(String quantities) {
        assertThrows(HistoricalClientException.class, () -> readWire(ROW + quantities + "]", false, true));
    }

    @Test void chartUsesExchangeZoneRegardlessOfDefaultLocaleAndOffset() throws Exception {
        var locale = java.util.Locale.getDefault(java.util.Locale.Category.FORMAT);
        var previous = java.util.TimeZone.getDefault();
        try {
            java.util.Locale.setDefault(java.util.Locale.Category.FORMAT, java.util.Locale.forLanguageTag("th-TH"));
            java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/New_York"));
            assertEquals(START, readWire(ROW + "1,0]", false, true).getFirst().bucketStartTime());
        } finally {
            java.util.TimeZone.setDefault(previous);
            java.util.Locale.setDefault(java.util.Locale.Category.FORMAT, locale);
        }
    }

    @Test void kiteFiltersExclusiveEndAndRejectsConflictingDuplicate() throws Exception {
        String first = ROW + "0,0]";
        var retained = readWire(first + "," + first.replace("09:15", "09:16"), false, true);
        assertEquals(1, retained.size());
        assertEquals(START, retained.getFirst().bucketStartTime());
        assertThrows(HistoricalClientException.class,
                () -> readWire(first + "," + first.replace("102.25", "103.25"), false, true));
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
