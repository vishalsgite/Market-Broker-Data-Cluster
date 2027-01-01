package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.dhan.PackagedSessions;
import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.historical.dhan.rollingoption.*;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.client.HistoricalApiClientFactory;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.client.KiteHistoricalClientImpl;
import com.marketdata.historical.dhan.DhanHistoricalProviderHealthIndicator;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.rateLimit.HistoricalRateLimiter;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.repository.InstrumentRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class DhanHistoricalClientTest {
    private static final long TOKEN = 12345L;
    private static final Instant FROM = Instant.parse("2024-01-02T03:45:00Z");
    private static final Instant TO = Instant.parse("2024-01-02T03:46:00Z");
    private static final ObjectMapper JSON = new ObjectMapper();
    private DhanHistoricalHttpTransport transport;
    private DhanInstrumentMappingResolver resolver;
    private SimpleMeterRegistry meters;
    private ApplicationProperties properties;
    private DhanHistoricalClient client;

    @BeforeEach
    void setUp() {
        transport = mock(DhanHistoricalHttpTransport.class);
        resolver = mock(DhanInstrumentMappingResolver.class);
        meters = new SimpleMeterRegistry();
        properties = dhanProperties("SECOND", "INCLUSIVE", true, "test-token");
        client = new DhanHistoricalClient(properties, transport, resolver, meters);
        when(resolver.resolve(eq(TOKEN),any(),any())).thenReturn(mapping(InstrumentType.EQ, null));
    }

    @Test
    void defaultConfigurationKeepsKiteAndDoesNotCreateDhanProvider() {
        new ApplicationContextRunner()
                .withPropertyValues("marketdata.provider.historical-selection=kite")
                .withUserConfiguration(ProviderConditions.class)
                .withBean(ApplicationProperties.class, HistoricalTestProperties::create)
                .run(context -> {
                    assertTrue(context.containsBean(KiteHistoricalClientImpl.class.getName()));
                    assertFalse(context.containsBean(DhanHistoricalClient.class.getName()));
                    assertInstanceOf(KiteHistoricalClientImpl.class, context.getBean(HistoricalMarketDataProvider.class));
                });
    }

    @Test
    void dhanProviderIsCreatedOnlyWhenExplicitlySelected() {
        new ApplicationContextRunner()
                .withPropertyValues("marketdata.provider.historical-selection=dhan")
                .withUserConfiguration(ProviderConditions.class)
                .withBean(ApplicationProperties.class, () -> dhanProperties("SECOND", "EXCLUSIVE", true, "test-token"))
                .run(context -> {
                    assertFalse(context.containsBean(KiteHistoricalClientImpl.class.getName()));
                    assertTrue(context.containsBean(DhanHistoricalClient.class.getName()));
                });
    }

    @Test
    void dhanSelectionRequiresEveryExplicitSetting() {
        assertFalse(dhanProperties("SECOND", "EXCLUSIVE", true, "").isDhanHistoricalConfigurationValid());
        assertFalse(dhanProperties("SECOND", "EXCLUSIVE", true, "token with whitespace").isDhanHistoricalConfigurationValid());
        assertFalse(dhanProperties("", "EXCLUSIVE", true, "test-token").isDhanHistoricalConfigurationValid());
        assertFalse(dhanProperties("SECOND", "", true, "test-token").isDhanHistoricalConfigurationValid());
        assertFalse(dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "").isDhanHistoricalConfigurationValid());
        assertFalse(dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "", 3).isDhanHistoricalConfigurationValid());
        assertFalse(dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "INVALID", 3).isDhanHistoricalConfigurationValid());
        assertFalse(dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "EPOCH_1980", 0).isDhanHistoricalConfigurationValid());
        assertFalse(dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "EPOCH_1980", 6).isDhanHistoricalConfigurationValid());
        assertTrue(dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "EPOCH_1980", 5).isDhanHistoricalConfigurationValid());
        assertTrue(dhanProperties("MILLISECOND", "INCLUSIVE", true, "test-token").isDhanHistoricalConfigurationValid());
        try (var factory = jakarta.validation.Validation.buildDefaultValidatorFactory()) {
            var validator = factory.getValidator();
            assertFalse(validator.validate(dhanProperties("SECOND", "EXCLUSIVE", true, "")).isEmpty());
            assertFalse(validator.validate(dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "", 3)).isEmpty());
            assertFalse(validator.validate(dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "EPOCH_1980", 6)).isEmpty());
            assertTrue(validator.validate(dhanProperties("MILLISECOND", "INCLUSIVE", true, "test-token")).isEmpty());
        }
    }

    @Test
    void startupBindingRejectsMissingEpochAndRateOverCeiling() {
        var runner = new ApplicationContextRunner()
                .withUserConfiguration(PropertiesBinding.class)
                .withPropertyValues(
                        "marketdata.provider.historical-selection=dhan",
                        "marketdata.provider.kite.api-key=placeholder",
                        "marketdata.provider.kite.max-websocket-connections=1",
                        "marketdata.provider.kite.max-tokens-per-connection=1000",
                        "marketdata.provider.kite.historical-max-requests-per-second=3",
                        "marketdata.provider.dhan.enabled=true",
                        "marketdata.provider.dhan.access-token=placeholder",
                        "marketdata.provider.dhan.timestamp-unit=SECOND",
                        "marketdata.provider.dhan.intraday-end-boundary=EXCLUSIVE",
                        "marketdata.provider.dhan.request-timezone=Asia/Kolkata",
                        "marketdata.provider.dhan.max-requests-per-second=5",
                        "marketdata.ingestion.worker-threads=1",
                        "marketdata.ingestion.ring-buffer-size=1024",
                        "marketdata.ingestion.idle-timeout=5s",
                        "marketdata.ingestion.heartbeat-interval=2s",
                        "marketdata.buffer.batch-flush-size=500",
                        "marketdata.buffer.flush-interval=1s",
                        "marketdata.health.stale-tick-threshold=1s",
                        "marketdata.health.reconnect-backoff-min=1s",
                        "marketdata.health.reconnect-backoff-max=10s",
                        "marketdata.historical.enabled=true",
                        "marketdata.historical.default-interval=minute",
                        "marketdata.historical.underlying.enabled=true",
                        "marketdata.historical.options.enabled=false",
                        "marketdata.historical.options.underlyings[0]=INDEX",
                        "marketdata.historical.futures.enabled=false",
                        "marketdata.historical.backfill.batch-size=1",
                        "marketdata.historical.backfill.max-concurrent-requests=1",
                        "marketdata.historical.backfill.max-chunk-days=1");
        runner.run(context -> assertNotNull(context.getStartupFailure()));
        runner.withPropertyValues("marketdata.provider.dhan.timestamp-epoch=EPOCH_1980",
                        "marketdata.provider.dhan.max-requests-per-second=6")
                .run(context -> assertNotNull(context.getStartupFailure()));
        runner.withPropertyValues("marketdata.provider.dhan.timestamp-epoch=EPOCH_1980")
                .run(context -> {
                    if (context.getStartupFailure() != null) {
                        throw new AssertionError("Valid configuration failed", context.getStartupFailure());
                    }
                });
    }

    @Test
    void serializesIntradayRequestWithExplicitInclusiveBoundaryAndOi() {
        when(transport.post(anyString(), anyString(), any())).thenReturn(response("1704167100"));

        var records = client.fetchCandles(TOKEN, FROM, TO, HistoricalInterval.MINUTE, false, true);

        assertEquals(1, records.size());
        assertEquals(FROM, records.getFirst().bucketStartTime());
        assertEquals(123L, records.getFirst().openInterest());
        var endpoint = org.mockito.ArgumentCaptor.forClass(String.class);
        var token = org.mockito.ArgumentCaptor.forClass(String.class);
        var body = org.mockito.ArgumentCaptor.forClass(Object.class);
        verify(transport).post(endpoint.capture(), token.capture(), body.capture());
        assertEquals("/v2/charts/intraday", endpoint.getValue());
        assertEquals("test-token", token.getValue());
        assertEquals(Map.of(
                "securityId", "SEC-1", "exchangeSegment", "NSE_EQ", "instrument", "EQUITY",
                "fromDate", "2024-01-02 09:15:00", "toDate", "2024-01-02 09:15:59",
                "oi", true, "interval", 1
        ), body.getValue());
        assertEquals(1.0, meters.get("historical.provider.requests").tag("provider", "dhan")
                .tag("outcome", "success").counter().count());
    }

    @Test
    void exclusiveBoundaryAndDailyEndpointUseDocumentedSerialization() {
        var exclusive = new DhanHistoricalClient(
                dhanProperties("SECOND", "EXCLUSIVE", true, "test-token"), transport, resolver, meters);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response("1704167100"));
        exclusive.fetchCandles(TOKEN, FROM, TO, HistoricalInterval.FIVE_MINUTE, false, false);
        var bodyCaptor = org.mockito.ArgumentCaptor.forClass(Object.class);
        verify(transport).post(eq("/v2/charts/intraday"), eq("test-token"), bodyCaptor.capture());
        assertEquals("2024-01-02 09:16:00", ((Map<?, ?>) bodyCaptor.getValue()).get("toDate"));
        assertFalse(((Map<?, ?>) bodyCaptor.getValue()).containsKey("oi"));

        reset(transport);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response("1704167100"));
        exclusive.fetchCandles(TOKEN, Instant.parse("2024-01-01T18:30:00Z"),
                Instant.parse("2024-01-03T18:30:00Z"), HistoricalInterval.DAY, false, false);
        verify(transport).post(eq("/v2/charts/historical"), eq("test-token"), bodyCaptor.capture());
        assertEquals("2024-01-02", ((Map<?, ?>) bodyCaptor.getValue()).get("fromDate"));
        assertEquals("2024-01-04", ((Map<?, ?>) bodyCaptor.getValue()).get("toDate"));
    }

    @Test
    void parsesConfiguredMillisecondTimestampsAndRejectsUnsupportedModes() {
        var millisClient = new DhanHistoricalClient(
                dhanProperties("MILLISECOND", "EXCLUSIVE", true, "test-token"), transport, resolver, meters);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response("1704167100000"));
        assertEquals(FROM, millisClient.fetchCandles(TOKEN, FROM, TO, HistoricalInterval.MINUTE,
                false, false).getFirst().bucketStartTime());
        assertThrows(HistoricalClientException.class, () -> client.fetchCandles(
                TOKEN, FROM, TO, HistoricalInterval.THREE_MINUTE, false, false));
        assertThrows(HistoricalClientException.class, () -> client.fetchCandles(
                TOKEN, FROM, TO, HistoricalInterval.MINUTE, true, false));
    }

    @Test
    void parsesDocumentedSampleWithExplicit1980EpochForDailyAndIntraday() {
        var client1980 = new DhanHistoricalClient(
                dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "EPOCH_1980", 3),
                transport, resolver, meters);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response("1326220200"));
        Instant dailyStart = Instant.parse("2022-01-09T18:30:00Z");
        var daily = client1980.fetchCandles(TOKEN, dailyStart, dailyStart.plusSeconds(86400),
                HistoricalInterval.DAY, false, false);
        assertEquals(dailyStart, daily.getFirst().bucketStartTime());

        when(transport.post(anyString(), anyString(), any())).thenReturn(response("1328845500"));
        Instant intradayStart = Instant.parse("2022-02-09T03:45:00Z");
        var intraday = client1980.fetchCandles(TOKEN, intradayStart, intradayStart.plusSeconds(60),
                HistoricalInterval.MINUTE, false, false);
        assertEquals(intradayStart, intraday.getFirst().bucketStartTime());
        assertEquals("2022-02-09T09:15+05:30[Asia/Kolkata]",
                intraday.getFirst().bucketStartTime().atZone(java.time.ZoneId.of("Asia/Kolkata")).toString());
    }

    @Test
    void parses1980MillisecondEpochAndExplicitUnixEpoch() {
        Instant start = Instant.parse("2022-01-09T18:30:00Z");
        var millis1980 = new DhanHistoricalClient(
                dhanProperties("MILLISECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "EPOCH_1980", 3),
                transport, resolver, meters);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response("1326220200000"));
        assertEquals(start, millis1980.fetchCandles(TOKEN, start, start.plusSeconds(60),
                HistoricalInterval.MINUTE, false, false).getFirst().bucketStartTime());

        var unix = new DhanHistoricalClient(
                dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "UNIX_1970", 3),
                transport, resolver, meters);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response("1641753000"));
        assertEquals(start, unix.fetchCandles(TOKEN, start, start.plusSeconds(60),
                HistoricalInterval.MINUTE, false, false).getFirst().bucketStartTime());
    }

    @Test
    void inclusiveHourlyBoundaryUsesLastSecondNotMidnightAnchoredBucket() {
        when(transport.post(anyString(), anyString(), any())).thenReturn(response("1704167100"));
        client.fetchCandles(TOKEN, FROM, FROM.plusSeconds(3600), HistoricalInterval.SIXTY_MINUTE, false, false);
        var body = org.mockito.ArgumentCaptor.forClass(Object.class);
        verify(transport).post(eq("/v2/charts/intraday"), anyString(), body.capture());
        assertEquals("2024-01-02 10:14:59", ((Map<?, ?>) body.getValue()).get("toDate"));
        assertEquals(60, ((Map<?, ?>) body.getValue()).get("interval"));
    }

    @Test
    void inclusiveResponseStillFiltersExclusiveEnd() {
        when(transport.post(anyString(), anyString(), any())).thenReturn(JSON.valueToTree(Map.of(
                "timestamp", List.of(1704167100L, 1704170700L),
                "open", List.of(10, 10), "high", List.of(12, 12), "low", List.of(9, 9),
                "close", List.of(11, 11), "volume", List.of(100, 100))));
        var records = client.fetchCandles(TOKEN, FROM, FROM.plusSeconds(3600),
                HistoricalInterval.SIXTY_MINUTE, false, false);
        assertEquals(1, records.size());
        assertEquals(FROM, records.getFirst().bucketStartTime());
    }

    @Test
    void rejectsArrayMismatchAndInvalidOhlcWithoutReturningPartialData() {
        JsonNode mismatched = JSON.valueToTree(Map.of(
                "timestamp", List.of(1704167100L), "open", List.of(1), "high", List.of(2),
                "low", List.of(1), "close", List.of(1), "volume", List.of(1, 2)));
        when(transport.post(anyString(), anyString(), any())).thenReturn(mismatched);
        assertThrows(HistoricalClientException.class, () -> client.fetchCandles(
                TOKEN, FROM, TO, HistoricalInterval.MINUTE, false, false));

        JsonNode invalidOhlc = JSON.valueToTree(Map.of(
                "timestamp", List.of(1704167100L), "open", List.of(5), "high", List.of(4),
                "low", List.of(1), "close", List.of(2), "volume", List.of(1)));
        when(transport.post(anyString(), anyString(), any())).thenReturn(invalidOhlc);
        assertThrows(HistoricalClientException.class, () -> client.fetchCandles(
                TOKEN, FROM, TO, HistoricalInterval.MINUTE, false, false));
        assertEquals(2.0, meters.get("historical.provider.requests").tag("provider", "dhan")
                .tag("outcome", "failure").counter().count());
    }

    @Test
    void rejectsMalformedTimestampAndRequestedOiMismatch() {
        JsonNode invalidTimestamp = JSON.valueToTree(Map.of(
                "timestamp", List.of("not-an-epoch"), "open", List.of(1), "high", List.of(2),
                "low", List.of(1), "close", List.of(1), "volume", List.of(1)));
        when(transport.post(anyString(), anyString(), any())).thenReturn(invalidTimestamp);
        assertThrows(HistoricalClientException.class, () -> client.fetchCandles(
                TOKEN, FROM, TO, HistoricalInterval.MINUTE, false, false));

        JsonNode missingOi = JSON.valueToTree(Map.of(
                "timestamp", List.of(1704167100L), "open", List.of(1), "high", List.of(2),
                "low", List.of(1), "close", List.of(1), "volume", List.of(1),
                "open_interest", List.of()));
        when(transport.post(anyString(), anyString(), any())).thenReturn(missingOi);
        assertThrows(HistoricalClientException.class, () -> client.fetchCandles(
                TOKEN, FROM, TO, HistoricalInterval.MINUTE, false, true));
    }

    @Test
    void splitsLongIntradayRangesIntoAtMostNinetyDayRequests() {
        JsonNode emptyResponse = JSON.valueToTree(Map.of(
                "timestamp", List.of(), "open", List.of(), "high", List.of(), "low", List.of(),
                "close", List.of(), "volume", List.of()));
        when(transport.post(anyString(), anyString(), any())).thenReturn(emptyResponse);
        Instant end = FROM.plus(java.time.Duration.ofDays(181));
        assertTrue(client.fetchCandles(TOKEN, FROM, end, HistoricalInterval.MINUTE, false, false).isEmpty());
        var bodies = org.mockito.ArgumentCaptor.forClass(Object.class);
        verify(transport, times(3)).post(eq("/v2/charts/intraday"), eq("test-token"), bodies.capture());
        List<?> requests = bodies.getAllValues();
        assertEquals(3, requests.size());
        assertEquals("2024-04-01 09:14:59", ((Map<?, ?>) requests.get(0)).get("toDate"));
    }

    @Test
    void rejectsExpiredDerivativeContractsAndHealthDoesNotProbeTheProvider() {
        when(resolver.resolve(eq(TOKEN),any(),any())).thenReturn(new DhanInstrumentMapping(TOKEN, UUID.randomUUID(),
                "SEC-1", "NSE_FNO", "OPTIDX", "NFO", "NFO-OPT", "INDEX", "INDEX-OLD",
                InstrumentType.CE, LocalDate.of(2024, 1, 25), new BigDecimal("100"),
                OptionType.CE, 50, new BigDecimal("0.05")));
        assertThrows(HistoricalClientException.class, () -> client.fetchCandles(
                TOKEN, FROM, TO, HistoricalInterval.MINUTE, false, false));
        verifyNoInteractions(transport);

        var disabledHealth = new DhanHistoricalProviderHealthIndicator(HistoricalTestProperties.create()).health();
        assertEquals("disabled", disabledHealth.getDetails().get("state"));
        assertEquals(false, disabledHealth.getDetails().get("externalCheck"));
        var invalidHealth = new DhanHistoricalProviderHealthIndicator(
                dhanProperties("SECOND", "EXCLUSIVE", true, "test-token", "Asia/Kolkata", "", 3)).health();
        assertEquals("misconfigured", invalidHealth.getDetails().get("state"));
        assertEquals(false, invalidHealth.getDetails().get("externalCheck"));
    }

    @Test
    void localRetryAfterDefersTheHistoricalRetryWithoutRejectingSession() throws Exception {
        var local=com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1",0),0);
        var arrivals=new java.util.concurrent.CopyOnWriteArrayList<Long>();
        local.createContext("/",exchange -> {
            try (exchange) {
                arrivals.add(System.nanoTime());
                exchange.getRequestBody().readAllBytes();
                if (arrivals.size()==1) {
                    exchange.getResponseHeaders().set("Retry-After","1");
                    exchange.sendResponseHeaders(429,-1);
                    return;
                }
                var body=JSON.writeValueAsBytes(response("1704167100"));
                exchange.getResponseHeaders().set("Content-Type","application/json");
                exchange.sendResponseHeaders(200,body.length);
                exchange.getResponseBody().write(body);
            }
        });
        local.start();
        try {
            var localApi=new RestClientDhanHistoricalHttpTransport(RestClient.builder()
                    .baseUrl("http://127.0.0.1:"+local.getAddress().getPort()).build());
            var credentials=new DhanAuthServiceImpl(properties);
            var session=credentials.current().orElseThrow();
            var client=new DhanHistoricalClient(properties,localApi,resolver,
                    new DhanRequestRateLimiter(properties),meters,credentials);
            assertEquals(1,client.fetchCandles(TOKEN,FROM,TO,HistoricalInterval.MINUTE,false,false).size());
            assertEquals(2,arrivals.size());
            assertTrue(credentials.active(session));
            assertFalse(credentials.dataDenied());
            long delay=arrivals.getLast()-arrivals.getFirst();
            System.out.println("FF01 Retry-After=1 elapsedNs="+delay);
            assertTrue(delay>=1_000_000_000L);
        } finally {
            local.stop(0);
        }
    }

    @Test
    void retriesTransientProviderFailureAndMapsTerminalHttpFailure() {
        when(transport.post(anyString(), anyString(), any()))
                .thenThrow(new DhanHttpException(503, true))
                .thenReturn(response("1704167100"));
        assertEquals(1, client.fetchCandles(TOKEN, FROM, TO, HistoricalInterval.MINUTE, false, false).size());
        assertEquals(1.0, meters.get("historical.provider.requests").tag("provider", "dhan")
                .tag("outcome", "retry").counter().count());

        when(transport.post(anyString(), anyString(), any())).thenThrow(new DhanHttpException(401, false));
        HistoricalClientException error = assertThrows(HistoricalClientException.class, () ->
                client.fetchCandles(TOKEN, FROM, TO, HistoricalInterval.MINUTE, false, false));
        assertFalse(error.retryable());
        assertTrue(error.getMessage().contains("HTTP 401"));
        assertTrue(meters.get("historical.provider.requests").counters().stream()
                .allMatch(counter -> counter.getId().getTags().stream()
                        .allMatch(tag -> tag.getKey().equals("provider") || tag.getKey().equals("outcome"))));
        assertTrue(meters.get("historical.provider.request.latency").meters().stream()
                .allMatch(timer -> timer.getId().getTags().stream()
                        .noneMatch(tag -> tag.getKey().equals("securityId") || tag.getKey().equals("token"))));
    }

    @Test
    void validatesMappingPresenceCollisionAndCompositeIdentity() {
        DhanInstrumentMappingRepository mappingRepository = mock(DhanInstrumentMappingRepository.class);
        InstrumentRepository instrumentRepository = mock(InstrumentRepository.class);
        DhanInstrumentMappingResolver mappingResolver =
                new DhanInstrumentMappingResolver(mappingRepository, instrumentRepository);
        DhanInstrumentMapping valid = mapping(InstrumentType.CE, UUID.randomUUID());
        UUID version = valid.versionId();
        valid = new DhanInstrumentMapping(TOKEN, version, "SEC-1", "NSE_FNO", "OPTIDX",
                "NFO", "NFO-OPT", "INDEX", "INDEX24JAN100CE", InstrumentType.CE,
                LocalDate.of(2024, 1, 25), new BigDecimal("100"), OptionType.CE, 50, new BigDecimal("0.05"));
        when(mappingRepository.findByInstrumentToken(TOKEN)).thenReturn(List.of(valid));
        when(instrumentRepository.findByTokenAndVersion(TOKEN, version)).thenReturn(Optional.of(
                new Instrument(TOKEN, version, 1, "INDEX24JAN100CE", "INDEX",
                        BigDecimal.ONE, new BigDecimal("0.05"), 50, InstrumentType.CE,
                        "NFO-OPT", "NFO", true)));
        when(instrumentRepository.findDerivativeByTokenAndVersion(TOKEN, version)).thenReturn(Optional.of(
                new DerivativeContract(TOKEN, version, "INDEX", LocalDate.of(2024, 1, 25),
                        new BigDecimal("100"), OptionType.CE, 50, new BigDecimal("0.05"),
                        "OPTION", "INDEX24JAN100CE", "NFO")));
        assertSame(valid, mappingResolver.resolve(TOKEN));

        when(mappingRepository.findByInstrumentToken(TOKEN)).thenReturn(List.of());
        assertThrows(HistoricalClientException.class, () -> mappingResolver.resolve(TOKEN));
        when(mappingRepository.findByInstrumentToken(TOKEN)).thenReturn(List.of(valid, valid));
        assertThrows(HistoricalClientException.class, () -> mappingResolver.resolve(TOKEN));
        when(mappingRepository.findByInstrumentToken(TOKEN)).thenReturn(List.of(valid));
        when(instrumentRepository.findByTokenAndVersion(TOKEN, version)).thenReturn(Optional.of(
                new Instrument(TOKEN, version, 1, "OTHER", "INDEX", BigDecimal.ONE, new BigDecimal("0.05"),
                        50, InstrumentType.CE, "NFO-OPT", "NFO", true)));
        assertThrows(HistoricalClientException.class, () -> mappingResolver.resolve(TOKEN));
    }

    @Test
    void acceptsOnlyDocumentedChartEnumsAndRejectsUnknownsBeforeHttp() {
        DhanInstrumentMappingRepository mappingRepository = mock(DhanInstrumentMappingRepository.class);
        InstrumentRepository instrumentRepository = mock(InstrumentRepository.class);
        DhanInstrumentMappingResolver actualResolver = new DhanInstrumentMappingResolver(mappingRepository, instrumentRepository);
        UUID version = UUID.randomUUID();
        when(instrumentRepository.findByTokenAndVersion(TOKEN, version)).thenReturn(Optional.of(
                new Instrument(TOKEN, version, 1, "SAMPLE", null, BigDecimal.ONE,
                        new BigDecimal("0.05"), 1, InstrumentType.EQ, "NSE", "NSE", true)));
        for (String segment : List.of("NSE_EQ", "NSE_FNO", "BSE_EQ", "BSE_FNO", "MCX_COMM", "IDX_I")) {
            for (String instrument : List.of("INDEX", "FUTIDX", "OPTIDX", "EQUITY", "FUTSTK", "OPTSTK", "FUTCOM", "OPTFUT")) {
                var mapping = chartMapping(version, segment, instrument);
                when(mappingRepository.findByInstrumentToken(TOKEN)).thenReturn(List.of(mapping));
                assertSame(mapping, actualResolver.resolve(TOKEN));
            }
        }
        var actualClient = new DhanHistoricalClient(properties, transport, actualResolver, meters);
        for (var mapping : List.of(chartMapping(version, "NSE_CURRENCY", "EQUITY"),
                chartMapping(version, "BSE_CURRENCY", "EQUITY"),
                chartMapping(version, "nse_eq", "EQUITY"),
                chartMapping(version, "NSE_EQ", "FUTCUR"),
                chartMapping(version, "NSE_EQ", "UNKNOWN"))) {
            when(mappingRepository.findByInstrumentToken(TOKEN)).thenReturn(List.of(mapping));
            HistoricalClientException error = assertThrows(HistoricalClientException.class,
                    () -> actualClient.fetchCandles(TOKEN, FROM, TO, HistoricalInterval.MINUTE, false, false));
            assertTrue(error.getMessage().contains("unsupported chart exchange segment or instrument"));
        }
        verifyNoInteractions(transport);
    }

    @Test
    void intradayHttpBodyContainsNumericInterval() {
        RestClient.Builder builder = RestClient.builder().baseUrl("https://api.dhan.co");
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        var http = new RestClientDhanHistoricalHttpTransport(builder.build());
        var httpClient = new DhanHistoricalClient(properties, http, resolver, meters);
        server.expect(requestTo("https://api.dhan.co/v2/charts/intraday"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("access-token", "test-token"))
                .andExpect(jsonPath("$.interval").value(60))
                .andExpect(content().json("{\"securityId\":\"SEC-1\",\"exchangeSegment\":\"NSE_EQ\","
                        + "\"instrument\":\"EQUITY\",\"interval\":60,"
                        + "\"fromDate\":\"2024-01-02 09:15:00\",\"toDate\":\"2024-01-02 10:14:59\"}", true))
                .andRespond(withSuccess("{\"timestamp\":[],\"open\":[],\"high\":[],\"low\":[],"
                        + "\"close\":[],\"volume\":[]}", MediaType.APPLICATION_JSON));
        httpClient.fetchCandles(TOKEN, FROM, FROM.plusSeconds(3600), HistoricalInterval.SIXTY_MINUTE, false, false);
        server.verify();
    }

    @Test
    void restClientUsesOfficialEndpointJsonAndAccessTokenHeader() {
        RestClient.Builder builder = RestClient.builder().baseUrl("https://api.dhan.co");
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        RestClientDhanHistoricalHttpTransport http = new RestClientDhanHistoricalHttpTransport(builder.build());
        server.expect(requestTo("https://api.dhan.co/v2/charts/historical"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("access-token", "placeholder-token"))
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andExpect(content().json("{\"securityId\":\"SEC-1\",\"exchangeSegment\":\"NSE_EQ\","
                        + "\"instrument\":\"EQUITY\",\"fromDate\":\"2024-01-02\",\"toDate\":\"2024-01-03\"}"))
                .andRespond(withSuccess("{\"timestamp\":[],\"open\":[],\"high\":[],\"low\":[],"
                        + "\"close\":[],\"volume\":[]}", MediaType.APPLICATION_JSON));
        http.post("/v2/charts/historical", "placeholder-token", Map.of(
                "securityId", "SEC-1", "exchangeSegment", "NSE_EQ", "instrument", "EQUITY",
                "fromDate", "2024-01-02", "toDate", "2024-01-03"));
        server.verify();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = HistoricalInterval.class, names = {"MINUTE", "DAY"})
    void contiguousHalfOpenRequestsRetainExactlyOneBoundaryCandle(HistoricalInterval interval) {
        var start = interval == HistoricalInterval.DAY ? Instant.parse("2024-01-01T18:30:00Z") : FROM;
        var boundary = start.plusSeconds(2 * 86400);
        var end = start.plusSeconds(4 * 86400);
        var chunker = new com.marketdata.historical.chunk.HistoricalDateChunker(
                new com.marketdata.historical.chunk.DateWindowValidator(java.time.Clock.systemUTC()), properties);
        var windows = chunker.partitionIntoChunks(start, end, interval);
        assertEquals(2, windows.size());
        // Both adjacent provider responses include the same edge coordinate.
        when(transport.post(anyString(), anyString(), any()))
                .thenReturn(response(Long.toString(boundary.getEpochSecond())));
        var selected = windows.stream().flatMap(window -> client.fetchCandles(TOKEN, window.fromTimestamp(),
                window.toTimestamp(), interval, false, true).stream()).toList();
        assertEquals(1, selected.size());
        assertEquals(boundary, selected.getFirst().bucketStartTime());
        assertEquals(123L, selected.getFirst().openInterest());
        assertEquals("DHAN", selected.getFirst().sourceProvider());
        assertEquals(windows.getFirst().toTimestamp(), windows.getLast().fromTimestamp());
    }

    private JsonNode response(String timestamp) {
        return JSON.valueToTree(Map.of(
                "timestamp", List.of(Long.parseLong(timestamp)),
                "open", List.of(10.0), "high", List.of(12.0), "low", List.of(9.0),
                "close", List.of(11.0), "volume", List.of(100L), "open_interest", List.of(123L)));
    }

    private static DhanInstrumentMapping mapping(InstrumentType type, UUID version) {
        return new DhanInstrumentMapping(TOKEN, version == null ? UUID.randomUUID() : version,
                "SEC-1", "NSE_EQ", "EQUITY", "NSE", "NSE", null, "SAMPLE",
                type, null, null, null, 1, new BigDecimal("0.05"));
    }

    private static DhanInstrumentMapping chartMapping(UUID version, String segment, String instrument) {
        return new DhanInstrumentMapping(TOKEN, version, "SEC-1", segment, instrument, "NSE", "NSE",
                null, "SAMPLE", InstrumentType.EQ, null, null, null, 1, new BigDecimal("0.05"));
    }

    private static ApplicationProperties dhanProperties(
            String unit, String boundary, boolean enabled, String token
    ) {
        return dhanProperties(unit, boundary, enabled, token, "Asia/Kolkata");
    }

    private static ApplicationProperties dhanProperties(
            String unit, String boundary, boolean enabled, String token, String timezone
    ) {
        return dhanProperties(unit, boundary, enabled, token, timezone, "UNIX_1970", 3);
    }

    private static ApplicationProperties dhanProperties(
            String unit, String boundary, boolean enabled, String token, String timezone, String epoch, int rate
    ) {
        ApplicationProperties base = HistoricalTestProperties.create();
        return new ApplicationProperties(
                new ApplicationProperties.Provider("dhan", base.provider().kite(),
                        new ApplicationProperties.Dhan(enabled, token, unit, epoch, boundary, timezone, rate,
                                false, "", "", 0, 0, "", "", false)),
                base.ingestion(), base.buffer(), base.health(), base.historical());
    }

    @Configuration
    @Import({KiteHistoricalClientImpl.class, DhanHistoricalClient.class, DhanRequestRateLimiter.class,
            DhanAuthServiceImpl.class})
    static class ProviderConditions {
        @Bean com.marketdata.instrument.canonical.HistoricalContracts vintages() {
            return mock(com.marketdata.instrument.canonical.HistoricalContracts.class);
        }
        @Bean com.marketdata.instrument.canonical.CanonicalInstrumentMappingService identity() {
            return mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        }
        @Bean BrokerSessionClient authService() { return mock(BrokerSessionClient.class); }
        @Bean HistoricalRateLimiter kiteLimiter() { return mock(HistoricalRateLimiter.class); }
        @Bean HistoricalApiClientFactory apiFactory() { return mock(HistoricalApiClientFactory.class); }
        @Bean DhanHistoricalHttpTransport dhanTransport() { return mock(DhanHistoricalHttpTransport.class); }
        @Bean DhanInstrumentMappingResolver dhanMappingResolver() { return mock(DhanInstrumentMappingResolver.class); }
        @Bean SimpleMeterRegistry meterRegistry() { return new SimpleMeterRegistry(); }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(ApplicationProperties.class)
    static class PropertiesBinding {}

    @Test void requestMustNotOutliveTheIdentifiedContract() {
        var expiry=LocalDate.now().plusYears(2);
        var option=new DhanInstrumentMapping(TOKEN,UUID.randomUUID(),"SEC-1","NSE_FNO","OPTIDX",
                "NFO","NFO-OPT","INDEX","INDEX25000CE",InstrumentType.CE,expiry,new BigDecimal("25000"),
                OptionType.CE,50,new BigDecimal("0.05"));
        when(resolver.resolve(eq(TOKEN),any(),any())).thenReturn(option);
        var from=expiry.plusDays(1).atStartOfDay(java.time.ZoneOffset.UTC).toInstant();
        when(transport.post(anyString(),anyString(),any())).thenReturn(response(Long.toString(from.getEpochSecond())));
        boolean rejected=false;
        try {client.fetchCandles(TOKEN,from,from.plusSeconds(60),HistoricalInterval.MINUTE,false,true);}
        catch (HistoricalClientException expected) {rejected=true;}
        System.out.println("A2 DHAN "+rejected+","+mockingDetails(transport).getInvocations().size());
        assertTrue(rejected);
        verifyNoInteractions(transport);
    }

    @Test
    void transportRejectsAmbiguousNumbersAndKeepsExactLexicalValue() {
        RestClient.Builder builder = RestClient.builder().baseUrl("https://fixture.invalid");
        var server = MockRestServiceServer.bindTo(builder).build();
        var http = new RestClientDhanHistoricalHttpTransport(builder.build());
        String endpoint = "/v2/charts/intraday";
        server.expect(requestTo("https://fixture.invalid" + endpoint))
                .andRespond(withSuccess("{\"close\":[25000.1499999999999999]}", MediaType.APPLICATION_JSON));
        server.expect(requestTo("https://fixture.invalid" + endpoint))
                .andRespond(withSuccess("{\"volume\":[0],\"volume\":[1]}", MediaType.APPLICATION_JSON));
        var value = http.post(endpoint, "fixture", Map.of()).get("close").get(0).decimalValue();
        System.out.println("FIELDS exact historical transport " + value);
        org.junit.jupiter.api.Assertions.assertAll(
                () -> assertEquals(0, value.compareTo(new java.math.BigDecimal("25000.1499999999999999"))),
                () -> assertThrows(HistoricalClientException.class, () -> http.post(endpoint, "fixture", Map.of())));
        server.verify();
    }

    @Test
    void rejectsCandlesThatWouldRoundInPrimaryStorage() {
        var price = new java.math.BigDecimal("25000.1500001");
        assertThrows(IllegalArgumentException.class, () ->
                new com.marketdata.historical.model.HistoricalCandleRecord(TOKEN, FROM, FROM.plusSeconds(60),
                        HistoricalInterval.MINUTE, price, price, price, price, 0, 0L, "DHAN"));
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="phase9.bss",matches=".+")
    void managedHistoryPinsOneGenerationAcrossFixedAndRollingRequests(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        try (var pg=io.zonky.test.db.postgres.embedded.EmbeddedPostgres.builder().start();
             var sessions=new PackagedSessions(pg,dir,false);
             var app=new org.springframework.context.annotation.AnnotationConfigApplicationContext()) {
            var config=new ApplicationProperties(new ApplicationProperties.Provider("dhan",
                    properties.provider().kite(),sessions.configuration(true)),properties.ingestion(),
                    properties.buffer(),properties.health(),properties.historical());
            assertTrue(config.isDhanHistoricalConfigurationValid());
            org.springframework.test.context.support.TestPropertySourceUtils.addInlinedPropertiesToEnvironment(
                    app,"marketdata.live.role=HISTORICAL");
            app.getBeanFactory().registerSingleton("config",config);
            app.getBeanFactory().registerSingleton("mapper",new ObjectMapper().findAndRegisterModules());
            app.register(DhanAuthServiceImpl.class,DhanHistoricalProviderHealthIndicator.class);
            app.refresh();
            var auth=app.getBean(DhanAuthServiceImpl.class);
            var health=app.getBean(DhanHistoricalProviderHealthIndicator.class);
            assertEquals("missing-session",health.health().getDetails().get("state"));
            sessions.issue(1);
            waitGeneration(auth,1);
            assertFalse(auth.claim(1));
            assertEquals("configured",health.health().getDetails().get("state"));
            var hits=new java.util.concurrent.atomic.AtomicInteger();
            var errors=new java.util.concurrent.atomic.AtomicInteger();
            var server=com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1",0),0);
            server.createContext("/v2/charts/",ex -> {
                int n=hits.incrementAndGet();
                String header=ex.getRequestHeaders().getFirst("access-token");
                if (!("synthetic_market_"+(n<=4 ? 1 : 2)).equals(header)) errors.incrementAndGet();
                String route=ex.getRequestURI().getPath();
                byte[] data=(route.endsWith("/rollingoption") ? """
                        {"data":{"ce":{"timestamp":[1704153600],"close":[132.125],"oi":[0],
                          "iv":[12.34],"strike":[21500],"spot":[21501.2]}}}
                        """ : response("1704167100").toString()).getBytes(java.nio.charset.StandardCharsets.UTF_8);
                if (n==4) {
                    try { sessions.issue(2); waitGeneration(auth,2); }
                    catch (Throwable e) { errors.incrementAndGet(); }
                }
                ex.getResponseHeaders().add("Content-Type","application/json");
                ex.sendResponseHeaders(200,data.length);
                try (ex) { ex.getResponseBody().write(data); }
            });
            server.start();
            try {
                var http=new RestClientDhanHistoricalHttpTransport(RestClient.builder()
                        .baseUrl("http://127.0.0.1:"+server.getAddress().getPort()).build());
                var limiter=new DhanRequestRateLimiter(config);
                var fixed=new DhanHistoricalClient(config,http,resolver,limiter,meters,auth);
                var rolling=new DhanRollingOptionClient(config,http,limiter,meters,auth);
                var minute=fixed.fetchCandles(TOKEN,FROM,TO,HistoricalInterval.MINUTE,false,true).getFirst();
                assertEquals(123L,minute.openInterest());
                var daily=fixed.fetchCandles(TOKEN,Instant.parse("2024-01-01T18:30:00Z"),
                        Instant.parse("2024-01-02T18:30:00Z"),HistoricalInterval.DAY,false,false).getFirst();
                assertEquals(0,daily.close().compareTo(new BigDecimal("11")));
                var req=new RollingOptionSeriesRequest("13","NSE_FNO","OPTIDX",RollingOptionExpiryFlag.WEEK,
                        0,"ATM",OptionType.CE,List.of(RollingOptionDataField.CLOSE,RollingOptionDataField.OI,
                        RollingOptionDataField.IV,RollingOptionDataField.STRIKE,RollingOptionDataField.SPOT),
                        LocalDate.parse("2024-01-02"),LocalDate.parse("2024-01-03"),5);
                assertEquals(0L,rolling.fetchSeries(req).getFirst().openInterest());
                var stale=assertThrows(HistoricalClientException.class,() ->
                        fixed.fetchCandles(TOKEN,FROM,TO,HistoricalInterval.MINUTE,false,true));
                assertTrue(stale.retryable());
                assertEquals(minute,fixed.fetchCandles(TOKEN,FROM,TO,HistoricalInterval.MINUTE,false,true).getFirst());
                assertEquals(0,rolling.fetchSeries(req).getFirst().impliedVolatility().compareTo(new BigDecimal("12.34")));
                var current=auth.current().orElseThrow();
                auth.denyData(current);
                assertTrue(auth.active(current));
                assertEquals("entitlement-denied",health.health().getDetails().get("state"));
                assertFalse(assertThrows(HistoricalClientException.class,() ->
                        fixed.fetchCandles(TOKEN,FROM,TO,HistoricalInterval.MINUTE,false,true)).retryable());
                assertFalse(assertThrows(HistoricalClientException.class,() -> rolling.fetchSeries(req)).retryable());
                assertEquals(6,hits.get());
                assertEquals(0,errors.get());
            } finally { server.stop(0); }
        }
    }

    private static void waitGeneration(DhanAuthServiceImpl service,int expected) {
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(8)).until(() -> {
            service.poll();
            return service.current().filter(s -> s.generation()==expected).isPresent();
        });
    }
}
