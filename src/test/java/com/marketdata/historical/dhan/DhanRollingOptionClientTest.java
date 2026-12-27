package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.dhan.rollingoption.RollingOptionDataField;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.historical.dhan.rollingoption.RollingOptionObservation;
import com.marketdata.historical.dhan.rollingoption.RollingOptionSeriesRequest;
import com.marketdata.instrument.model.OptionType;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Tests for the vendor side envelope, HTTP page boundaries and legacy flat arrays.
 */
class DhanRollingOptionClientTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final LocalDate FROM = LocalDate.parse("2024-01-02");
    private static final LocalDate TO = LocalDate.parse("2024-01-03");

    private DhanHistoricalHttpTransport transport;
    private SimpleMeterRegistry meters;
    private DhanRollingOptionClient client;

    @BeforeEach
    void setUp() {
        transport = mock(DhanHistoricalHttpTransport.class);
        meters = new SimpleMeterRegistry();
        client = new DhanRollingOptionClient(properties(true), transport, meters);
    }

    private static ApplicationProperties properties(boolean rollingOptionEnabled) {
        ApplicationProperties base = HistoricalTestProperties.create();
        return new ApplicationProperties(
                new ApplicationProperties.Provider("dhan", base.provider().kite(),
                        new ApplicationProperties.Dhan(true, "test-token", "SECOND", "UNIX_1970",
                                "EXCLUSIVE", "Asia/Kolkata", 3,
                                false, "", "", 0, 0, "", "", rollingOptionEnabled)),
                base.ingestion(), base.buffer(), base.health(), base.historical());
    }

    private RollingOptionSeriesRequest request() {
        return request(List.of(RollingOptionDataField.OPEN, RollingOptionDataField.HIGH,
                RollingOptionDataField.LOW, RollingOptionDataField.CLOSE, RollingOptionDataField.VOLUME,
                RollingOptionDataField.OI, RollingOptionDataField.STRIKE, RollingOptionDataField.SPOT,
                RollingOptionDataField.IV));
    }

    private RollingOptionSeriesRequest request(List<RollingOptionDataField> requiredData) {
        return new RollingOptionSeriesRequest("13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK,
                0, "ATM", OptionType.CE, requiredData, FROM, TO, 5);
    }

    @Test
    void throwsWhenRollingOptionFeatureIsDisabled() {
        DhanRollingOptionClient disabled = new DhanRollingOptionClient(properties(false), transport, meters);
        assertThrows(HistoricalClientException.class, () -> disabled.fetchSeries(request()));
        verifyNoInteractions(transport);
    }

    @Test
    void buildsRequestBodyMatchingTheVerifiedDhanSchema() {
        JsonNode response = emptyResponse();
        when(transport.post(eq("/v2/charts/rollingoption"), eq("test-token"), any())).thenReturn(response);

        client.fetchSeries(request());

        @SuppressWarnings("unchecked")
        var bodyCaptor = org.mockito.ArgumentCaptor.forClass(java.util.Map.class);
        verify(transport).post(eq("/v2/charts/rollingoption"), eq("test-token"), bodyCaptor.capture());
        var body = bodyCaptor.getValue();
        assertEquals("13", body.get("securityId"));
        assertEquals("NSE_FNO", body.get("exchangeSegment"));
        assertEquals("OPTIDX", body.get("instrument"));
        assertEquals("WEEK", body.get("expiryFlag"));
        assertEquals(0, body.get("expiryCode"));
        assertEquals("ATM", body.get("strike"));
        assertEquals("CALL", body.get("drvOptionType"));
        assertEquals("2024-01-02", body.get("fromDate"));
        assertEquals("2024-01-03", body.get("toDate"));
        assertEquals(5, body.get("interval"));
        assertEquals(List.of("open", "high", "low", "close", "volume", "oi", "strike", "spot", "iv"),
                body.get("requiredData"));
    }

    @Test
    void mapsAValidRollingOptionResponse() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600, 1704153900],
                  "open": [120.5, 122.0],
                  "high": [125.0, 124.0],
                  "low": [119.0, 121.0],
                  "close": [122.0, 123.5],
                  "volume": [1000, 1500],
                  "oi": [50000, 51000],
                  "strike": [21500, 21500],
                  "spot": [21498.3, 21505.1],
                  "iv": [14.2, 14.5]
                }
                """);
        when(transport.post(eq("/v2/charts/rollingoption"), eq("test-token"), any())).thenReturn(response);

        List<RollingOptionObservation> observations = client.fetchSeries(request());

        assertEquals(2, observations.size());
        RollingOptionObservation first = observations.get(0);
        assertEquals("13", first.underlyingSecurityId());
        assertEquals(RollingOptionExpiryFlag.WEEK, first.expiryFlag());
        assertEquals(OptionType.CE, first.optionType());
        assertEquals("ATM", first.strike());
        assertEquals(Instant.ofEpochSecond(1704153600L), first.observationTime());
        assertEquals(new BigDecimal("120.5"), first.open());
        assertEquals(50000L, first.openInterest());
        assertEquals(new BigDecimal("21500"), first.actualStrike());
        assertEquals(new BigDecimal("21498.3"), first.underlyingSpot());
        assertEquals(new BigDecimal("14.2"), first.impliedVolatility());
        assertEquals("DHAN", first.sourceProvider());
    }

    @Test
    void onlyPopulatesFieldsThatWereActuallyRequested() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600],
                  "open": [120.5],
                  "close": [122.0]
                }
                """);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response);

        List<RollingOptionObservation> observations = client.fetchSeries(
                request(List.of(RollingOptionDataField.OPEN, RollingOptionDataField.CLOSE)));

        RollingOptionObservation observation = observations.get(0);
        assertEquals(new BigDecimal("120.5"), observation.open());
        assertEquals(new BigDecimal("122.0"), observation.close());
        assertNull(observation.high());
        assertNull(observation.low());
        assertNull(observation.volume());
        assertNull(observation.openInterest());
        assertNull(observation.actualStrike());
        assertNull(observation.underlyingSpot());
        assertNull(observation.impliedVolatility());
    }

    @Test
    void rejectsResponseMissingAnArrayThatWasActuallyRequested() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600, 1704153900],
                  "open": [120.5]
                }
                """);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response);

        assertThrows(HistoricalClientException.class,
                () -> client.fetchSeries(request(List.of(RollingOptionDataField.OPEN))));
    }

    @Test
    void rejectsOutOfOrderTimestamps() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153900, 1704153600],
                  "open": [120.5, 122.0]
                }
                """);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response);

        assertThrows(HistoricalClientException.class,
                () -> client.fetchSeries(request(List.of(RollingOptionDataField.OPEN))));
    }

    @Test
    void retriesOnRetryableHttpFailureThenSucceeds() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600],
                  "open": [120.5]
                }
                """);
        when(transport.post(anyString(), anyString(), any()))
                .thenThrow(new DhanHttpException(503, true))
                .thenReturn(response);

        List<RollingOptionObservation> observations = client.fetchSeries(
                request(List.of(RollingOptionDataField.OPEN)));

        assertEquals(1, observations.size());
        verify(transport, times(2)).post(anyString(), anyString(), any());
    }

    @Test
    void wrapsNonRetryableHttpFailure() {
        when(transport.post(anyString(), anyString(), any())).thenThrow(new DhanHttpException(400, false));

        assertThrows(HistoricalClientException.class, () -> client.fetchSeries(request()));
        verify(transport, times(1)).post(anyString(), anyString(), any());
    }

    private JsonNode emptyResponse() {
        try {
            return JSON.readTree("""
                    {
                      "timestamp": [],
                      "open": [],
                      "high": [],
                      "low": [],
                      "close": [],
                      "volume": [],
                      "oi": [],
                      "strike": [],
                      "spot": [],
                      "iv": []
                    }
                    """);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
    @Test
    void vendorSideEnvelopeRetainsZeroWithNoOppositeLegFallback() throws Exception {
        var leg = JSON.readTree("""
                {"timestamp":[1704153600],"close":[132.125],"oi":[0],"iv":[12.34],"strike":[21500],"spot":[21501.2]}
                """);
        var request = request(List.of(RollingOptionDataField.CLOSE,RollingOptionDataField.OI,
                RollingOptionDataField.IV,RollingOptionDataField.STRIKE,RollingOptionDataField.SPOT));
        var pe = new RollingOptionSeriesRequest("13","NSE_FNO","OPTIDX",RollingOptionExpiryFlag.WEEK,
                0,"ATM",OptionType.PE,request.requiredData(),FROM,TO,5);
        var ceOnly = JSON.createObjectNode().set("ce",leg);
        var put = JSON.createObjectNode().set("pe",leg);
        var wrapped = JSON.createObjectNode().set("data",put);
        when(transport.post(any(),any(),any())).thenReturn(ceOnly,ceOnly,wrapped);
        var row = client.fetchSeries(request).getFirst();
        assertEquals(OptionType.CE,row.optionType());
        assertEquals(0L,row.openInterest());
        assertEquals(0,row.impliedVolatility().compareTo(new BigDecimal("12.34")));
        assertEquals(0,row.actualStrike().compareTo(new BigDecimal("21500")));
        assertThrows(HistoricalClientException.class,() -> client.fetchSeries(pe));
        assertEquals(OptionType.PE,client.fetchSeries(pe).getFirst().optionType());
    }

    @Test
    void sixtyDayJobUsesBoundedVendorWindows() {
        var dates = new java.util.ArrayList<String>();
        var req = new RollingOptionSeriesRequest("13","NSE_FNO","OPTIDX",RollingOptionExpiryFlag.WEEK,
                0,"ATM",OptionType.CE,List.of(RollingOptionDataField.CLOSE),FROM,FROM.plusDays(60),5);
        when(transport.post(any(),any(),any())).thenAnswer(call -> {
            java.util.Map<?,?> body = call.getArgument(2);
            var start = LocalDate.parse(body.get("fromDate").toString());
            var end = LocalDate.parse(body.get("toDate").toString());
            dates.add(start+"/"+end);
            var result = JSON.createObjectNode();
            result.putArray("timestamp").add(start.atTime(10,0).atZone(java.time.ZoneId.of("Asia/Kolkata")).toEpochSecond());
            result.putArray("close").add(100);
            return result;
        });
        var result = client.fetchSeries(req);
        assertEquals(List.of(FROM+"/"+FROM.plusDays(30),FROM.plusDays(30)+"/"+FROM.plusDays(60)),dates);
        assertEquals(2,result.size());
        assertTrue(result.getFirst().observationTime().isBefore(result.getLast().observationTime()));
    }

    @Test
    void rejectsRoundingAndWrongPageButCanUseInclusiveEnd() throws Exception {
        var req = request(List.of(RollingOptionDataField.CLOSE));
        var price = JSON.readTree("{\"timestamp\":[1704153600],\"close\":[1.12345]}");
        var late = JSON.readTree("{\"timestamp\":[1704240000],\"close\":[123]}");
        when(transport.post(any(),any(),any())).thenReturn(price,late,emptyResponse());
        assertThrows(HistoricalClientException.class,() -> client.fetchSeries(req));
        assertThrows(HistoricalClientException.class,() -> client.fetchSeries(req));
        org.springframework.test.util.ReflectionTestUtils.setField(client,"endBoundary",
                ApplicationProperties.IntradayEndBoundary.INCLUSIVE);
        client.fetchSeries(req);
        verify(transport).post(any(),any(),argThat(body -> FROM.toString().equals(((java.util.Map<?,?>)body).get("toDate"))));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"ATM,WEEK,0,21500", "ATM-1,WEEK,1,21450",
            "ATM+1,WEEK,1,21550", "ATM+1,MONTH,1,21550"})
    void strikeChangesByDateWithinOneRelativeSeries(String coordinate, RollingOptionExpiryFlag family,
                                                     int ordinal, int firstStrike) throws Exception {
        var req = new RollingOptionSeriesRequest("13", "NSE_FNO", "OPTIDX", family, ordinal, coordinate,
                OptionType.CE, List.of(RollingOptionDataField.IV, RollingOptionDataField.STRIKE),
                FROM, FROM.plusDays(2), 5);
        var response = JSON.readTree("""
                {"ce":{"timestamp":[1704168000,1704254400],"strike":[%d,%d],"iv":[0,18.1234]}}
                """.formatted(firstStrike, firstStrike + 50));
        when(transport.post(any(), any(), any())).thenAnswer(call -> {
            java.util.Map<?, ?> body = call.getArgument(2);
            assertEquals(coordinate, body.get("strike"));
            assertEquals(family.name(), body.get("expiryFlag"));
            assertEquals(ordinal, body.get("expiryCode"));
            return response;
        });
        var rows = client.fetchSeries(req);
        assertEquals(2, rows.size());
        for (int day = 0; day < 2; day++) {
            var row = rows.get(day);
            assertEquals(FROM.plusDays(day), row.observationTime().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate());
            assertEquals(coordinate, row.strike());
            assertEquals(family, row.expiryFlag());
            assertEquals(ordinal, row.expiryCode());
            assertEquals(BigDecimal.valueOf(firstStrike + day * 50L), row.actualStrike());
            assertEquals(day == 0 ? BigDecimal.ZERO : new BigDecimal("18.1234"), row.impliedVolatility());
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {1, 30, 31})
    void allDailyEdgesSurviveExclusivePageCuts(int days) {
        var req = new RollingOptionSeriesRequest("13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.MONTH, 1,
                "ATM", OptionType.CE, List.of(RollingOptionDataField.IV), FROM, FROM.plusDays(days), 5);
        when(transport.post(any(), any(), any())).thenAnswer(call -> {
            java.util.Map<?, ?> body = call.getArgument(2);
            var start = LocalDate.parse(body.get("fromDate").toString());
            var end = LocalDate.parse(body.get("toDate").toString());
            assertTrue(start.isBefore(end));
            assertFalse(end.isAfter(start.plusDays(30)));
            var response = JSON.createObjectNode();
            var times = response.putArray("timestamp");
            var values = response.putArray("iv");
            start.datesUntil(end).forEach(day -> {
                times.add(day.atTime(9, 30).atZone(java.time.ZoneId.of("Asia/Kolkata")).toEpochSecond());
                values.add(0);
            });
            return response;
        });
        var rows = client.fetchSeries(req);
        verify(transport, times(days == 31 ? 2 : 1)).post(any(), any(), any());
        assertEquals(days, rows.size());
        for (int day = 0; day < days; day++) {
            assertEquals(Instant.ofEpochSecond(1704168000L + day * 86400L), rows.get(day).observationTime());
            assertNull(rows.get(day).actualStrike());
            assertEquals(BigDecimal.ZERO, rows.get(day).impliedVolatility());
        }
    }

    @Test
    void missingOrMalformedRequestedIvCannotBecomeZero() throws Exception {
        var req = request(List.of(RollingOptionDataField.IV));
        when(transport.post(any(), any(), any())).thenReturn(JSON.readTree("""
                {"ce":{"timestamp":[1704168000]}}
                """), JSON.readTree("""
                {"ce":{"timestamp":[1704168000],"iv":["bad"]}}
                """));
        assertThrows(HistoricalClientException.class, () -> client.fetchSeries(req));
        assertThrows(HistoricalClientException.class, () -> client.fetchSeries(req));
    }

}
