package com.marketdata.historical.dhan;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.fasterxml.jackson.databind.JsonNode;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.model.InstrumentType;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "marketdata.provider.historical-selection", havingValue = "dhan")
public class DhanHistoricalClient implements HistoricalMarketDataProvider {
    private static final String DAILY_ENDPOINT = "/v2/charts/historical";
    private static final String INTRADAY_ENDPOINT = "/v2/charts/intraday";
    private static final Duration MAX_INTRADAY_REQUEST = Duration.ofDays(90);
    private static final Instant EPOCH_1980 = Instant.parse("1980-01-01T00:00:00Z");
    private static final int MAX_RETRIES = 2;
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter DATE_TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final ApplicationProperties properties;
    private final DhanAuthService auth;
    private final DhanHistoricalHttpTransport transport;
    private final DhanInstrumentMappingResolver mappingResolver;
    private final DhanRequestRateLimiter requestLimiter;
    private final MeterRegistry meters;
    private final ZoneId requestZone;
    private final ApplicationProperties.TimestampUnit timestampUnit;
    private final Instant timestampEpoch;
    private final ApplicationProperties.IntradayEndBoundary endBoundary;

    /**
     * Test/legacy convenience constructor: builds its own private rate limiter. Production
     * wiring uses the {@link #DhanHistoricalClient(ApplicationProperties,
     * DhanHistoricalHttpTransport, DhanInstrumentMappingResolver, DhanRequestRateLimiter,
     * MeterRegistry, DhanAuthService)} overload below so this client shares the same Dhan request budget with
     * {@link DhanRollingOptionClient} (Batch 4 / Task 2.5).
     */
    public DhanHistoricalClient(
            ApplicationProperties properties,
            DhanHistoricalHttpTransport transport,
            DhanInstrumentMappingResolver mappingResolver,
            MeterRegistry meters
    ) {
        this(properties, transport, mappingResolver, new DhanRequestRateLimiter(properties), meters);
    }

    public DhanHistoricalClient(
            ApplicationProperties properties,
            DhanHistoricalHttpTransport transport,
            DhanInstrumentMappingResolver mappingResolver,
            DhanRequestRateLimiter requestLimiter,
            MeterRegistry meters
    ) {
        this(properties, transport, mappingResolver, requestLimiter, meters, new DhanAuthServiceImpl(properties));
    }

    @org.springframework.beans.factory.annotation.Autowired
    public DhanHistoricalClient(
            ApplicationProperties properties,
            DhanHistoricalHttpTransport transport,
            DhanInstrumentMappingResolver mappingResolver,
            DhanRequestRateLimiter requestLimiter,
            MeterRegistry meters,
            DhanAuthService auth
    ) {
        this.auth = auth;
        this.properties = properties;
        this.transport = transport;
        this.mappingResolver = mappingResolver;
        this.meters = meters;
        this.requestLimiter = requestLimiter;
        this.requestZone = ZoneId.of(properties.provider().dhan().requestTimezone());
        this.timestampUnit = ApplicationProperties.TimestampUnit.valueOf(
                properties.provider().dhan().timestampUnit().trim().toUpperCase(Locale.ROOT));
        this.timestampEpoch = switch (ApplicationProperties.TimestampEpoch.valueOf(
                properties.provider().dhan().timestampEpoch().trim().toUpperCase(Locale.ROOT))) {
            case UNIX_1970 -> Instant.EPOCH;
            case EPOCH_1980 -> EPOCH_1980;
        };
        this.endBoundary = ApplicationProperties.IntradayEndBoundary.valueOf(
                properties.provider().dhan().intradayEndBoundary().trim().toUpperCase(Locale.ROOT));
    }

    @Override
    public List<HistoricalCandleRecord> fetchCandles(
            long instrumentToken,
            Instant from,
            Instant to,
            HistoricalInterval interval,
            boolean continuous,
            boolean fetchOpenInterest
    ) {
        if (!properties.historical().enabled() || !properties.provider().dhan().enabled()) {
            throw new HistoricalClientException("Dhan historical data is disabled");
        }
        if (from == null || to == null || !to.isAfter(from) || interval == null) {
            throw new HistoricalClientException("Dhan historical request has an invalid time range or interval");
        }
        if (continuous) {
            throw new HistoricalClientException("Dhan historical continuous-contract requests are unsupported");
        }
        Integer dhanInterval = interval(interval);
        DhanInstrumentMapping mapping = mappingResolver.resolve(instrumentToken,from,to);
        if ((mapping.identityInstrumentType() == InstrumentType.CE
                || mapping.identityInstrumentType() == InstrumentType.PE
                || mapping.identityInstrumentType() == InstrumentType.FUT)
                && mapping.identityExpiry() != null
                && mapping.identityExpiry().isBefore(LocalDate.now(requestZone))) {
            throw new HistoricalClientException("Dhan historical expired-contract requests are not supported");
        }

        if (mapping.identityExpiry()!=null && to.isAfter(mapping.identityExpiry().plusDays(1)
                .atStartOfDay(requestZone).toInstant()))
            throw new HistoricalClientException("Dhan historical request exceeds contract validity");
        mappingResolver.requireWindow(mapping,from,to);
        var session = DhanHistoricalSession.begin(auth);
        if (interval == HistoricalInterval.DAY) {
            var records = fetchDaily(session, instrumentToken, mapping, from, to, fetchOpenInterest);
            mappingResolver.requireWindow(mapping,from,to);
            session.requireCurrent();
            return records;
        }
        List<HistoricalCandleRecord> result = new ArrayList<>();
        Instant chunkStart = from;
        while (chunkStart.isBefore(to)) {
            Instant chunkEnd = chunkStart.plus(MAX_INTRADAY_REQUEST);
            if (chunkEnd.isAfter(to)) chunkEnd = to;
            result.addAll(fetchIntradayChunk(session, instrumentToken, mapping, chunkStart, chunkEnd,
                    interval, dhanInterval, fetchOpenInterest));
            chunkStart = chunkEnd;
        }
        mappingResolver.requireWindow(mapping,from,to);
        session.requireCurrent();
        return result;
    }

    @Override
    public boolean isEntitlementActive() {
        return properties.historical().enabled() && properties.provider().dhan().enabled()
                && "dhan".equalsIgnoreCase(properties.provider().historicalSelection())
                && properties.isDhanHistoricalConfigurationValid() && !auth.dataDenied() && auth.current().isPresent();
    }

    @Override
    public com.marketdata.instrument.canonical.ProviderName providerName() {
        return com.marketdata.instrument.canonical.ProviderName.DHAN;
    }

    private List<HistoricalCandleRecord> fetchDaily(
            DhanHistoricalSession session, long token, DhanInstrumentMapping mapping, Instant from, Instant to, boolean fetchOi
    ) {
        LocalDateTime fromLocal = LocalDateTime.ofInstant(from, requestZone);
        LocalDateTime toLocal = LocalDateTime.ofInstant(to, requestZone);
        if (!fromLocal.toLocalTime().equals(java.time.LocalTime.MIDNIGHT)
                || !toLocal.toLocalTime().equals(java.time.LocalTime.MIDNIGHT)) {
            throw new HistoricalClientException("Dhan daily requests require date-aligned half-open range boundaries");
        }
        Map<String, Object> body = requestBody(mapping, fromLocal.format(DATE_FORMAT), toLocal.format(DATE_FORMAT), fetchOi);
        return requestAndMap(session, DAILY_ENDPOINT, body, token, HistoricalInterval.DAY, from, to, fetchOi);
    }

    private List<HistoricalCandleRecord> fetchIntradayChunk(
            DhanHistoricalSession session, long token, DhanInstrumentMapping mapping, Instant from, Instant to,
            HistoricalInterval interval, int dhanInterval, boolean fetchOi
    ) {
        LocalDateTime fromLocal = LocalDateTime.ofInstant(from, requestZone);
        LocalDateTime toLocal = LocalDateTime.ofInstant(to, requestZone);
        if (from.getNano() != 0 || to.getNano() != 0) {
            throw new HistoricalClientException("Dhan intraday request boundaries must have whole-second precision");
        }
        if (endBoundary == ApplicationProperties.IntradayEndBoundary.INCLUSIVE) {
            toLocal = LocalDateTime.ofInstant(to.minusSeconds(1), requestZone);
        }
        Map<String, Object> body = requestBody(
                mapping, fromLocal.format(DATE_TIME_FORMAT), toLocal.format(DATE_TIME_FORMAT), fetchOi);
        body.put("interval", dhanInterval);
        return requestAndMap(session, INTRADAY_ENDPOINT, body, token, interval, from, to, fetchOi);
    }

    private Map<String, Object> requestBody(
            DhanInstrumentMapping mapping, String fromDate, String toDate, boolean fetchOi
    ) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("securityId", mapping.securityId());
        body.put("exchangeSegment", mapping.exchangeSegment());
        body.put("instrument", mapping.instrument());
        body.put("fromDate", fromDate);
        body.put("toDate", toDate);
        if (fetchOi) body.put("oi", true);
        return body;
    }

    private JsonNode postWithRetry(DhanHistoricalSession session, String endpoint, Map<String, Object> body) {
        for (int attempt = 0; ; attempt++) {
            long started = System.nanoTime();
            requestLimiter.acquire();
            try {
                return session.post(transport, endpoint, body);
            } catch (DhanHttpException failure) {
                requestLimiter.defer(failure.retryAfter());
                if (failure.retryable() && attempt < MAX_RETRIES) {
                    meters.counter("historical.provider.requests", "provider", "dhan", "outcome", "retry").increment();
                    recordLatency("retry", started);
                    pauseBeforeRetry(attempt);
                    continue;
                }
                if (failure.statusCode() == 429) {
                    throw new HistoricalClientException("Dhan historical request rate limited", failure, true);
                }
                throw new HistoricalClientException("Dhan historical request failed (HTTP "
                        + (failure.statusCode() == 0 ? "network" : failure.statusCode()) + ")", failure,
                        failure.retryable());
            } finally {
                requestLimiter.release();
            }
        }
    }

    private List<HistoricalCandleRecord> requestAndMap(
            DhanHistoricalSession session, String endpoint, Map<String, Object> body, long token, HistoricalInterval interval,
            Instant from, Instant to, boolean fetchOi
    ) {
        long started = System.nanoTime();
        try {
            JsonNode response = postWithRetry(session, endpoint, body);
            if (response == null) throw new HistoricalClientException("Dhan historical response was empty");
            List<HistoricalCandleRecord> candles = mapResponse(token, interval, from, to, fetchOi, response);
            meters.counter("historical.provider.requests", "provider", "dhan", "outcome", "success").increment();
            recordLatency("success", started);
            return candles;
        } catch (RuntimeException failure) {
            meters.counter("historical.provider.requests", "provider", "dhan", "outcome", "failure").increment();
            recordLatency("failure", started);
            throw failure;
        }
    }

    private void pauseBeforeRetry(int attempt) {
        try {
            TimeUnit.MILLISECONDS.sleep(100L * (attempt + 1));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new HistoricalClientException("Interrupted before Dhan historical retry", interrupted, true);
        }
    }

    private void recordLatency(String outcome, long started) {
        Timer.builder("historical.provider.request.latency")
                .tag("provider", "dhan")
                .tag("outcome", outcome)
                .register(meters)
                .record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
    }

    private List<HistoricalCandleRecord> mapResponse(
            long token, HistoricalInterval interval, Instant from, Instant to, boolean fetchOi, JsonNode response
    ) {
        JsonNode timestamps = requiredArray(response, "timestamp");
        JsonNode opens = requiredArray(response, "open");
        JsonNode highs = requiredArray(response, "high");
        JsonNode lows = requiredArray(response, "low");
        JsonNode closes = requiredArray(response, "close");
        JsonNode volumes = requiredArray(response, "volume");
        JsonNode oi = response.get("open_interest");
        int size = timestamps.size();
        if (opens.size() != size || highs.size() != size || lows.size() != size
                || closes.size() != size || volumes.size() != size
                || (oi != null && !oi.isNull() && (!oi.isArray() || oi.size() != size))
                || (fetchOi && (oi == null || oi.isNull() || !oi.isArray() || oi.size() != size))) {
            throw new HistoricalClientException("Dhan historical response arrays have inconsistent lengths");
        }
        List<HistoricalCandleRecord> records = new ArrayList<>(size);
        Instant previous = null;
        for (int i = 0; i < size; i++) {
            Instant start = parseTimestamp(timestamps.get(i));
            if (previous != null && !start.isAfter(previous)) {
                throw new HistoricalClientException("Dhan historical response timestamps are duplicated or out of order");
            }
            previous = start;
            BigDecimal open = price(opens.get(i));
            BigDecimal high = price(highs.get(i));
            BigDecimal low = price(lows.get(i));
            BigDecimal close = price(closes.get(i));
            long volume = nonnegativeLong(volumes.get(i), "volume");
            Long openInterest = oi == null || oi.isNull() ? null : nonnegativeLong(oi.get(i), "open_interest");
            try {
                Instant end = interval == HistoricalInterval.DAY
                        ? start.atZone(requestZone).toLocalDate().plusDays(1).atStartOfDay(requestZone).toInstant()
                        : start.plus(interval.getIntervalDuration());
                HistoricalCandleRecord record = new HistoricalCandleRecord(token, start,
                        end, interval, open, high, low, close,
                        volume, fetchOi ? openInterest : null, "DHAN");
                if (!start.isBefore(from) && start.isBefore(to)) records.add(record);
            } catch (RuntimeException invalidCandle) {
                throw new HistoricalClientException("Dhan historical response contains an invalid candle", invalidCandle);
            }
        }
        return records;
    }

    private JsonNode requiredArray(JsonNode response, String field) {
        JsonNode node = response.get(field);
        if (node == null || !node.isArray()) {
            throw new HistoricalClientException("Dhan historical response is missing array: " + field);
        }
        return node;
    }

    private Instant parseTimestamp(JsonNode node) {
        if (node == null || !node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new HistoricalClientException("Dhan historical response contains an invalid epoch timestamp");
        }
        try {
            return timestampUnit == ApplicationProperties.TimestampUnit.SECOND
                    ? timestampEpoch.plusSeconds(node.longValue()) : timestampEpoch.plusMillis(node.longValue());
        } catch (RuntimeException invalidTimestamp) {
            throw new HistoricalClientException("Dhan historical response contains an out-of-range timestamp", invalidTimestamp);
        }
    }

    private BigDecimal price(JsonNode node) {
        if (node == null || !node.isNumber()) {
            throw new HistoricalClientException("Dhan historical response contains a non-numeric price");
        }
        BigDecimal value = node.decimalValue();
        if (value.signum() < 0) throw new HistoricalClientException("Dhan historical response contains a negative price");
        return value;
    }

    private long nonnegativeLong(JsonNode node, String field) {
        if (node == null || !node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0) {
            throw new HistoricalClientException("Dhan historical response contains an invalid " + field);
        }
        return node.longValue();
    }

    private Integer interval(HistoricalInterval interval) {
        return switch (interval) {
            case MINUTE -> 1;
            case FIVE_MINUTE -> 5;
            case FIFTEEN_MINUTE -> 15;
            case SIXTY_MINUTE -> 60;
            case DAY -> null;
            default -> throw new HistoricalClientException("Dhan historical interval is unsupported: " + interval);
        };
    }
}
