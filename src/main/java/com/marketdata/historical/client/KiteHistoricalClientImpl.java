package com.marketdata.historical.client;

import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.rateLimit.HistoricalRateLimiter;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.TokenException;
import com.zerodhatech.models.HistoricalData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;

@Component
@ConditionalOnProperty(name = "marketdata.provider.historical-selection", havingValue = "kite", matchIfMissing = true)
public class KiteHistoricalClientImpl implements HistoricalMarketDataProvider {

    private static final Logger log = LoggerFactory.getLogger(KiteHistoricalClientImpl.class);
    private static final DateTimeFormatter KITE_TIMESTAMP_FORMAT =
            new DateTimeFormatterBuilder()
                    .appendPattern("yyyy-MM-dd'T'HH:mm:ss")
                    .appendOffset("+HHMM", "Z")
                    .toFormatter();
    private static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");

    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private com.marketdata.instrument.canonical.HistoricalContracts vintages;

    // A fixed chart request names only a token on the wire. Its current holder
    // must corroborate the independently qualified historical range.
    private java.util.UUID fixedContract(long token, Instant from, Instant to) {
        if (vintages == null) return null; // standalone transport adapter
        var historical = vintages.resolve(providerName(), token, from, to)
                .orElseThrow(() -> new HistoricalClientException("Kite historical contract unavailable"));
        var now = Instant.now();
        var id = historical.instrument().canonicalInstrumentId();
        return vintages.resolve(providerName(), token, now, now.plusNanos(1))
                .map(current -> current.instrument().canonicalInstrumentId()).filter(id::equals)
                .orElseThrow(() -> new HistoricalClientException("Kite chart key expired or reassigned"));
    }

    private final BrokerSessionClient sessions;
    private final HistoricalRateLimiter rateLimiter;
    private final ApplicationProperties properties;
    private final HistoricalApiClientFactory historicalApiClientFactory;

    public KiteHistoricalClientImpl(
            BrokerSessionClient sessions,
            HistoricalRateLimiter rateLimiter,
            ApplicationProperties properties,
            HistoricalApiClientFactory historicalApiClientFactory
    ) {
        this.sessions = sessions;
        this.rateLimiter = rateLimiter;
        this.properties = properties;
        this.historicalApiClientFactory = historicalApiClientFactory;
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
        if (!properties.historical().enabled() || !properties.provider().kite().historicalApiEnabled()) {
            throw new HistoricalClientException("Kite historical data is disabled in application properties");
        }

        if (continuous) {
            throw new HistoricalClientException("Continuous futures cannot be attached to one fixed contract");
        }
        if (from == null || to == null || interval == null || !from.isBefore(to)
                || from.getNano() != 0 || to.getNano() != 0)
            throw new HistoricalClientException("Invalid Kite historical window");
        if (interval == HistoricalInterval.DAY && (!from.atZone(MARKET_ZONE).toLocalTime().equals(java.time.LocalTime.MIDNIGHT)
                || !to.atZone(MARKET_ZONE).toLocalTime().equals(java.time.LocalTime.MIDNIGHT)))
            throw new HistoricalClientException("Daily Kite history requires IST date boundaries");
        var pinned = fixedContract(instrumentToken, from, to);
        rateLimiter.acquirePermit();
        var credentials = sessions.current()
                .orElseThrow(() -> new HistoricalClientException("Cannot query Historical API: No valid active session token"));

        Date fromDate = Date.from(from);
        Date toDate = Date.from(to);
        String tokenStr = String.valueOf(instrumentToken);

        try {
            log.debug("Invoking Kite Historical API: token={}, interval={}, from={}, to={}",
                    instrumentToken, interval.getKiteValue(), from, to);

            HistoricalData rawData = historicalApiClientFactory.getHistoricalData(
                    credentials,
                    fromDate,
                    toDate,
                    tokenStr,
                    interval.getKiteValue(),
                    continuous,
                    fetchOpenInterest
            );

            if (!java.util.Objects.equals(pinned, fixedContract(instrumentToken, from, to)))
                throw new HistoricalClientException("Kite chart identity changed during request");
            var candles = mapToHistoricalCandles(instrumentToken, interval, rawData, fetchOpenInterest, from, to);
            if (sessions.current().filter(credentials::equals).isEmpty())
                throw new HistoricalClientException("Kite historical session retired during request");
            return candles;
        } catch (KiteException ke) {
            if (ke instanceof TokenException && ke.code == 403) {
                sessions.reportTokenRejection(credentials.generation());
            }
            log.warn("Kite historical request failed with HTTP status {}", ke.code);
            boolean retryable = ke.code == 429 || ke.code >= 500;
            throw new HistoricalClientException("Broker rejected historical request (" + ke.code + ")", null, retryable);
        } catch (IOException ioe) {
            log.warn("Network failure contacting Kite historical endpoint for instrument {}", instrumentToken);
            throw new HistoricalClientException("Network failure contacting broker historical endpoint", null, true);
        }
    }

    @Override
    public boolean isEntitlementActive() {
        return properties.historical().enabled()
                && properties.provider().kite().historicalApiEnabled()
                && sessions.current().isPresent();
    }

    @Override
    public com.marketdata.instrument.canonical.ProviderName providerName() {
        return com.marketdata.instrument.canonical.ProviderName.KITE;
    }

    private List<HistoricalCandleRecord> mapToHistoricalCandles(
            long instrumentToken,
            HistoricalInterval interval,
            HistoricalData data,
            boolean fetchOpenInterest, Instant from, Instant to
    ) {
        if (data == null || data.dataArrayList == null || data.dataArrayList.isEmpty()) {
            return Collections.emptyList();
        }

        List<HistoricalCandleRecord> records = new ArrayList<>(data.dataArrayList.size());

        for (HistoricalData item : data.dataArrayList) {
            try {
                if (item.timeStamp == null || item.timeStamp.isBlank()) {
                    throw new IllegalArgumentException("Received empty or null timestamp string from broker");
                }

                Instant bucketStart = KITE_TIMESTAMP_FORMAT.parse(item.timeStamp, Instant::from);
                Instant bucketEnd = bucketStart.plus(interval.getIntervalDuration());

                HistoricalCandleRecord record = new HistoricalCandleRecord(
                        instrumentToken,
                        bucketStart,
                        bucketEnd,
                        interval,
                        BigDecimal.valueOf(item.open),
                        BigDecimal.valueOf(item.high),
                        BigDecimal.valueOf(item.low),
                        BigDecimal.valueOf(item.close),
                        item.volume,
                        fetchOpenInterest ? item.oi : null
                );
                if (bucketStart.isBefore(from) || !bucketStart.isBefore(to)) continue;
                if (!records.isEmpty() && !records.getLast().bucketStartTime().isBefore(bucketStart))
                    throw new IllegalArgumentException("Duplicate or out-of-order Kite chart timestamp");
                records.add(record);
            } catch (Exception e) {
                // STRICT INTEGRITY: Throw exception on malformed payload to prevent silent partial data ingestion
                log.error("CRITICAL: Corrupt candle element received for token {}: timestamp='{}', reason={}",
                        instrumentToken, item.timeStamp, e.getMessage());
                throw new HistoricalClientException("Malformed historical candle payload received from broker: " + e.getMessage(), e);
            }
        }

        return records;
    }
}
