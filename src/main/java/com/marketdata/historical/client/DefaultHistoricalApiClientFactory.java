package com.marketdata.historical.client;

import com.marketdata.connectivity.session.BrokerSessionClient.Credentials;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.TokenException;
import com.zerodhatech.models.HistoricalData;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Locale;
import java.time.Duration;
import java.util.Date;
import org.json.JSONException;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.util.UriComponentsBuilder;

@Component
public final class DefaultHistoricalApiClientFactory implements HistoricalApiClientFactory {
    private static final DateTimeFormatter EXCHANGE_TIME =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss", Locale.ROOT).withZone(ZoneId.of("Asia/Kolkata"));
    private static final ObjectMapper CHARTS = new ObjectMapper().enable(
            DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS,
            DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY,
            DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final HttpClient client;
    private final URI baseUrl;
    private final Duration timeout;

    public DefaultHistoricalApiClientFactory(BrokerSessionProperties settings,
            @Value("${marketdata.provider.kite.historical-base-url:https://api.kite.trade}") String baseUrl,
            @Value("${marketdata.provider.kite.historical-request-timeout:PT10S}") Duration timeout) {
        this.baseUrl = settings.kiteEndpoint(baseUrl, false);
        if (timeout.isNegative() || timeout.isZero() || timeout.compareTo(Duration.ofMinutes(1)) > 0) {
            throw new IllegalArgumentException("Invalid Kite historical timeout");
        }
        this.timeout = timeout;
        client = HttpClient.newBuilder().connectTimeout(timeout).followRedirects(HttpClient.Redirect.NEVER).build();
    }

    @Override
    public HistoricalData getHistoricalData(Credentials credentials, Date from, Date to, String instrumentToken,
                                            String interval, boolean continuous, boolean fetchOpenInterest)
            throws KiteException, IOException {
        var uri = UriComponentsBuilder.fromUri(baseUrl).pathSegment("instruments", "historical", instrumentToken, interval)
                .queryParam("from", EXCHANGE_TIME.format(from.toInstant()))
                .queryParam("to", EXCHANGE_TIME.format(to.toInstant()))
                .queryParam("continuous", continuous ? 1 : 0).queryParam("oi", fetchOpenInterest ? 1 : 0)
                .build().encode().toUri();
        var request = HttpRequest.newBuilder(uri).GET().timeout(timeout)
                .header("X-Kite-Version", "3")
                .header("Authorization", "token " + credentials.apiKey() + ":" + credentials.accessToken()).build();
        HttpResponse<String> response;
        try {
            response = client.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Kite historical request interrupted");
        }
        int code = response.statusCode();
        if (code < 200 || code >= 300) {
            if (code == 403 && isTokenRejection(response.body())) {
                throw new TokenException("Kite rejected the session credential", code);
            }
            throw new KiteException("Kite historical request failed", code);
        }
        try {
            // Validate before projecting into the SDK's primitives. Its parser defaults
            // absent OI to zero and narrows fractional quantities to long.
            var envelope = CHARTS.readTree(response.body());
            var rows = envelope.at("/data/candles");
            if (!"success".equals(envelope.path("status").textValue()) || !rows.isArray())
                throw new HistoricalClientException("Invalid Kite chart envelope");
            var result = new HistoricalData();
            result.dataArrayList = new ArrayList<>(rows.size());
            for (var row : rows) {
                if (!row.isArray() || row.size() < (fetchOpenInterest ? 7 : 6) || row.size() > 7
                        || !row.path(0).isTextual())
                    throw new HistoricalClientException("Invalid Kite chart row or missing requested field");
                var candle = new HistoricalData();
                candle.timeStamp = row.get(0).textValue();
                candle.open = price(row.get(1));
                candle.high = price(row.get(2));
                candle.low = price(row.get(3));
                candle.close = price(row.get(4));
                candle.volume = quantity(row.get(5));
                if (fetchOpenInterest) candle.oi = quantity(row.get(6));
                result.dataArrayList.add(candle);
            }
            return result;
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new HistoricalClientException("Malformed Kite historical response");
        }
    }

    private static long quantity(JsonNode value) {
        if (!value.isNumber() || !value.canConvertToExactIntegral() || !value.canConvertToLong()
                || value.longValue() < 0)
            throw new HistoricalClientException("Invalid Kite historical quantity");
        return value.longValue();
    }

    private static double price(JsonNode value) {
        double price = value.doubleValue();
        if (!value.isNumber() || !Double.isFinite(price)
                || BigDecimal.valueOf(price).compareTo(value.decimalValue()) != 0)
            throw new HistoricalClientException("Invalid or lossy Kite historical price");
        return price;
    }

    private boolean isTokenRejection(String body) {
        try {
            return "TokenException".equals(new JSONObject(body).optString("error_type"));
        } catch (JSONException malformed) {
            return false;
        }
    }
}
