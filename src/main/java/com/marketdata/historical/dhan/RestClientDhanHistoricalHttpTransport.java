package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.client.RestClientException;
import com.marketdata.historical.client.HistoricalClientException;

@Component
@ConditionalOnProperty(name = "marketdata.provider.historical-selection", havingValue = "dhan")
public class RestClientDhanHistoricalHttpTransport implements DhanHistoricalHttpTransport {
    private static final String BASE_URL = "https://api.dhan.co";
    private final RestClient restClient;

    @Autowired
    public RestClientDhanHistoricalHttpTransport(RestClient.Builder builder) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(3_000);
        requestFactory.setReadTimeout(10_000);
        this.restClient = exactCharts(builder.baseUrl(BASE_URL).requestFactory(requestFactory));
    }

    RestClientDhanHistoricalHttpTransport(RestClient restClient) {
        this.restClient = exactCharts(restClient.mutate());
    }

    // Isolate chart parsing from the application's shared converters. Preserve decimals
    // before the JsonNode boundary, where double rounding would already be irreversible.
    private static RestClient exactCharts(RestClient.Builder builder) {
        return builder.messageConverters(converters -> {
            var reader = new MappingJackson2HttpMessageConverter();
            reader.getObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS,
                    DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY,
                    DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
            converters.addFirst(reader);
        }).build();
    }

    @Override
    public JsonNode post(String endpoint, String accessToken, Object requestBody) {
        try {
            return restClient.post()
                    .uri(endpoint)
                    .header("access-token", accessToken)
                    .header("Content-Type", "application/json")
                    .body(requestBody)
                    .retrieve()
                    .body(JsonNode.class);
        } catch (RestClientResponseException responseError) {
            int status = responseError.getStatusCode().value();
            throw new DhanHttpException(status, status == 429 || status >= 500,
                    responseError.getResponseBodyAsByteArray(),
                    responseError.getResponseHeaders()==null ? null : responseError.getResponseHeaders().getFirst("Retry-After"));
        } catch (ResourceAccessException networkError) {
            throw new DhanHttpException(true);
        } catch (RestClientException invalidResponse) {
            throw new HistoricalClientException("Dhan historical response could not be decoded");
        }
    }
}
