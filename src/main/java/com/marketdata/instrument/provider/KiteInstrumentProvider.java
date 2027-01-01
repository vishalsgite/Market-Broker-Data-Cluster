package com.marketdata.instrument.provider;

import com.marketdata.instrument.controller.exception.MasterDownloadFailedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;

@Component
public class KiteInstrumentProvider implements InstrumentProvider {

    private static final Logger log = LoggerFactory.getLogger(KiteInstrumentProvider.class);

    private final String kiteInstrumentsUrl;
    private final HttpClient httpClient;
    private final Instant grantEnd;
    private final boolean selected;

    public KiteInstrumentProvider(
            @Value("${marketdata.provider.kite.instruments-url:https://api.kite.trade/instruments}") String url,
            @Value("${marketdata.provider.live-selection:KITE}") String selection,
            @Value("${marketdata.provider.kite.master-authorized-until:}") String authorizedUntil,
            HttpClient wsHttpClient
    ) {
        this.kiteInstrumentsUrl = url;
        this.httpClient = wsHttpClient;
        this.selected = "KITE".equalsIgnoreCase(selection);
        this.grantEnd = authorizedUntil.isBlank() ? Instant.MIN : Instant.parse(authorizedUntil.trim());
    }

    @Override
    public boolean acquisitionBlocked() {
        return !selected || !Instant.now().isBefore(grantEnd);
    }

    @Override
    public InputStream downloadInstrumentsStream() {
        if (acquisitionBlocked()) {
            throw new MasterDownloadFailedException("Kite master acquisition is not authorized");
        }
        log.info("Starting authorized Kite instrument master download");
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteInstrumentsUrl))
                    .timeout(Duration.ofSeconds(60))
                    .GET()
                    .build();

            if (acquisitionBlocked()) throw new MasterDownloadFailedException("Kite master grant expired");
            HttpResponse<InputStream> response = httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());

            if (response.statusCode() != 200) {
                response.body().close();
                throw new MasterDownloadFailedException("Kite returned non-200 HTTP response: " + response.statusCode());
            }

            return response.body();
        } catch (Exception e) {
            log.error("Failed to connect to Kite instruments master endpoint", e);
            throw new MasterDownloadFailedException("Failed connecting to broker master URL: " + e.getMessage(), e);
        }
    }

    @Override
    public String getSourceUrl() {
        return kiteInstrumentsUrl;
    }
}