package com.marketdata.instrument.provider;

import com.marketdata.instrument.controller.exception.MasterDownloadFailedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Downloads Dhan's public instrument master (scrip master) CSV, modelled on
 * {@link KiteInstrumentProvider}. Default source:
 * {@code https://images.dhan.co/api-data/api-scrip-master.csv} (public, no auth).
 *
 * <p>Deliberately NOT a Spring bean: {@code InstrumentMasterServiceImpl} injects
 * {@link InstrumentProvider} by type and expects the Kite master format, so a second
 * bean would be ambiguous and its rows would be mis-parsed as Kite rows. It is owned by
 * {@code DhanInstrumentMappingSyncService} instead.</p>
 */
public class DhanInstrumentProvider implements InstrumentProvider {

    private static final Logger log = LoggerFactory.getLogger(DhanInstrumentProvider.class);
    public static final String DEFAULT_INSTRUMENTS_URL = "https://images.dhan.co/api-data/api-scrip-master.csv";

    private final String instrumentsUrl;
    private final HttpClient httpClient;

    public DhanInstrumentProvider(String instrumentsUrl, HttpClient httpClient) {
        this.instrumentsUrl = instrumentsUrl == null || instrumentsUrl.isBlank() ? DEFAULT_INSTRUMENTS_URL : instrumentsUrl.trim();
        this.httpClient = httpClient;
    }

    @Override
    public InputStream downloadInstrumentsStream() {
        log.info("Initiating Dhan scrip master stream download from: {}", instrumentsUrl);
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(instrumentsUrl))
                    .timeout(Duration.ofSeconds(120))
                    .GET()
                    .build();
            HttpResponse<InputStream> response = httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());
            if (response.statusCode() != 200) {
                response.body().close();
                int status = response.statusCode();
                if (status >= 400 && status < 500 && status != 408 && status != 429)
                    throw new IllegalArgumentException("Rejected Dhan master request: " + status);
                throw new MasterDownloadFailedException("Dhan returned non-200 HTTP response: " + response.statusCode());
            }
            return response.body();
        } catch (MasterDownloadFailedException | IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.error("Failed to connect to Dhan scrip master endpoint", e);
            throw new MasterDownloadFailedException("Failed connecting to Dhan scrip master URL: " + e.getMessage(), e);
        }
    }

    @Override
    public String getSourceUrl() {
        return instrumentsUrl;
    }
}
