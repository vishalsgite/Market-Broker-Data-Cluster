package com.marketdata.historical.controller;

import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.reconstruction.QualifiedCandleReader;
import com.marketdata.instrument.canonical.ProviderName;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;

/** This endpoint never serializes a withheld financial value. See the diagnostic routes for raw data. */
@RestController
public class QualifiedCandleController {
    private final QualifiedCandleReader reader;

    public QualifiedCandleController(QualifiedCandleReader reader) {
        this.reader = reader;
    }

    @GetMapping("/api/v1/historical/qualified-candle")
    public ResponseEntity<QualifiedCandleReader.Decision> query(
            @RequestParam UUID canonical, @RequestParam ProviderName provider, @RequestParam TimeFrame frame,
            @RequestParam Instant start, @RequestParam Instant cutoff) {
        var result = reader.at(canonical, provider, frame, start, cutoff);
        return ResponseEntity.status(result.eligible() ? 200 : 409)
                .cacheControl(CacheControl.noStore()).header("X-MBDC-Candle-Scope", "LOCAL_INVENTORY_V1")
                .body(result);
    }
}
