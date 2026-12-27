package com.marketdata.historical.chunk;

import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.config.application.ApplicationProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Component
public class HistoricalDateChunker {

    private static final Logger log = LoggerFactory.getLogger(HistoricalDateChunker.class);
    private final DateWindowValidator validator;
    private final int maxChunkDays;

    public HistoricalDateChunker(DateWindowValidator validator, ApplicationProperties properties) {
        this.validator = validator;
        this.maxChunkDays = properties.historical().backfill().maxChunkDays();
    }

    public List<HistoricalChunkWindow> partitionIntoChunks(Instant from, Instant to, HistoricalInterval interval) {
        validator.validate(from, to);

        List<HistoricalChunkWindow> chunks = new ArrayList<>();
        Duration maxSliceDuration = Duration.ofDays(maxChunkDays);

        Instant currentStart = from;
        int sequence = 0;

        while (currentStart.isBefore(to)) {
            Instant currentEnd = currentStart.plus(maxSliceDuration);
            if (currentEnd.isAfter(to)) {
                currentEnd = to;
            }

            HistoricalChunkWindow window = new HistoricalChunkWindow(
                    UUID.randomUUID(),
                    sequence++,
                    currentStart,
                    currentEnd
            );
            chunks.add(window);

            // Internal ranges are half-open. Each adapter handles the broker's wire end convention.
            currentStart = currentEnd;
        }

        log.debug("Partitioned range [{} to {}] into {} chunks for interval {}", from, to, chunks.size(), interval.name());
        return chunks;
    }
}