package com.marketdata.historical.chunk;

import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.model.HistoricalInterval;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

class HistoricalDateChunkerTest {

    @Test
    void partitionsRangeIntoConfiguredNonOverlappingWindows() {
        Instant from = Instant.parse("2024-01-01T00:00:00Z");
        Instant to = Instant.parse("2024-01-05T00:00:00Z");
        HistoricalDateChunker chunker = new HistoricalDateChunker(
                new DateWindowValidator(Clock.fixed(Instant.parse("2024-02-01T00:00:00Z"), Clock.systemUTC().getZone())),
                HistoricalTestProperties.create()
        );

        var chunks = chunker.partitionIntoChunks(from, to, HistoricalInterval.MINUTE);

        assertEquals(2, chunks.size());
        assertEquals(from, chunks.getFirst().fromTimestamp());
        assertEquals(to, chunks.getLast().toTimestamp());
        assertEquals(Instant.parse("2024-01-03T00:00:00Z"), chunks.getFirst().toTimestamp());
        assertEquals(chunks.getFirst().toTimestamp(), chunks.getLast().fromTimestamp());
    }
}
