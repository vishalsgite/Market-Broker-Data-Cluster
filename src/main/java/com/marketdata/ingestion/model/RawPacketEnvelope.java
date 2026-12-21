package com.marketdata.ingestion.model;

import com.marketdata.observation.Delivery;

import java.time.Instant;
import java.util.Objects;

public record RawPacketEnvelope(
        byte[] payload,
        int offset,
        int length,
        long ingressNanos,
        Instant ingressTimestamp,
        String connectionId, Delivery.Capture capture
) {
    public RawPacketEnvelope(byte[] payload, int offset, int length, long ingressNanos,
                             Instant ingressTimestamp, String connectionId) {
        this(payload, offset, length, ingressNanos, ingressTimestamp, connectionId, Delivery.accept());
    }

    public RawPacketEnvelope {
        Objects.requireNonNull(capture);
        Objects.requireNonNull(payload, "Payload byte array cannot be null");
        if (length <= 0 || offset < 0 || offset > payload.length - length) {
            throw new IllegalArgumentException("Invalid byte slice bounds: offset=" + offset + ", length=" + length);
        }
    }

    public static RawPacketEnvelope wrap(byte[] data, String connectionId) {
        return new RawPacketEnvelope(
                data,
                0,
                data.length,
                System.nanoTime(),
                Instant.now(),
                connectionId
        );
    }
}