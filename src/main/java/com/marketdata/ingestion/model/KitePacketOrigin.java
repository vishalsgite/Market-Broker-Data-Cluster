package com.marketdata.ingestion.model;

import com.marketdata.observation.Delivery;

import java.time.Instant;

/** Local receipt coordinates. Packet ordinal counts unsupported neighbours too. */
public record KitePacketOrigin(Instant receivedAt, String connectionId, int packetIndex,
                               int packetLength, Integer indexChangeRaw, Integer extensionRaw, Delivery delivery) {
    public KitePacketOrigin(Instant receivedAt, String connectionId, int index, int length,
                            Integer change, Integer extension) {
        this(receivedAt, connectionId, index, length, change, extension, null);
    }
}
