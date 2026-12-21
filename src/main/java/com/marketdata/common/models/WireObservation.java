package com.marketdata.common.models;

import com.marketdata.observation.Delivery;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.UUID;

/**
 * Optional additive evidence for decoded packets. Day prices are in normalized price units.
 * Zero seconds denotes a supplied zero word, null denotes no such field in the layout.
 * Connection IDs and monotonic timings remain local. Ordinal is zero-based within one frame.
 */
public record WireObservation(String protocol, UUID masterVersion, int packetIndex, Fields fields, Delivery delivery)
        implements Serializable {

    public WireObservation(String protocol, UUID masterVersion, int packetIndex, Fields fields) {
        this(protocol, masterVersion, packetIndex, fields, null);
    }

    public WireObservation {
        if (delivery != null && delivery.packet() != packetIndex)
            throw new IllegalArgumentException("Packet coordinate mismatch");
    }

    public record Fields(int packetLength, int divisorPowerOfTen,
                         BigDecimal dayOpen, BigDecimal dayHigh, BigDecimal dayLow, BigDecimal close,
                         Integer indexChangeRaw, Long exchangeSeconds, Long lastTradeSeconds,
                         Integer extensionRaw) implements Serializable {}
}
