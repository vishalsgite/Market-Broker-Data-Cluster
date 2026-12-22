package com.marketdata.observation;

import java.io.Serializable;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/** Capture identity v1. Generation is an opaque writer incarnation, never a wall clock or credential. */
public record Delivery(String provider, UUID generation, long frame, int packet, int component)
        implements Serializable {
    private static final java.util.regex.Pattern PROVIDER =
            java.util.regex.Pattern.compile("[A-Z][A-Z0-9_]{0,31}");
    private static final UUID INCARNATION = UUID.randomUUID();
    private static final AtomicLong SEQUENCE = new AtomicLong();

    public Delivery {
        if (!PROVIDER.matcher(provider).matches() || frame <= 0 || packet < 0 || component < 0)
            throw new IllegalArgumentException("Invalid capture coordinates");
        Objects.requireNonNull(generation);
    }

    public record Capture(UUID generation, long frame) {
        public Delivery packet(String provider, int index) {
            return new Delivery(provider, generation, frame, index, 0);
        }
    }

    /** Diagnostic scope only. Reading this must not allocate a delivery coordinate. */
    public static UUID generationInProcess() { return INCARNATION; }

    public static Capture accept() {
        return new Capture(INCARNATION, SEQUENCE.incrementAndGet());
    }

    // All parts have disjoint alphabets from the separator and a canonical spelling.
    public String key() {
        return "v1:" + provider + ":" + generation + ":" + frame + ":" + packet + ":" + component;
    }

    public int comparePosition(Delivery other) {
        if (!provider.equals(other.provider) || !generation.equals(other.generation))
            throw new IllegalArgumentException("Incomparable origins");
        int order = Long.compare(frame, other.frame);
        if (order == 0) order = Integer.compare(packet, other.packet);
        return order == 0 ? Integer.compare(component, other.component) : order;
    }
}
