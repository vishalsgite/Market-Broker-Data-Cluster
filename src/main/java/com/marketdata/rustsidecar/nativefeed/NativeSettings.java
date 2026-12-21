package com.marketdata.rustsidecar.nativefeed;

import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.Objects;
import java.util.HashSet;

/** Disabled by default. A roster is an explicit approval for one pinned mapping and master. */
public record NativeSettings(
        Path directory, String topic, String group, UUID master, long mapping, List<Binding> bindings,
        int maxFrameBytes, int maxFileBytes, int maxPending, long maxBytes, long reserveBytes,
        int batch, int replayPerSecond, int retryMillis, int maxRetryMillis, int drainMillis, int ackMillis) {
    public NativeSettings {
        Objects.requireNonNull(directory);
        Objects.requireNonNull(master);
        bindings = List.copyOf(bindings);
        if (bindings.isEmpty() || mapping <= 0 || !topic.matches("[A-Za-z0-9_-][A-Za-z0-9._-]{0,248}")
                || group == null || group.isBlank() || maxFrameBytes < 1 || maxFrameBytes > 1048576
                || maxFileBytes < 2048L + 4L * ((maxFrameBytes + 2) / 3) || maxFileBytes > 2097152
                || maxPending <= 0 || maxBytes < maxFileBytes || reserveBytes < 0 || batch <= 0
                || batch > maxPending || replayPerSecond < 1 || retryMillis <= 0 || maxRetryMillis < retryMillis
                || drainMillis < 1 || ackMillis < 1)
            throw new IllegalArgumentException("Invalid native custody settings");
        var keys = new HashSet<String>();
        for (Binding b : bindings)
            if (!keys.add(b.provider + "/" + b.segmentCode + "/" + b.security))
                throw new IllegalArgumentException("Ambiguous native security binding");
    }

    public record Binding(String provider, long security, Integer segmentCode, UUID canonical,
                          String venue, String segment, int priceScale) {
        public Binding {
            Objects.requireNonNull(canonical);
            if (security <= 0 || security > 0xffffffffL || venue.isBlank() || segment.isBlank()
                    || priceScale < 0 || priceScale > 9
                    || !("KITE".equals(provider) && segmentCode == null || "DHAN".equals(provider)
                    && segmentCode != null && segmentCode >= 0 && segmentCode <= 255 && priceScale == 0))
                throw new IllegalArgumentException("Invalid native binding");
        }
    }
}
