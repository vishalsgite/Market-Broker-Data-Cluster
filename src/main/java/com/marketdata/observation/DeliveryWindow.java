package com.marketdata.observation;

import java.util.NavigableMap;
import java.util.TreeMap;

/** One scoped lane, owned by the caller's instrument or bucket lock. Eviction never reopens a coordinate. */
public final class DeliveryWindow<T> {
    public static final int DEFAULT_LIMIT = 64;
    public enum Status { NEW, REPEAT, CONFLICT, FENCED, EXPIRED }

    private final NavigableMap<Delivery,T> recent = new TreeMap<>(Delivery::comparePosition);
    private final int limit;
    private Delivery retired;

    public DeliveryWindow(int limit) {
        if (limit < 1) throw new IllegalArgumentException("Delivery window must be positive");
        this.limit = limit;
    }

    public Status inspect(Delivery candidate, T evidence, java.util.function.BiPredicate<T,T> equivalent) {
        if (recent.isEmpty()) return Status.NEW;
        var last = recent.lastKey();
        if (candidate == null || !last.provider().equals(candidate.provider())
                || !last.generation().equals(candidate.generation())) return Status.FENCED;
        if (retired != null && candidate.comparePosition(retired) <= 0) return Status.EXPIRED;
        var seen = recent.get(candidate);
        if (seen == null) return Status.NEW;
        return equivalent.test(seen, evidence) ? Status.REPEAT : Status.CONFLICT;
    }

    /** Remember only after all other admission rules passed. */
    public void record(Delivery candidate, T evidence) {
        if (candidate == null) return;
        recent.put(candidate, evidence);
        if (recent.size() > limit) retired = recent.pollFirstEntry().getKey();
    }

    public int retained() { return recent.size(); }
}
