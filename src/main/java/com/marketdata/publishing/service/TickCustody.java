package com.marketdata.publishing.service;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.observation.Delivery;
import com.marketdata.publishing.kafka.KafkaTickEventPublisher;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.quality.deduplication.MemoryBoundedTickDeduplicator;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Volatile reservations only. Terminal custody belongs to Kafka or the synced spool. */
public final class TickCustody {
    public enum Outcome { UNTRACKED, NOT_ADMITTED, ACKNOWLEDGED, SPOOLED_UNSENT, SPOOLED_ACK_UNKNOWN, UNRESOLVED }

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(TickCustody.class);
    private final KafkaTickEventPublisher publisher;

    TickCustody(KafkaTickEventPublisher publisher) {
        this.publisher = publisher;
    }

    private final Map<Delivery, Entry> active = new HashMap<>();
    private boolean closing;

    private static final class Entry {
        final MarketEventEnvelope<NormalizedTick> envelope;
        CompletableFuture<Outcome> attempt = new CompletableFuture<>();

        Entry(MarketEventEnvelope<NormalizedTick> envelope) {
            this.envelope = envelope;
        }
    }

    /** Opaque in-process proof. It is valid only for this exact admitted payload. */
    public static final class Binding {
        private final MarketEventEnvelope<NormalizedTick> envelope;
        private Binding(Entry entry) { envelope=entry.envelope; }
        public String canonicalFor(NormalizedTick tick) {
            if (envelope.payload()!=tick) throw new IllegalArgumentException("Different admission");
            return envelope.metadata().canonicalInstrumentId();
        }
    }

    public final class Ticket {
        private final Delivery id;
        private final Entry entry;
        private final boolean retry;
        private final CompletableFuture<Outcome> result;
        private boolean used;

        private Ticket(Delivery id, Entry entry, boolean retry) {
            this.id = id;
            this.entry = entry;
            this.retry = retry;
            this.result = entry.attempt;
        }

        public boolean retry() { return retry; }

        /** The immutable identity in the original admission envelope, including on retry. */
        public Binding binding() { return new Binding(entry); }

        public synchronized void cancelAdmission() {
            if (used || retry) throw new IllegalStateException("Cannot cancel publication");
            used = true;
            finish(Outcome.NOT_ADMITTED);
        }

        public synchronized CompletionStage<Outcome> send() {
            if (used) throw new IllegalStateException("Single use admission");
            used = true;
            try {
                publisher.publish(entry.envelope).whenComplete((receipt, error) -> {
                    Throwable cause = error instanceof java.util.concurrent.CompletionException ? error.getCause() : error;
                    if (cause instanceof KafkaTickEventPublisher.Spooled stored)
                        finish(stored.unknownAck() ? Outcome.SPOOLED_ACK_UNKNOWN : Outcome.SPOOLED_UNSENT);
                    else finish(error == null && receipt != null ? Outcome.ACKNOWLEDGED : Outcome.UNRESOLVED);
                });
            } catch (RuntimeException failure) {
                finish(Outcome.UNRESOLVED);
            }
            return result.minimalCompletionStage();
        }

        private void finish(Outcome outcome) {
            if (outcome == Outcome.UNRESOLVED) {
                log.error("CRITICAL unresolved tick custody delivery={} event={}", id.key(), entry.envelope.metadata().eventId());
            } else {
                synchronized (TickCustody.this) { active.remove(id, entry); }
            }
            result.complete(outcome);
        }
    }

    /** Resolve metadata outside this monitor. Recheck the coordinate after construction. */
    public Ticket reserve(NormalizedTick tick, int capacity, Supplier<MarketEventEnvelope<NormalizedTick>> factory) {
        Delivery id = tick.wireObservation().delivery();
        synchronized (this) {
            if (active.containsKey(id)) return retry(id, tick);
        }
        var envelope = factory.get();
        synchronized (this) {
            if (active.containsKey(id)) return retry(id, tick);
            if (closing || active.size() >= capacity) throw new IllegalStateException("Tick admission unavailable");
            Entry entry = new Entry(envelope);
            active.put(id, entry);
            return new Ticket(id, entry, false);
        }
    }

    private Ticket retry(Delivery id, NormalizedTick tick) {
        Entry previous = active.get(id);
        if (!MemoryBoundedTickDeduplicator.sameDelivery(previous.envelope.payload(), tick)) {
            log.error("CRITICAL conflicting pending delivery={}", id.key());
            throw new IllegalStateException("Conflicting pending delivery");
        }
        if (closing || previous.attempt.getNow(null) != Outcome.UNRESOLVED)
            throw new IllegalStateException("Delivery already pending");
        previous.attempt = new CompletableFuture<>();
        return new Ticket(id, previous, true);
    }

    public synchronized int pending() { return active.size(); }

    public int drain(long timeoutMillis) {
        CompletableFuture<?>[] work;
        synchronized (this) {
            closing = true;
            work = active.values().stream().map(e -> e.attempt).toArray(CompletableFuture[]::new);
        }
        try {
            CompletableFuture.allOf(work).get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
            log.error("Tick custody drain incomplete");
        }
        int remaining = pending();
        if (remaining > 0) log.error("CRITICAL {} unconfirmed tick deliveries at shutdown", remaining);
        return remaining;
    }
}
