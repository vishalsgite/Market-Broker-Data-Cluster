package com.marketdata.connectivity.ownership;

import com.marketdata.common.models.QuoteSnapshot;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.BiFunction;
import java.util.EnumMap;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.observation.Delivery;

/**
 * One instance per gateway lifetime. Only admission and bookkeeping take this
 * monitor. No executor dispatch, external call or task wait under the monitor.
 */
public final class QuoteOrder {
    public enum State { IDLE, PENDING, UNCERTAIN, STOPPED }

    public enum Outcome {
        COMMITTED, DUPLICATE, STALE, FILTERED, INVALID, MAPPING_PENDING, MAPPING_ABSENT,
        MAPPING_UNAVAILABLE, IDENTITY_CONFLICT, AUTHORITY_REVOKED, DEPENDENCY_UNAVAILABLE,
        RETRYABLE, INDETERMINATE, UNRESOLVED_PREDECESSOR, CAPABILITY_UNKNOWN, QUARANTINED,
        RECOVERED, MASTER_RECOVERY, SOURCE_RECOVERY, OVERLOAD, INTERRUPTED, UNEXPECTED, UNRECORDED;

        public boolean failure() {
            return this != COMMITTED && this != DUPLICATE && this != STALE && this != FILTERED;
        }
    }

    private final EnumMap<Outcome,Long> outcomes = new EnumMap<>(Outcome.class);
    public synchronized void record(Outcome outcome) { outcomes.merge(outcome,1L,Long::sum); }
    public synchronized Map<Outcome,Long> outcomes() { return Map.copyOf(outcomes); }

    private record Job(long position, QuoteSnapshot quote,
                       BiFunction<QuoteSnapshot,Gap,Outcome> publish, Consumer<RuntimeException> failed) {}
    private static final class Lane {
        final ArrayDeque<Job> jobs = new ArrayDeque<>();
    }
    private final Map<Long,Lane> lanes = new HashMap<>();
    private final Map<Long,Gap> gaps = new HashMap<>();
    private final int capacity;
    private int outstanding;
    private boolean stopped;
    private long failures;
    private long position;

    public QuoteOrder(int capacity) {
        if (capacity < 1) throw new IllegalArgumentException("Positive quote order capacity required");
        this.capacity = capacity;
    }

    // A confirmed complete successor is a new independent baseline. A partial
    // packet cannot repair an earlier missing OHLC/OI observation.
    /** Materiality is specific to the daily quote projection. Zero is a value. */
    public static boolean material(QuoteSnapshot q) {
        return q.openPrice()!=null || q.highPrice()!=null || q.lowPrice()!=null || q.closePrice()!=null
                || q.volume()!=null || q.openInterest()!=null;
    }

    public enum Capability {
        INDEX, EQUITY, DERIVATIVE, UNKNOWN;
        public boolean complete(QuoteSnapshot q) {
            var e=q.evidence();
            return this!=UNKNOWN && q.available() && q.prior()==null && q.lastPrice()!=null
                    && e!=null && e.source()==TimestampSource.EXCHANGE_WIRE && e.exchangeTime()!=null
                    && e.delivery()!=null && e.masterVersion()!=null && q.canonicalInstrumentId()!=null
                    && q.openPrice()!=null && q.closePrice()!=null && q.highPrice()!=null && q.lowPrice()!=null
                    && (this==INDEX ? q.volume()==null && q.openInterest()==null : q.volume()!=null)
                    && (this!=DERIVATIVE || q.openInterest()!=null);
        }
    }

    public record Gap(long first, QuoteSnapshot latest, Instant floor, boolean history) {
        static boolean same(QuoteSnapshot a, QuoteSnapshot b) {
            var x=a.evidence();
            var y=b.evidence();
            return x!=null && y!=null && x.delivery()!=null && y.delivery()!=null
                    && Objects.equals(a.canonicalInstrumentId(),b.canonicalInstrumentId())
                    && Objects.equals(x.masterVersion(),y.masterVersion())
                    && Objects.equals(x.venue(),y.venue()) && Objects.equals(x.segment(),y.segment())
                    && x.delivery().provider().equals(y.delivery().provider())
                    && x.delivery().generation().equals(y.delivery().generation());
        }

        static Gap add(Gap old,long position,QuoteSnapshot input) {
            var time=input.evidence()==null ? null : input.evidence().exchangeFloor();
            if (old==null) return new Gap(position,input,time,material(input));
            boolean advance=same(input,old.latest) && input.lastUpdated().isAfter(old.latest.lastUpdated())
                    || input.lastUpdated().equals(old.latest.lastUpdated()) && same(input,old.latest)
                    && input.evidence().delivery().comparePosition(old.latest.evidence().delivery())>0;
            return new Gap(Math.min(old.first,position),advance ? input : old.latest,
                    old.floor!=null && (time==null || old.floor.isAfter(time)) ? old.floor : time,
                    old.history || material(input));
        }

        public boolean repairs(QuoteSnapshot q,Capability shape,boolean pinned) {
            var e=q.evidence();
            if (!q.available() || q.prior()!=null || e==null || e.delivery()==null
                    || e.source()!=TimestampSource.EXCHANGE_WIRE || e.exchangeTime()==null
                    || q.lastUpdated().isBefore(latest.lastUpdated())) return false;
            boolean unchanged=same(latest,q);
            if (!unchanged && (!pinned || !q.lastUpdated().isAfter(latest.lastUpdated()))) return false;
            var previous=latest.evidence()==null ? null : latest.evidence().delivery();
            if (previous!=null && previous.provider().equals(e.delivery().provider())) {
                if (previous.generation().equals(e.delivery().generation())) {
                    if (!q.equals(latest) && e.delivery().comparePosition(previous)<=0) return false;
                } else if (!e.delivery().generation().equals(Delivery.generationInProcess())) return false;
            }
            return (floor==null || !e.exchangeTime().isBefore(floor))
                    && (unchanged && !history || shape.complete(q));
        }
    }

    public synchronized State state(long token) {
        if (stopped) return State.STOPPED;
        if (gaps.containsKey(token)) return State.UNCERTAIN;
        return lanes.containsKey(token) ? State.PENDING : State.IDLE;
    }
    public synchronized boolean readable(long token) {
        Gap gap=gaps.get(token);
        return !stopped && (gap==null || !gap.history);
    }
    public synchronized int outstanding() { return outstanding; }
    public synchronized int uncertain() { return gaps.size(); }
    public synchronized long failures() { return failures; }
    public synchronized boolean stopped() { return stopped; }

    public synchronized void failed(QuoteSnapshot q) {
        failed(++position,q);
    }

    private synchronized void failed(long at, QuoteSnapshot q) {
        failures++;
        if (stopped) return;
        if (gaps.size()>=capacity && !gaps.containsKey(q.instrumentToken())) {
            // Never evict an unresolved dependency to make room for another.
            stopped=true;
            return;
        }
        gaps.put(q.instrumentToken(),Gap.add(gaps.get(q.instrumentToken()),at,q));
    }

    public void submit(QuoteSnapshot q, Executor executor, Predicate<QuoteSnapshot> publish,
                       Consumer<RuntimeException> onFailure) {
        submitPublication(q,executor,(next,gap)->{
            // Compatibility callback has no authority for a new binding.
            var e=next.evidence();
            Capability shape=e!=null && "KITE".equals(e.delivery()==null?null:e.delivery().provider())
                    && "INDICES".equals(e.segment()) ? Capability.INDEX : Capability.DERIVATIVE;
            if (gap!=null && !gap.repairs(next,shape,false)) return Outcome.UNRESOLVED_PREDECESSOR;
            return publish.test(next)?Outcome.COMMITTED:Outcome.INDETERMINATE;
        },onFailure);
    }

    public void submitPublication(QuoteSnapshot q, Executor executor,
            BiFunction<QuoteSnapshot,Gap,Outcome> publish, Consumer<RuntimeException> onFailure) {
        long token=q.instrumentToken();
        Lane start;
        synchronized (this) {
            if (stopped || outstanding>=capacity) {
                record(Outcome.OVERLOAD);
                failed(q);
                start=null;
            } else {
                var lane=lanes.get(token);
                start=lane==null ? new Lane() : lane;
                // This append defines the per-token submission order, including concurrent callers.
                start.jobs.addLast(new Job(++position,q,publish,onFailure));
                outstanding++;
                if (lane!=null) return;
                lanes.put(token,start);
            }
        }
        if (start==null) {
            onFailure.accept(new IllegalStateException("Quote capacity unavailable"));
            return;
        }
        try {
            executor.execute(() -> drain(token,start));
        } catch (RuntimeException rejected) {
            record(Outcome.RETRYABLE);
            cancel(token,start,rejected);
        }
    }

    private void cancel(long token,Lane lane,RuntimeException error) {
        synchronized (this) {
            if (!lanes.remove(token,lane)) return;
            outstanding-=lane.jobs.size();
            lane.jobs.forEach(j -> failed(j.position,j.quote));
        }
        lane.jobs.forEach(j -> j.failed.accept(error));
    }

    private void drain(long token,Lane lane) {
        while (true) {
            Job job;
            Gap gap;
            synchronized (this) {
                if (lanes.get(token)!=lane) return;
                job=lane.jobs.pollFirst();
                if (job==null) {
                    lanes.remove(token);
                    return;
                }
                gap=gaps.get(token);
                // A later capacity refusal cannot cancel predecessors already accepted.
                if (gap!=null && job.position<gap.first) gap=null;
            }
            try {
                if (stopped() || Thread.currentThread().isInterrupted())
                    throw new IllegalStateException("Quote dispatch interrupted");
                Outcome outcome=Objects.requireNonNull(job.publish.apply(job.quote,gap));
                synchronized (this) {
                    record(outcome);
                    if (outcome==Outcome.COMMITTED && gap!=null && gaps.get(token)==gap) {
                        gaps.remove(token);
                        record(Outcome.RECOVERED);
                        var a=gap.latest.evidence();
                        var b=job.quote.evidence();
                        if (a!=null && b!=null && !Objects.equals(a.masterVersion(),b.masterVersion()))
                            record(Outcome.MASTER_RECOVERY);
                        if (a!=null && b!=null && a.delivery()!=null && b.delivery()!=null
                                && !a.delivery().generation().equals(b.delivery().generation()))
                            record(Outcome.SOURCE_RECOVERY);
                    }
                }
                if (outcome.failure()) throw new Unconfirmed(outcome);
            } catch (RuntimeException failure) {
                if (!(failure instanceof Unconfirmed)) record(Thread.currentThread().isInterrupted()
                        ? Outcome.INTERRUPTED : Outcome.UNEXPECTED);
                failed(job.position,job.quote);
                job.failed.accept(failure);
            } finally {
                synchronized (this) { outstanding--; }
            }
        }
    }

    private static final class Unconfirmed extends IllegalStateException {
        Unconfirmed(Outcome reason) { super(reason.name()); }
    }

    public synchronized void close() {
        stopped=true;
        for (var lane:lanes.values()) {
            failures+=lane.jobs.size();
            outstanding-=lane.jobs.size();
            lane.jobs.clear();
        }
        lanes.clear();
    }
}
