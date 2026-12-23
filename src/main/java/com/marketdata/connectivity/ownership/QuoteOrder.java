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

/**
 * One instance per gateway lifetime. Only admission and bookkeeping take this
 * monitor. No executor dispatch, external call or task wait under the monitor.
 */
public final class QuoteOrder {
    public enum State { IDLE, PENDING, UNCERTAIN, STOPPED }

    private record Job(long position, QuoteSnapshot quote, Predicate<QuoteSnapshot> publish, Consumer<RuntimeException> failed) {}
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
    private record Gap(long first, QuoteSnapshot latest, Instant floor, boolean history, boolean conflict) {
        static boolean fields(QuoteSnapshot q) {
            return q.openPrice()!=null || q.volume()!=null || q.openInterest()!=null;
        }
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
        static Gap add(Gap old, long position, QuoteSnapshot input) {
            var time = input.evidence()==null ? null : input.evidence().exchangeFloor();
            if (old==null) return new Gap(position,input,time,fields(input),false);
            boolean mixed = old.conflict || !same(input,old.latest);
            boolean advance = !mixed && input.evidence().delivery().comparePosition(old.latest.evidence().delivery())>0;
            return new Gap(Math.min(old.first,position),advance ? input : old.latest,
                    old.floor!=null && (time==null || old.floor.isAfter(time)) ? old.floor : time,
                    old.history || fields(input), mixed);
        }
        boolean repairs(QuoteSnapshot q) {
            var e=q.evidence();
            return !conflict && same(latest,q) && q.available()
                    && !q.lastUpdated().isBefore(latest.lastUpdated())
                    && (q.equals(latest) || e.delivery().comparePosition(latest.evidence().delivery())>0)
                    && e.source()==com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE
                    && e.exchangeTime()!=null && (floor==null || !e.exchangeTime().isBefore(floor))
                    && (!history || q.openInterest()!=null && q.volume()!=null && q.openPrice()!=null
                    && q.closePrice()!=null && q.highPrice()!=null && q.lowPrice()!=null);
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
        long token=q.instrumentToken();
        Lane start;
        synchronized (this) {
            if (stopped || outstanding>=capacity) {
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
                if (gap!=null && !gap.repairs(job.quote)) {
                    // Preserve the missing predecessor. Include any newer evidence
                    // from the withheld job when qualifying a subsequent repair.
                    throw new IllegalStateException("Quote predecessor unresolved");
                }
                boolean applied=job.publish.test(job.quote);
                synchronized (this) {
                    if (applied && gap!=null && gaps.get(token)==gap) gaps.remove(token);
                }
            } catch (RuntimeException failure) {
                failed(job.position,job.quote);
                job.failed.accept(failure);
            } finally {
                synchronized (this) { outstanding--; }
            }
        }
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
