package com.marketdata.observability.metrics;

import jdk.jfr.Category;
import jdk.jfr.Enabled;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;
import jdk.jfr.StackTrace;
import jdk.jfr.Threshold;
import jdk.jfr.Timespan;

/**
 * Optional JFR intervals. Configure a bounded recording and override the slow threshold
 * with JFR settings. Keys are local sequence numbers or offsets, never account data.
 * Parent and child intervals overlap. An interval alone is not a success receipt.
 */
@Name("mbdc.Path")
@Category("MBDC")
@Label("Custody interval")
@Enabled(false)
@StackTrace(false)
@Threshold("20 ms")
public final class PathTiming extends Event implements AutoCloseable {
    public enum Step {
        REGISTRATION, CONFIRM, BATCH_CHECK, TICK_PIN, CACHE_CHECK, CACHE_COMMAND,
        COLLECTION, WRITER_LOCK, SEAL_CHECK, SERIALIZE, RESERVE, FILE_CREATE,
        FILE_WRITE, FORCE, WRITE_CLOSE, RENAME, REPLAY_LOCK, PREFIX, READ_OPEN, READ_SIZE,
        READ_CONTENT, READ_CLOSE, DIGEST, DECODE, SELECT, REPLAY_CHECK, IPC_SEND,
        IPC_WAIT, IPC_TOTAL, VALIDATE, RETIRE_LOCK, CURSOR, DELETE,
        POOL, JDBC_COMMIT, PREPARE, CONSUME, PACKETS, TX_OPEN, INBOX_PIN, RAW_INSERT, PROJECT, TYPED,
        TYPED_ENCODE, SCOPE_LOCK, HEADS, TYPED_INSERT, TX_TOTAL
    }

    private String step;
    private long coordinate;
    @Timespan(Timespan.NANOSECONDS)
    private long queueNs;
    private long startNs;
    @Timespan(Timespan.NANOSECONDS)
    private long elapsedNs;

    private PathTiming() {}

    public static PathTiming start(Step step) {
        return start(step, -1);
    }

    public static PathTiming start(Step step, long coordinate) {
        var event = new PathTiming();
        if (event.isEnabled()) {
            event.step = step.name();
            event.coordinate = coordinate;
            event.startNs = System.nanoTime();
            event.begin();
        }
        return event;
    }

    public static PathTiming collection(long position, long queuedAt) {
        var interval = start(Step.COLLECTION, position);
        if (interval.step != null) interval.queueNs = interval.startNs - queuedAt;
        return interval;
    }

    @Override public void close() {
        if (step == null) return;
        elapsedNs = System.nanoTime() - startNs;
        end();
        if (shouldCommit()) commit();
    }
}
