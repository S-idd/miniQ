package dev.miniq.benchmark;

import java.util.concurrent.locks.LockSupport;

/** Monotonic clock seam so pacing can be tested without real time. */
public interface NanoClock {
    long nanoTime();

    /** Returns once {@code nanoTime() >= deadlineNanos}; returns at once if the deadline has passed. */
    void parkUntil(long deadlineNanos);

    NanoClock SYSTEM = new NanoClock() {
        @Override public long nanoTime() { return System.nanoTime(); }

        @Override public void parkUntil(long deadlineNanos) {
            long remaining;
            while ((remaining = deadlineNanos - System.nanoTime()) > 0) {
                LockSupport.parkNanos(remaining);
            }
        }
    };
}
