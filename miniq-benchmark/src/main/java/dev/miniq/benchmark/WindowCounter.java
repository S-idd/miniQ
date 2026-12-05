package dev.miniq.benchmark;

/**
 * Counts completed operations whose completion time {@code t} lies in the half-open measurement
 * window {@code windowStart <= t < windowEnd} (System.nanoTime() values). Completions during warmup
 * ({@code t < windowStart}) and after the window are ignored. Not thread-safe: use one per thread and
 * add the counts.
 */
public final class WindowCounter {
    private final long windowStartNanos;
    private final long windowEndNanos;
    private long count;
    private long bytes;

    public WindowCounter(long windowStartNanos, long windowEndNanos) {
        if (windowEndNanos - windowStartNanos <= 0) throw new IllegalArgumentException("window must have positive length");
        this.windowStartNanos = windowStartNanos;
        this.windowEndNanos = windowEndNanos;
    }

    /** Records one completion at {@code completedAtNanos} carrying {@code payloadBytes}. */
    public void record(long completedAtNanos, long payloadBytes) {
        // Subtraction keeps the comparison correct even if nanoTime values are negative or wrap.
        if (completedAtNanos - windowStartNanos >= 0 && completedAtNanos - windowEndNanos < 0) {
            count++;
            bytes += payloadBytes;
        }
    }

    public long count() { return count; }

    public long bytes() { return bytes; }

    public long windowNanos() { return windowEndNanos - windowStartNanos; }

    /** Events per second: {@code count / (windowNanos / 1e9)}. */
    public static double perSecond(long count, long windowNanos) {
        if (windowNanos <= 0) throw new IllegalArgumentException("window must have positive length");
        return count * 1_000_000_000.0 / windowNanos;
    }

    /** MiB (2^20 bytes) per second. */
    public static double mibPerSecond(long bytes, long windowNanos) {
        return perSecond(bytes, windowNanos) / (1024.0 * 1024.0);
    }
}
