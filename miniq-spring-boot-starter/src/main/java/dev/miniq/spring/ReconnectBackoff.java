package dev.miniq.spring;

/**
 * Deterministic exponential backoff: initial, x2, x2 ... capped at max, with no jitter. Not thread-safe;
 * only a container's supervisor thread uses it.
 */
final class ReconnectBackoff {
    private final long initialMs;
    private final long maxMs;
    private long nextMs;

    ReconnectBackoff(long initialMs, long maxMs) {
        if (initialMs < 1) throw new IllegalArgumentException("initialMs must be at least 1");
        if (maxMs < initialMs) throw new IllegalArgumentException("maxMs must be at least initialMs");
        this.initialMs = initialMs;
        this.maxMs = maxMs;
        this.nextMs = initialMs;
    }

    /** Returns the delay to wait now and doubles the following one, up to the cap. */
    long nextDelayMs() {
        long delay = nextMs;
        nextMs = nextMs > maxMs / 2 ? maxMs : Math.min(maxMs, nextMs * 2);
        return delay;
    }

    /** Called after a successful subscribe, so the next failure waits the initial delay again. */
    void reset() {
        nextMs = initialMs;
    }
}
