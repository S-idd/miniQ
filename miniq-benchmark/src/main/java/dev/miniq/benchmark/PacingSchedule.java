package dev.miniq.benchmark;

/**
 * Open-loop send schedule. Message {@code i} (0-based) is intended to be sent at
 * {@code startNanos + floor(i * 1e9 / ratePerSecond)}. The time depends only on the start time and
 * the rate, never on when the previous message was actually sent, so a stall does not shift the
 * schedule: messages delayed by a stall keep their original intended times and the delay shows up
 * in their latency (no coordinated omission).
 */
public record PacingSchedule(long startNanos, long ratePerSecond) {
    public PacingSchedule {
        if (ratePerSecond < 1) throw new IllegalArgumentException("rate must be positive");
    }

    public long intendedSendNanos(long index) {
        if (index < 0) throw new IllegalArgumentException("index must be non-negative");
        return startNanos + Math.multiplyExact(index, 1_000_000_000L) / ratePerSecond;
    }
}
