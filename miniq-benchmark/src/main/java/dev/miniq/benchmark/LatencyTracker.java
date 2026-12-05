package dev.miniq.benchmark;

import java.util.Arrays;
import java.util.BitSet;

/**
 * End-to-end latency bookkeeping for the open-loop scenario. Latency of a delivery is
 * {@code receiveNanos - intendedSendNanos}: it is measured against the INTENDED send time from the
 * schedule, so time the producer spent waiting behind a slow earlier send is included. Only the first
 * delivery of a message whose intended send time lies in the measurement window
 * {@code [measureStart, measureEnd)} contributes a latency sample. Every sequence number is checked
 * for loss (sent and confirmed but never received) and duplication (received more than once).
 * A message is "late" when the producer actually sent it more than {@code lateThresholdNanos} after
 * its intended time (the generator fell behind its schedule). Thread-safe.
 */
public final class LatencyTracker {
    private final long measureStartNanos;
    private final long measureEndNanos;
    private final long lateThresholdNanos;
    private final BitSet sent = new BitSet();
    private final BitSet received = new BitSet();
    private long[] latencies = new long[1024];
    private int latencyCount;
    private long duplicates;
    private long late;
    private long sentInWindow;

    public LatencyTracker(long measureStartNanos, long measureEndNanos, long lateThresholdNanos) {
        this.measureStartNanos = measureStartNanos;
        this.measureEndNanos = measureEndNanos;
        this.lateThresholdNanos = lateThresholdNanos;
    }

    private boolean inWindow(long intendedNanos) {
        return intendedNanos - measureStartNanos >= 0 && intendedNanos - measureEndNanos < 0;
    }

    /** Called after the broker confirmed the publish of {@code seq}. */
    public synchronized void onSent(long seq, long intendedNanos, long actualNanos) {
        sent.set(Math.toIntExact(seq));
        if (inWindow(intendedNanos)) {
            sentInWindow++;
            if (actualNanos - intendedNanos > lateThresholdNanos) late++;
        }
    }

    /** Called by the consumer for each delivery, with the receive time taken as early as possible. */
    public synchronized void onReceive(String payload, long receiveNanos) {
        PayloadCodec.Stamp stamp = PayloadCodec.decode(payload);
        int seq = Math.toIntExact(stamp.seq());
        if (received.get(seq)) {
            duplicates++;
            return;
        }
        received.set(seq);
        if (inWindow(stamp.intendedNanos())) {
            if (latencyCount == latencies.length) latencies = Arrays.copyOf(latencies, latencyCount * 2);
            latencies[latencyCount++] = receiveNanos - stamp.intendedNanos();
        }
    }

    public synchronized boolean allSentReceived() {
        BitSet missing = (BitSet) sent.clone();
        missing.andNot(received);
        return missing.isEmpty();
    }

    public synchronized long lost() {
        BitSet missing = (BitSet) sent.clone();
        missing.andNot(received);
        return missing.cardinality();
    }

    public synchronized long duplicates() { return duplicates; }

    public synchronized long late() { return late; }

    public synchronized long sentInWindow() { return sentInWindow; }

    public synchronized long sentTotal() { return sent.cardinality(); }

    public synchronized long[] latencies() { return Arrays.copyOf(latencies, latencyCount); }
}
