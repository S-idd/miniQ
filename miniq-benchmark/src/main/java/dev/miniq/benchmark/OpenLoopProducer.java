package dev.miniq.benchmark;

/**
 * Sends message {@code i} at {@link PacingSchedule#intendedSendNanos(long)} (or immediately if that
 * time has already passed because an earlier send was slow) until the next intended time reaches
 * {@code endNanos}. The sender receives both the intended and the actual send time.
 */
public final class OpenLoopProducer {

    @FunctionalInterface
    public interface Sender {
        void send(long seq, long intendedNanos, long actualNanos) throws Exception;
    }

    private OpenLoopProducer() { }

    /** Returns the number of messages handed to the sender. */
    public static long run(PacingSchedule schedule, long endNanos, NanoClock clock, Sender sender) throws Exception {
        long seq = 0;
        while (true) {
            long intended = schedule.intendedSendNanos(seq);
            if (intended - endNanos >= 0) return seq;
            clock.parkUntil(intended);
            long actual = clock.nanoTime();
            sender.send(seq, intended, actual);
            seq++;
        }
    }
}
