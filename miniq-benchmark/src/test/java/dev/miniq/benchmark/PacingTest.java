package dev.miniq.benchmark;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PacingTest {
    private static final long MS = 1_000_000L;

    /** Fake clock: parking jumps straight to the deadline; a sender can advance time to simulate work. */
    static final class FakeClock implements NanoClock {
        long now;
        FakeClock(long start) { now = start; }
        @Override public long nanoTime() { return now; }
        @Override public void parkUntil(long deadline) { if (deadline - now > 0) now = deadline; }
        void advance(long nanos) { now += nanos; }
    }

    record Send(long seq, long intended, long actual) { }

    @Test
    void intendedTimesComeFromStartAndRate() {
        PacingSchedule s = new PacingSchedule(5_000, 3); // 3 msg/s -> 333,333,333.3 ns spacing
        assertThat(s.intendedSendNanos(0)).isEqualTo(5_000);
        assertThat(s.intendedSendNanos(1)).isEqualTo(5_000 + 333_333_333);
        assertThat(s.intendedSendNanos(2)).isEqualTo(5_000 + 666_666_666);
        assertThat(s.intendedSendNanos(3)).isEqualTo(5_000 + 1_000_000_000); // no accumulated rounding drift
        assertThat(s.intendedSendNanos(3_000)).isEqualTo(5_000 + 1_000_000_000_000L);
        assertThatThrownBy(() -> new PacingSchedule(0, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void intendedTimesDoNotDependOnPreviousActualSendAndProducerCatchesUp() throws Exception {
        FakeClock clock = new FakeClock(1_000);
        PacingSchedule schedule = new PacingSchedule(1_000, 1_000); // one per ms
        List<Send> sends = new ArrayList<>();
        long sent = OpenLoopProducer.run(schedule, 1_000 + 10 * MS, clock, (seq, intended, actual) -> {
            sends.add(new Send(seq, intended, actual));
            if (seq == 2) clock.advance(5 * MS + MS / 2); // send of #2 stalls 5.5 ms
        });
        assertThat(sent).isEqualTo(10);
        for (Send s : sends) assertThat(s.intended()).isEqualTo(1_000 + s.seq() * MS);
        // #3..#7 were due during the stall and go out back-to-back at the stall's end
        for (int i = 3; i <= 7; i++) assertThat(sends.get(i).actual()).isEqualTo(1_000 + 7 * MS + MS / 2);
        // #8 is due after the stall ended, so it is sent on time again
        assertThat(sends.get(8).actual()).isEqualTo(sends.get(8).intended());
    }

    /**
     * Coordinated-omission check. The broker delivers every message 1 ms after it is actually sent, but
     * the publish of #10 is blocked for 100 ms (a server stall seen by the synchronous client). Messages
     * that were due during the stall are sent late. Measured against INTENDED send times their latency
     * includes the stall; measured against ACTUAL send times every message would look like 1 ms.
     */
    @Test
    void latencyAgainstIntendedSendTimeIncludesTheStall() throws Exception {
        long start = 0, end = 200 * MS;
        FakeClock clock = new FakeClock(start);
        LatencyTracker tracker = new LatencyTracker(start, end, MS);
        List<Long> actualBased = new ArrayList<>();
        OpenLoopProducer.run(new PacingSchedule(start, 1_000), end, clock, (seq, intended, actual) -> {
            long receive = actual + MS;
            tracker.onReceive(PayloadCodec.encode(seq, intended, actual, 128), receive);
            actualBased.add(receive - actual);
            if (seq == 10) clock.advance(100 * MS);
            tracker.onSent(seq, intended, actual);
        });
        long[] intendedBased = tracker.latencies();
        assertThat(intendedBased).hasSize(200);
        assertThat(actualBased).hasSize(200).allMatch(l -> l == MS); // actual-based hides the stall

        Percentiles.Summary s = Percentiles.summarize(intendedBased);
        // #11 was due at 11 ms, sent at 110 ms, received at 111 ms -> 100 ms latency.
        assertThat(s.max()).isEqualTo(100 * MS);
        // #11..#109 were all sent at 110 ms; their latencies are 100, 99, ..., 2 ms. The other 101
        // messages took 1 ms. Sorted: ranks 1..101 = 1 ms, rank r > 101 = (r - 100) ms.
        assertThat(s).isEqualTo(new Percentiles.Summary(200, MS, 90 * MS, 98 * MS, 100 * MS, 100 * MS));
        // Late = sent more than 1 ms behind schedule: #11..#108 (#109 was exactly 1 ms behind).
        assertThat(tracker.late()).isEqualTo(98);
        assertThat(tracker.lost()).isZero();
        assertThat(tracker.duplicates()).isZero();
    }

    @Test
    void systemClockParkUntilReturnsAtOrAfterDeadline() {
        long deadline = System.nanoTime() + 2 * MS;
        NanoClock.SYSTEM.parkUntil(deadline);
        assertThat(System.nanoTime() - deadline).isGreaterThanOrEqualTo(0);
        NanoClock.SYSTEM.parkUntil(deadline - 1_000 * MS); // past deadline returns at once
    }
}
