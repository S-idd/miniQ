package dev.miniq.benchmark;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

class WindowCounterTest {

    @Test
    void countsOnlyCompletionsInsideTheHalfOpenWindow() {
        WindowCounter c = new WindowCounter(1_000, 2_000);
        c.record(0, 10);      // warmup
        c.record(999, 10);    // warmup, just before start
        c.record(1_000, 10);  // first instant of window: counted
        c.record(1_500, 10);
        c.record(1_999, 10);  // last instant: counted
        c.record(2_000, 10);  // end is exclusive
        c.record(5_000, 10);
        assertThat(c.count()).isEqualTo(3);
        assertThat(c.bytes()).isEqualTo(30);
        assertThat(c.windowNanos()).isEqualTo(1_000);
    }

    @Test
    void warmupCompletionsDoNotRaiseThroughput() {
        WindowCounter c = new WindowCounter(2_000_000_000L, 3_000_000_000L);
        for (long t = 0; t < 2_000_000_000L; t += 1_000_000) c.record(t, 1); // 2000 warmup completions
        for (long t = 2_000_000_000L; t < 3_000_000_000L; t += 10_000_000) c.record(t, 1); // 100 in window
        assertThat(c.count()).isEqualTo(100);
        assertThat(WindowCounter.perSecond(c.count(), c.windowNanos())).isCloseTo(100.0, within(1e-9));
    }

    @Test
    void worksWithNegativeNanoTimes() {
        WindowCounter c = new WindowCounter(-500, 500);
        c.record(-501, 1);
        c.record(-500, 1);
        c.record(499, 1);
        assertThat(c.count()).isEqualTo(2);
    }

    @Test
    void rates() {
        assertThat(WindowCounter.perSecond(500, 2_000_000_000L)).isCloseTo(250.0, within(1e-9));
        assertThat(WindowCounter.mibPerSecond(10L * 1024 * 1024, 5_000_000_000L)).isCloseTo(2.0, within(1e-9));
        assertThatThrownBy(() -> WindowCounter.perSecond(1, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WindowCounter(5, 5)).isInstanceOf(IllegalArgumentException.class);
    }
}
