package dev.miniq.spring;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MiniQReconnectBackoffTest {
    private static List<Long> take(ReconnectBackoff backoff, int count) {
        List<Long> delays = new ArrayList<>();
        for (int i = 0; i < count; i++) delays.add(backoff.nextDelayMs());
        return delays;
    }

    @Test
    void defaultsDoubleFrom500AndCapAt30000() {
        assertThat(take(new ReconnectBackoff(500, 30_000), 9))
                .containsExactly(500L, 1_000L, 2_000L, 4_000L, 8_000L, 16_000L, 30_000L, 30_000L, 30_000L);
    }

    @Test
    void resetReturnsToTheInitialDelay() {
        ReconnectBackoff backoff = new ReconnectBackoff(500, 30_000);
        take(backoff, 5);
        backoff.reset();
        assertThat(take(backoff, 3)).containsExactly(500L, 1_000L, 2_000L);
    }

    @Test
    void noJitterTwoInstancesAgree() {
        assertThat(take(new ReconnectBackoff(500, 30_000), 12)).isEqualTo(take(new ReconnectBackoff(500, 30_000), 12));
    }

    @Test
    void largeCapDoesNotOverflow() {
        ReconnectBackoff backoff = new ReconnectBackoff(1, Long.MAX_VALUE);
        for (int i = 0; i < 70; i++) assertThat(backoff.nextDelayMs()).isPositive();
        assertThat(backoff.nextDelayMs()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    void rejectsInvalidBounds() {
        assertThatThrownBy(() -> new ReconnectBackoff(0, 10)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReconnectBackoff(10, 9)).isInstanceOf(IllegalArgumentException.class);
    }
}
