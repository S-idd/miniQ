package dev.miniq.benchmark;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LatencyTrackerTest {

    private static String p(long seq, long intended, long actual) {
        return PayloadCodec.encode(seq, intended, actual, 64);
    }

    @Test
    void latencyIsReceiveMinusIntendedAndOnlyWindowMessagesAreSampled() {
        LatencyTracker t = new LatencyTracker(100, 200, 5);
        t.onSent(0, 50, 50);    // warmup
        t.onSent(1, 100, 110);  // window, 10 late (> 5)
        t.onSent(2, 150, 152);  // window, on time
        t.onSent(3, 200, 200);  // after window
        t.onReceive(p(0, 50, 50), 60);
        t.onReceive(p(1, 100, 110), 130);
        t.onReceive(p(2, 150, 152), 160);
        t.onReceive(p(3, 200, 200), 205);
        assertThat(t.latencies()).containsExactly(30, 10);
        assertThat(t.sentInWindow()).isEqualTo(2);
        assertThat(t.late()).isEqualTo(1);
        assertThat(t.lost()).isZero();
        assertThat(t.allSentReceived()).isTrue();
    }

    @Test
    void lostAndDuplicatesAreCounted() {
        LatencyTracker t = new LatencyTracker(0, 1_000, 5);
        for (int i = 0; i < 5; i++) t.onSent(i, i, i);
        t.onReceive(p(0, 0, 0), 10);
        t.onReceive(p(1, 1, 1), 10);
        t.onReceive(p(1, 1, 1), 20); // redelivery
        t.onReceive(p(3, 3, 3), 10);
        assertThat(t.lost()).isEqualTo(2);
        assertThat(t.allSentReceived()).isFalse();
        assertThat(t.duplicates()).isEqualTo(1);
        assertThat(t.latencies()).containsExactly(10, 9, 7); // duplicate not sampled twice
        assertThat(t.sentTotal()).isEqualTo(5);
    }

    @Test
    void payloadCodecRoundTripsWithExactSize() {
        String s = PayloadCodec.encode(7, -123_456_789L, Long.MAX_VALUE, 100);
        assertThat(s).hasSize(100).doesNotContain("\n").matches("[\\x20-\\x7e]+");
        assertThat(PayloadCodec.decode(s)).isEqualTo(new PayloadCodec.Stamp(7, -123_456_789L, Long.MAX_VALUE));
        String worst = PayloadCodec.encode(Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, PayloadCodec.MIN_PAYLOAD_BYTES);
        assertThat(worst).hasSize(PayloadCodec.MIN_PAYLOAD_BYTES);
        assertThatThrownBy(() -> PayloadCodec.encode(1, 1, 1, 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PayloadCodec.decode("xxxx")).isInstanceOf(IllegalArgumentException.class);
        assertThat(PayloadCodec.filler(8)).isEqualTo("xxxxxxxx");
    }
}
