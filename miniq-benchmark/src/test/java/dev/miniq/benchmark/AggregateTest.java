package dev.miniq.benchmark;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AggregateTest {

    @Test
    void oddCountMedianIsMiddleValue() {
        assertThat(Aggregate.of(new double[] {9, 1, 5})).isEqualTo(new Aggregate(3, 5, 1, 9));
    }

    @Test
    void evenCountMedianIsMeanOfMiddleTwo() {
        assertThat(Aggregate.of(new double[] {10, 1, 4, 100})).isEqualTo(new Aggregate(4, 7, 1, 100));
    }

    @Test
    void singleRun() {
        assertThat(Aggregate.of(new double[] {3.5})).isEqualTo(new Aggregate(1, 3.5, 3.5, 3.5));
    }

    @Test
    void medianIsNotTheMaxOrMin() {
        Aggregate a = Aggregate.of(new double[] {100, 200, 300, 400, 10_000});
        assertThat(a.median()).isEqualTo(300);
        assertThat(a.max()).isEqualTo(10_000);
        assertThat(a.min()).isEqualTo(100);
    }

    @Test
    void inputIsNotModifiedAndEmptyIsRejected() {
        double[] in = {3, 1, 2};
        Aggregate.of(in);
        assertThat(in).containsExactly(3, 1, 2);
        assertThatThrownBy(() -> Aggregate.of(new double[0])).isInstanceOf(IllegalArgumentException.class);
    }
}
