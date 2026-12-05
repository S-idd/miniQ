package dev.miniq.benchmark;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PercentilesTest {
    private static final long[] ONE_TO_TEN = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};

    @Test
    void emptyInputIsRejectedAndSummarisesAsEmpty() {
        assertThatThrownBy(() -> Percentiles.nearestRank(new long[0], 50)).isInstanceOf(IllegalArgumentException.class);
        assertThat(Percentiles.summarize(new long[0]).isEmpty()).isTrue();
        assertThat(Percentiles.summarize(new long[0]).count()).isZero();
    }

    @Test
    void oneElementIsEveryPercentile() {
        long[] one = {42};
        for (double p : new double[] {0.1, 1, 50, 99, 99.9, 100}) {
            assertThat(Percentiles.nearestRank(one, p)).isEqualTo(42);
        }
    }

    @Test
    void handComputedRanksOnOneToTen() {
        // r = ceil(p * 10 / 100)
        assertThat(Percentiles.nearestRank(ONE_TO_TEN, 1)).isEqualTo(1);    // ceil(0.1) = 1
        assertThat(Percentiles.nearestRank(ONE_TO_TEN, 10)).isEqualTo(1);   // ceil(1.0) = 1
        assertThat(Percentiles.nearestRank(ONE_TO_TEN, 11)).isEqualTo(2);   // ceil(1.1) = 2
        assertThat(Percentiles.nearestRank(ONE_TO_TEN, 50)).isEqualTo(5);   // ceil(5.0) = 5
        assertThat(Percentiles.nearestRank(ONE_TO_TEN, 51)).isEqualTo(6);   // ceil(5.1) = 6
        assertThat(Percentiles.nearestRank(ONE_TO_TEN, 90)).isEqualTo(9);   // ceil(9.0) = 9
        assertThat(Percentiles.nearestRank(ONE_TO_TEN, 99)).isEqualTo(10);  // ceil(9.9) = 10
    }

    @Test
    void p100IsTheMaximum() {
        assertThat(Percentiles.nearestRank(ONE_TO_TEN, 100)).isEqualTo(10);
        assertThat(Percentiles.nearestRank(new long[] {-5, 3, 7}, 100)).isEqualTo(7);
    }

    @Test
    void rankUsesExactDecimalArithmetic() {
        // 0.95 * 20 is 19.000000000000004 in double; nearest rank must be 19, not 20.
        assertThat(Percentiles.rank(20, 95)).isEqualTo(19);
        // 99.9% of 1000 = 999 exactly; 99.9% of 1001 = 999.999 -> 1000.
        assertThat(Percentiles.rank(1000, 99.9)).isEqualTo(999);
        assertThat(Percentiles.rank(1001, 99.9)).isEqualTo(1000);
        assertThat(Percentiles.rank(3, 50)).isEqualTo(2);   // ceil(1.5)
        assertThat(Percentiles.rank(4, 50)).isEqualTo(2);   // ceil(2.0)
    }

    @Test
    void tiesReturnTheTiedValue() {
        long[] ties = {1, 5, 5, 5, 5, 9};
        assertThat(Percentiles.nearestRank(ties, 20)).isEqualTo(5); // ceil(1.2) = 2
        assertThat(Percentiles.nearestRank(ties, 16)).isEqualTo(1); // ceil(0.96) = 1
        assertThat(Percentiles.nearestRank(ties, 50)).isEqualTo(5); // 3
        assertThat(Percentiles.nearestRank(ties, 66)).isEqualTo(5); // ceil(3.96) = 4
        assertThat(Percentiles.nearestRank(ties, 67)).isEqualTo(5); // ceil(4.02) = 5
        assertThat(Percentiles.nearestRank(ties, 84)).isEqualTo(9); // ceil(5.04) = 6
    }

    @Test
    void invalidPercentilesAreRejected() {
        for (double p : new double[] {0, -1, 100.0001, Double.NaN}) {
            assertThatThrownBy(() -> Percentiles.nearestRank(ONE_TO_TEN, p)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void summarizeSortsACopyAndReportsAllPercentiles() {
        long[] values = new long[1000];
        for (int i = 0; i < 1000; i++) values[i] = 1000 - i; // 1000..1, unsorted
        Percentiles.Summary s = Percentiles.summarize(values);
        assertThat(values[0]).isEqualTo(1000); // input not modified
        assertThat(s).isEqualTo(new Percentiles.Summary(1000, 500, 950, 990, 999, 1000));
    }
}
