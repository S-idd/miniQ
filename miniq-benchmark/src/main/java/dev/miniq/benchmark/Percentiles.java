package dev.miniq.benchmark;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Arrays;

/**
 * Percentiles by the <b>nearest-rank</b> method, with no interpolation.
 *
 * <p>For {@code n} values sorted ascending as {@code v[1..n]} (1-based) and a percentile {@code p}
 * with {@code 0 < p <= 100}, the result is {@code v[r]} where {@code r = ceil(p * n / 100)}.
 * The rank is computed in exact decimal arithmetic ({@link BigDecimal}), so for example the
 * 95th percentile of 20 values is rank 19, not rank 20 as {@code Math.ceil(0.95 * 20)} would give
 * through floating-point rounding. Every result is one of the input values. {@code p = 100} returns
 * the maximum. {@code p <= 0}, {@code p > 100}, NaN and an empty input are rejected.
 */
public final class Percentiles {
    private static final BigDecimal HUNDRED = BigDecimal.valueOf(100);

    private Percentiles() { }

    /** 1-based nearest rank {@code ceil(p * n / 100)} for {@code n >= 1} values. */
    static int rank(int n, double p) {
        if (n < 1) throw new IllegalArgumentException("no values");
        if (Double.isNaN(p) || p <= 0 || p > 100) throw new IllegalArgumentException("percentile must be in (0, 100]: " + p);
        return BigDecimal.valueOf(p).multiply(BigDecimal.valueOf(n))
                .divide(HUNDRED)
                .setScale(0, RoundingMode.CEILING)
                .intValueExact();
    }

    /** Nearest-rank percentile of values that are already sorted ascending. */
    public static long nearestRank(long[] sortedAscending, double p) {
        return sortedAscending[rank(sortedAscending.length, p) - 1];
    }

    /** Sorts a copy of the values and summarises them; an empty input yields {@link Summary#EMPTY}. */
    public static Summary summarize(long[] values) {
        if (values.length == 0) return Summary.EMPTY;
        long[] sorted = values.clone();
        Arrays.sort(sorted);
        return new Summary(sorted.length,
                nearestRank(sorted, 50), nearestRank(sorted, 95), nearestRank(sorted, 99),
                nearestRank(sorted, 99.9), sorted[sorted.length - 1]);
    }

    /** Count and nearest-rank percentiles; {@code count == 0} means no values (other fields are 0). */
    public record Summary(long count, long p50, long p95, long p99, long p999, long max) {
        public static final Summary EMPTY = new Summary(0, 0, 0, 0, 0, 0);

        public boolean isEmpty() { return count == 0; }
    }
}
