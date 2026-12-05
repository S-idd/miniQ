package dev.miniq.benchmark;

import java.util.Arrays;

/**
 * Aggregation of one metric across repeated runs. The median of an odd count is the middle value;
 * of an even count it is the mean of the two middle values. Min and max are the extremes.
 */
public record Aggregate(int runs, double median, double min, double max) {

    public static Aggregate of(double[] values) {
        if (values.length == 0) throw new IllegalArgumentException("no runs to aggregate");
        double[] sorted = values.clone();
        Arrays.sort(sorted);
        int n = sorted.length;
        double median = n % 2 == 1 ? sorted[n / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0;
        return new Aggregate(n, median, sorted[0], sorted[n - 1]);
    }
}
