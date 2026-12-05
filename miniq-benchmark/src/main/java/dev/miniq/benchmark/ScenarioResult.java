package dev.miniq.benchmark;

/**
 * Outcome of one run. {@code headline} is the value aggregated across runs (messages/s for publish,
 * p99 nanoseconds for latency). A run with {@code valid == false} must not be reported as a result.
 */
public record ScenarioResult(boolean valid, String error, String headlineName, double headline,
                             String summary, JsonLine metrics) {
}
