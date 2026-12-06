package dev.miniq.benchmark;

import dev.miniq.client.MiniQClient;

import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Scenario B, end-to-end latency at a fixed offered rate (open loop). One producer connection
 * publishes on the {@link PacingSchedule}; one consumer connection in the same JVM subscribes with
 * auto-ACK. Each payload carries its sequence number and its intended and actual System.nanoTime()
 * send times; the consumer handler takes System.nanoTime() on receipt and {@link LatencyTracker}
 * records receive minus INTENDED send time.
 */
public final class LatencyScenario {
    /** A send more than 1 ms behind its intended time counts as late. */
    public static final long LATE_THRESHOLD_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
    /** Long ACK timeout so redelivery does not happen during a healthy run. */
    public static final long SUBSCRIBE_ACK_TIMEOUT_MS = 60_000;

    private LatencyScenario() { }

    public static ScenarioResult run(BenchmarkConfig config, int port) throws Exception {
        long start = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200);
        long measureStart = start + TimeUnit.MILLISECONDS.toNanos(config.warmupMs());
        long measureEnd = measureStart + TimeUnit.MILLISECONDS.toNanos(config.measureMs());
        LatencyTracker tracker = new LatencyTracker(measureStart, measureEnd, LATE_THRESHOLD_NANOS);
        try (MiniQClient consumer = MiniQClient.connect("127.0.0.1", port, 5_000, 30_000, 1 << 16);
             MiniQClient producer = MiniQClient.connect("127.0.0.1", port, 5_000, 30_000)) {
            consumer.subscribe(BenchmarkConfig.TOPIC, SUBSCRIBE_ACK_TIMEOUT_MS,
                    message -> tracker.onReceive(message.payload(), System.nanoTime()), true);
            PacingSchedule schedule = new PacingSchedule(start, config.rate());
            String error = null;
            try {
                OpenLoopProducer.run(schedule, measureEnd, NanoClock.SYSTEM, (seq, intended, actual) -> {
                    producer.publish(BenchmarkConfig.TOPIC, PayloadCodec.encode(seq, intended, actual, config.payloadBytes()));
                    tracker.onSent(seq, intended, actual);
                });
            } catch (Exception failure) {
                error = failure.toString();
            }
            long drainDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.drainMs());
            while (!tracker.allSentReceived() && drainDeadline - System.nanoTime() > 0) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
            Percentiles.Summary s = Percentiles.summarize(tracker.latencies());
            long lost = tracker.lost(), dup = tracker.duplicates(), late = tracker.late();
            if (error == null && lost > 0) error = lost + " messages lost (not received within drain-ms)";
            if (error == null && dup > 0) error = dup + " duplicate deliveries";
            if (error == null && s.isEmpty()) error = "no latency samples in the measurement window";
            JsonLine metrics = new JsonLine()
                    .put("sent_total", tracker.sentTotal())
                    .put("sent_in_window", tracker.sentInWindow())
                    .put("latency_samples", s.count())
                    .put("lost", lost)
                    .put("duplicates", dup)
                    .put("late_sends", late)
                    .put("late_threshold_ns", LATE_THRESHOLD_NANOS);
            if (s.isEmpty()) {
                metrics.putNull("p50_ns").putNull("p95_ns").putNull("p99_ns").putNull("p999_ns").putNull("max_ns");
            } else {
                metrics.put("p50_ns", s.p50()).put("p95_ns", s.p95()).put("p99_ns", s.p99())
                        .put("p999_ns", s.p999()).put("max_ns", s.max());
            }
            String summary = String.format(Locale.ROOT,
                    "latency rate=%d/s payload=%dB mode=%s: n=%d p50=%.1fus p95=%.1fus p99=%.1fus p99.9=%.1fus max=%.1fus lost=%d dup=%d late=%d",
                    config.rate(), config.payloadBytes(), config.serverMode(), s.count(), s.p50() / 1e3, s.p95() / 1e3,
                    s.p99() / 1e3, s.p999() / 1e3, s.max() / 1e3, lost, dup, late);
            return new ScenarioResult(error == null, error, "p99_ns", s.p99(), summary, metrics);
        }
    }
}
