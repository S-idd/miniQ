package dev.miniq.benchmark;

import dev.miniq.client.MiniQClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Scenario A, closed-loop publish throughput. Each of N connections (one platform thread each)
 * publishes a fixed ASCII payload and sends the next PUBLISH only after the previous {@code OK}
 * (the client allows one outstanding command per connection). Completions are counted only inside
 * the measurement window that follows the warmup window.
 */
public final class PublishScenario {
    private PublishScenario() { }

    private record Worker(WindowCounter counter, long published) { }

    public static ScenarioResult run(BenchmarkConfig config, int port) throws Exception {
        String payload = PayloadCodec.filler(config.payloadBytes());
        int n = config.connections();
        List<MiniQClient> clients = new ArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(n);
        try {
            for (int i = 0; i < n; i++) clients.add(MiniQClient.connect("127.0.0.1", port, 5_000, 30_000));
            long start = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
            long measureStart = start + TimeUnit.MILLISECONDS.toNanos(config.warmupMs());
            long measureEnd = measureStart + TimeUnit.MILLISECONDS.toNanos(config.measureMs());
            List<Future<Worker>> futures = new ArrayList<>();
            for (MiniQClient client : clients) {
                futures.add(pool.submit(() -> {
                    WindowCounter counter = new WindowCounter(measureStart, measureEnd);
                    NanoClock.SYSTEM.parkUntil(start);
                    long published = 0;
                    while (true) {
                        client.publish(BenchmarkConfig.TOPIC, payload);
                        long done = System.nanoTime();
                        published++;
                        if (done - measureEnd >= 0) break;
                        counter.record(done, config.payloadBytes());
                    }
                    return new Worker(counter, published);
                }));
            }
            long count = 0, bytes = 0, published = 0;
            long deadlineNanos = measureEnd + TimeUnit.SECONDS.toNanos(60);
            String error = null;
            for (Future<Worker> f : futures) {
                try {
                    Worker w = f.get(Math.max(1, deadlineNanos - System.nanoTime()), TimeUnit.NANOSECONDS);
                    count += w.counter().count();
                    bytes += w.counter().bytes();
                    published += w.published();
                } catch (Exception failure) {
                    Throwable cause = failure.getCause() != null ? failure.getCause() : failure;
                    if (error == null) error = cause.toString();
                }
            }
            long windowNanos = measureEnd - measureStart;
            double msgsPerSec = WindowCounter.perSecond(count, windowNanos);
            double mibPerSec = WindowCounter.mibPerSecond(bytes, windowNanos);
            JsonLine metrics = new JsonLine()
                    .put("measured_messages", count)
                    .put("measured_bytes", bytes)
                    .put("published_total_including_warmup", published)
                    .put("messages_per_s", msgsPerSec)
                    .put("mib_per_s", mibPerSec);
            String summary = String.format(Locale.ROOT, "publish conns=%d payload=%dB mode=%s: %.1f msg/s, %.3f MiB/s (%d msgs in %d ms window)",
                    n, config.payloadBytes(), config.serverMode(), msgsPerSec, mibPerSec, count, config.measureMs());
            return new ScenarioResult(error == null, error, "messages_per_s", msgsPerSec, summary, metrics);
        } finally {
            pool.shutdownNow();
            for (MiniQClient c : clients) c.close();
            if (!pool.awaitTermination(30, TimeUnit.SECONDS)) System.err.println("WARNING: publish workers did not stop");
        }
    }
}
