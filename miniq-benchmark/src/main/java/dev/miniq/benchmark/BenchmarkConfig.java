package dev.miniq.benchmark;

import java.nio.file.Path;
import java.util.Locale;

/** Validated parameters of one benchmark invocation (one scenario, one parameter set, N runs). */
public record BenchmarkConfig(
        Scenario scenario,
        int payloadBytes,
        long warmupMs,
        long measureMs,
        long rate,
        int connections,
        ServerMode serverMode,
        int runs,
        int maxInFlight,
        String serverHeap,
        long drainMs,
        long readyTimeoutMs,
        Path outDir,
        Path serverJar,
        String gitCommit) {

    public enum Scenario { PUBLISH, LATENCY }

    /** In-memory broker, or a data directory with one of the fsync modes the server offers. */
    public enum ServerMode { MEMORY, NONE, EVERY_WRITE }

    public static final String TOPIC = "bench";
    /** Server line limit (BrokerConfig.DEFAULT_MAX_LINE_BYTES) including LF. */
    public static final int MAX_LINE_BYTES = 65_536;
    /** Largest payload that fits {@code "PUBLISH bench <payload>\n"} in one line. */
    public static final int MAX_PAYLOAD_BYTES = MAX_LINE_BYTES - "PUBLISH ".length() - TOPIC.length() - 1 - 1;

    public static final String USAGE = String.join("\n",
            "Usage: java -jar miniq-benchmark.jar --scenario publish|latency [options]",
            "  --payload-bytes <" + PayloadCodec.MIN_PAYLOAD_BYTES + ".." + MAX_PAYLOAD_BYTES + ">  default 1024",
            "  --warmup-ms <0..>            default 10000",
            "  --measure-ms <100..>         default 30000",
            "  --rate <1..1000000>          messages/s, latency scenario only, default 1000",
            "  --connections <1..256>       producer connections, publish scenario only, default 1",
            "  --server-mode memory|NONE|EVERY_WRITE   default memory",
            "  --runs <1..100>              default 1",
            "  --max-in-flight <1..>        server --max-in-flight, default 16 (server default)",
            "  --server-heap <n>m|<n>g      server -Xmx, default 2g",
            "  --drain-ms <1..>             latency: wait for outstanding deliveries, default 10000",
            "  --ready-timeout-ms <1..>     wait for MINIQ_READY, default 30000",
            "  --out <dir>                  default bench-results",
            "  --server-jar <path>          default miniq-server/target/miniq-server.jar",
            "  --git-commit <hash>          recorded in each result, default unknown");

    public static BenchmarkConfig parse(String[] args) {
        Scenario scenario = null;
        int payloadBytes = 1024;
        long warmupMs = 10_000, measureMs = 30_000, rate = 1_000, drainMs = 10_000, readyTimeoutMs = 30_000;
        int connections = 1, runs = 1, maxInFlight = 16;
        ServerMode mode = ServerMode.MEMORY;
        String heap = "2g", gitCommit = "unknown";
        Path outDir = Path.of("bench-results"), serverJar = Path.of("miniq-server/target/miniq-server.jar");
        for (int i = 0; i < args.length; i++) {
            String name = args[i];
            if (i + 1 >= args.length) throw new IllegalArgumentException("Missing value for " + name);
            String value = args[++i];
            switch (name) {
                case "--scenario" -> scenario = switch (value) {
                    case "publish" -> Scenario.PUBLISH;
                    case "latency" -> Scenario.LATENCY;
                    default -> throw new IllegalArgumentException("--scenario must be publish or latency");
                };
                case "--payload-bytes" -> payloadBytes = (int) number(name, value, PayloadCodec.MIN_PAYLOAD_BYTES, MAX_PAYLOAD_BYTES);
                case "--warmup-ms" -> warmupMs = number(name, value, 0, 3_600_000);
                case "--measure-ms" -> measureMs = number(name, value, 100, 3_600_000);
                case "--rate" -> rate = number(name, value, 1, 1_000_000);
                case "--connections" -> connections = (int) number(name, value, 1, 256);
                case "--server-mode" -> mode = switch (value) {
                    case "memory" -> ServerMode.MEMORY;
                    case "NONE" -> ServerMode.NONE;
                    case "EVERY_WRITE" -> ServerMode.EVERY_WRITE;
                    default -> throw new IllegalArgumentException("--server-mode must be memory, NONE or EVERY_WRITE");
                };
                case "--runs" -> runs = (int) number(name, value, 1, 100);
                case "--max-in-flight" -> maxInFlight = (int) number(name, value, 1, 1_000_000);
                case "--server-heap" -> {
                    if (!value.matches("[1-9][0-9]{0,5}[mg]")) throw new IllegalArgumentException("--server-heap must look like 512m or 2g");
                    heap = value;
                }
                case "--drain-ms" -> drainMs = number(name, value, 1, 600_000);
                case "--ready-timeout-ms" -> readyTimeoutMs = number(name, value, 1, 600_000);
                case "--out" -> outDir = Path.of(value);
                case "--server-jar" -> serverJar = Path.of(value);
                case "--git-commit" -> {
                    if (value.isBlank()) throw new IllegalArgumentException("--git-commit must not be blank");
                    gitCommit = value;
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + name);
            }
        }
        if (scenario == null) throw new IllegalArgumentException("--scenario is required");
        return new BenchmarkConfig(scenario, payloadBytes, warmupMs, measureMs, rate, connections, mode, runs,
                maxInFlight, heap, drainMs, readyTimeoutMs, outDir, serverJar, gitCommit);
    }

    private static long number(String name, String value, long min, long max) {
        final long parsed;
        try {
            parsed = Long.parseLong(value);
        } catch (NumberFormatException bad) {
            throw new IllegalArgumentException("Invalid number for " + name + ": " + value);
        }
        if (parsed < min || parsed > max) throw new IllegalArgumentException(name + " must be " + min + ".." + max);
        return parsed;
    }

    /** All parameters as a JSON object, recorded with every result. */
    public JsonLine toJson() {
        JsonLine json = new JsonLine()
                .put("scenario", scenario.name().toLowerCase(Locale.ROOT))
                .put("payload_bytes", payloadBytes)
                .put("warmup_ms", warmupMs)
                .put("measure_ms", measureMs);
        if (scenario == Scenario.LATENCY) json.put("rate_per_s", rate);
        else json.put("connections", connections);
        return json.put("server_mode", serverMode == ServerMode.MEMORY ? "memory" : serverMode.name())
                .put("runs", runs)
                .put("max_in_flight", maxInFlight)
                .put("server_heap", serverHeap)
                .put("drain_ms", drainMs);
    }
}
