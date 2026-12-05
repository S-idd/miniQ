package dev.miniq.benchmark;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

/**
 * Runs one scenario with one parameter set {@code --runs} times. Each run gets a fresh server
 * process (and a fresh data directory in data-dir modes, deleted afterwards). One JSON line per run is
 * appended to {@code <out>/results.jsonl}; a human summary goes to stdout. Exit code 0 only if every
 * run was valid.
 */
public final class BenchmarkMain {
    private BenchmarkMain() { }

    public static void main(String[] args) throws Exception {
        final BenchmarkConfig config;
        try {
            config = BenchmarkConfig.parse(args);
        } catch (IllegalArgumentException invalid) {
            System.err.println(invalid.getMessage());
            System.err.println(BenchmarkConfig.USAGE);
            System.exit(2);
            return;
        }
        if (!Files.isRegularFile(config.serverJar())) {
            System.err.println("server jar not found: " + config.serverJar() + " (build with mvn package first)");
            System.exit(2);
        }
        EnvironmentInfo env = EnvironmentInfo.detect();
        Path out = config.outDir();
        Files.createDirectories(out.resolve("logs"));
        Path results = out.resolve("results.jsonl");
        Path javaBin = Path.of(System.getProperty("java.home"), "bin", "java");
        System.out.println("environment: " + env.toJson());
        System.out.println("parameters:  " + config.toJson());

        List<Double> headlines = new ArrayList<>();
        String headlineName = null;
        boolean allValid = true;
        for (int run = 1; run <= config.runs(); run++) {
            String runId = Instant.now().toString().replace(':', '-') + "-" + config.scenario().name().toLowerCase(Locale.ROOT) + "-r" + run;
            Path dataDir = config.serverMode() == BenchmarkConfig.ServerMode.MEMORY ? null : out.resolve("data-" + runId);
            List<String> command = ServerProcess.command(javaBin, config, dataDir);
            ScenarioResult result;
            boolean serverAliveAtEnd;
            try (ServerProcess server = ServerProcess.start(command, out.resolve("logs").resolve(runId + "-server.log"),
                    config.readyTimeoutMs())) {
                try {
                    result = config.scenario() == BenchmarkConfig.Scenario.PUBLISH
                            ? PublishScenario.run(config, server.port())
                            : LatencyScenario.run(config, server.port());
                } catch (Exception failure) {
                    result = new ScenarioResult(false, failure.toString(), "none", Double.NaN, "run failed: " + failure, new JsonLine());
                }
                serverAliveAtEnd = server.isAlive();
            } finally {
                if (dataDir != null) deleteRecursively(dataDir);
            }
            boolean valid = result.valid() && serverAliveAtEnd;
            String error = result.error() != null ? result.error() : serverAliveAtEnd ? null : "server process died during the run";
            JsonLine record = new JsonLine()
                    .put("run_id", runId)
                    .put("run", run)
                    .put("timestamp", Instant.now().toString())
                    .put("git_commit", config.gitCommit())
                    .put("params", config.toJson())
                    .put("environment", env.toJson())
                    .put("server_command", command)
                    .put("generator_jvm", javaBin + " " + String.join(" ", java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments()))
                    .put("valid", valid)
                    .put("error", error)
                    .put("metrics", result.metrics());
            Files.writeString(results, record + "\n", StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            System.out.println("run " + run + "/" + config.runs() + (valid ? " OK   " : " INVALID ") + result.summary()
                    + (error != null ? " error=" + error : ""));
            if (valid) {
                headlines.add(result.headline());
                headlineName = result.headlineName();
            }
            allValid &= valid;
        }
        if (!headlines.isEmpty()) {
            Aggregate agg = Aggregate.of(headlines.stream().mapToDouble(Double::doubleValue).toArray());
            System.out.printf(Locale.ROOT, "aggregate over %d valid run(s) of %s: median=%.1f min=%.1f max=%.1f%n",
                    agg.runs(), headlineName, agg.median(), agg.min(), agg.max());
        }
        System.out.println("results appended to " + results);
        System.exit(allValid ? 0 : 1);
    }

    static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        try (Stream<Path> paths = Files.walk(dir)) {
            for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
        }
    }
}
