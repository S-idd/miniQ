package dev.miniq.benchmark;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The broker under test as a separate JVM (the packaged miniq-server jar). It is started with
 * {@code --port 0}; the real port is read from the {@code MINIQ_READY port=<n>} line, waited for with a
 * deadline. stderr goes to a log file; stdout is drained by a daemon thread. {@link #close()} destroys
 * the process (then forcibly) and waits for it to exit.
 */
public final class ServerProcess implements AutoCloseable {
    private static final String READY = "MINIQ_READY port=";
    private final Process process;
    private final List<String> command;
    private final int port;

    private ServerProcess(Process process, List<String> command, int port) {
        this.process = process;
        this.command = command;
        this.port = port;
    }

    /** The exact server command line; {@code dataDir} is null for in-memory mode. */
    public static List<String> command(Path javaBin, BenchmarkConfig config, Path dataDir) {
        List<String> cmd = new ArrayList<>(List.of(javaBin.toString(), "-Xmx" + config.serverHeap(),
                "-jar", config.serverJar().toString(), "--port", "0",
                "--max-in-flight", Integer.toString(config.maxInFlight())));
        if (config.serverMode() != BenchmarkConfig.ServerMode.MEMORY) {
            if (dataDir == null) throw new IllegalArgumentException("data directory required for " + config.serverMode());
            cmd.addAll(List.of("--data-dir", dataDir.toString(), "--fsync", config.serverMode().name()));
        }
        return List.copyOf(cmd);
    }

    public static ServerProcess start(List<String> command, Path stderrLog, long readyTimeoutMs) throws IOException {
        Process process = new ProcessBuilder(command)
                .redirectError(ProcessBuilder.Redirect.to(stderrLog.toFile()))
                .start();
        CompletableFuture<Integer> ready = new CompletableFuture<>();
        Thread drain = new Thread(() -> {
            try (BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = out.readLine()) != null) {
                    if (!ready.isDone() && line.startsWith(READY)) {
                        ready.complete(Integer.parseInt(line.substring(READY.length()).trim()));
                    }
                }
            } catch (IOException | RuntimeException ignored) {
                // stream closed when the process dies
            } finally {
                ready.completeExceptionally(new IOException("server stdout closed before MINIQ_READY"));
            }
        }, "miniq-bench-server-stdout");
        drain.setDaemon(true);
        drain.start();
        try {
            int port = ready.get(readyTimeoutMs, TimeUnit.MILLISECONDS);
            return new ServerProcess(process, command, port);
        } catch (TimeoutException | ExecutionException | InterruptedException | RuntimeException failure) {
            destroy(process);
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new IOException("server did not become ready: " + failure + "; stderr: " + tail(stderrLog), failure);
        }
    }

    public int port() { return port; }

    public List<String> command() { return command; }

    public boolean isAlive() { return process.isAlive(); }

    public long pid() { return process.pid(); }

    @Override public void close() { destroy(process); }

    private static void destroy(Process process) {
        process.destroy();
        try {
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                if (!process.waitFor(10, TimeUnit.SECONDS)) {
                    System.err.println("WARNING: server pid " + process.pid() + " did not exit");
                }
            }
        } catch (InterruptedException interrupted) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
        }
    }

    static String tail(Path log) {
        try {
            List<String> lines = Files.readAllLines(log, StandardCharsets.UTF_8);
            return String.join(" | ", lines.subList(Math.max(0, lines.size() - 5), lines.size()));
        } catch (IOException e) {
            return "(no stderr log)";
        }
    }
}
