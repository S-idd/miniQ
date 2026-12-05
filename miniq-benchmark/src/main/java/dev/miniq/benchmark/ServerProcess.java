package dev.miniq.benchmark;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

/**
 * The broker under test as a separate JVM (the packaged miniq-server jar). It is started with
 * {@code --port 0}; the real port is read from the {@code MINIQ_READY port=<n>} line, waited for with a
 * deadline. stderr goes to a log file; stdout is drained by a daemon thread.
 *
 * <p>This class is the only owner of the child process and of the per-run data directory. {@link #close()}
 * stops the child ({@code destroy}, then {@code destroyForcibly}) and deletes the directory. A JVM shutdown
 * hook does the same when the harness gets SIGTERM or SIGINT, where {@code finally} blocks do not run.
 * SIGKILL of the harness cannot be handled.
 */
public final class ServerProcess implements AutoCloseable {
    private static final String READY = "MINIQ_READY port=";
    private static final long STOP_WAIT_SECONDS = 5;
    private final List<String> command;
    private final Path dataDir;
    private final Thread shutdownHook = new Thread(this::cleanUp, "miniq-bench-server-cleanup");
    // process and cleanedUp are guarded by this
    private Process process;
    private boolean cleanedUp;
    private volatile int port;

    private ServerProcess(List<String> command, Path dataDir) {
        this.command = command;
        this.dataDir = dataDir;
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

    /**
     * Starts the child and waits for its ready line. {@code dataDir} may be null; otherwise it is deleted by
     * {@link #close()}, by the shutdown hook, or before this method throws.
     */
    public static ServerProcess start(List<String> command, Path dataDir, Path stderrLog, long readyTimeoutMs) throws IOException {
        ServerProcess server = new ServerProcess(command, dataDir);
        // Registered before the child exists, so there is no moment with a child and no hook. During a
        // shutdown this throws IllegalStateException and no child is started.
        Runtime.getRuntime().addShutdownHook(server.shutdownHook);
        boolean started = false;
        try {
            server.awaitReady(server.spawn(stderrLog), stderrLog, readyTimeoutMs);
            started = true;
            return server;
        } finally {
            if (!started) server.close();
        }
    }

    private synchronized Process spawn(Path stderrLog) throws IOException {
        // the hook may already have run; it would not see a child started now
        if (cleanedUp) throw new IOException("harness is shutting down; server not started");
        process = new ProcessBuilder(command)
                .redirectError(ProcessBuilder.Redirect.to(stderrLog.toFile()))
                .start();
        return process;
    }

    private void awaitReady(Process process, Path stderrLog, long readyTimeoutMs) throws IOException {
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
            port = ready.get(readyTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException | ExecutionException | InterruptedException | RuntimeException failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new IOException("server did not become ready: " + failure + "; stderr: " + tail(stderrLog), failure);
        }
    }

    public int port() { return port; }

    public List<String> command() { return command; }

    public synchronized boolean isAlive() { return process.isAlive(); }

    public synchronized long pid() { return process.pid(); }

    /** For tests. */
    Thread shutdownHook() { return shutdownHook; }

    @Override public void close() {
        cleanUp();
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException shuttingDown) {
            // the hook is running or about to run; cleanUp is idempotent
        }
    }

    /** Shared by close() and the shutdown hook. Idempotent and never throws. */
    private synchronized void cleanUp() {
        if (cleanedUp) return;
        cleanedUp = true;
        try {
            if (process != null) stop(process);
        } catch (RuntimeException failure) {
            System.err.println("WARNING: could not stop the server: " + failure);
        }
        try {
            if (dataDir != null) deleteRecursively(dataDir);
        } catch (IOException | RuntimeException failure) {
            System.err.println("WARNING: could not delete " + dataDir + ": " + failure);
        }
    }

    private static void stop(Process process) {
        boolean interrupted = false;
        boolean exited = false;
        process.destroy();
        try {
            exited = process.waitFor(STOP_WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            interrupted = true;
        }
        if (!exited) {
            process.destroyForcibly();
            try {
                if (!process.waitFor(STOP_WAIT_SECONDS, TimeUnit.SECONDS)) {
                    System.err.println("WARNING: server pid " + process.pid() + " did not exit");
                }
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        try (Stream<Path> paths = Files.walk(dir)) {
            for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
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
