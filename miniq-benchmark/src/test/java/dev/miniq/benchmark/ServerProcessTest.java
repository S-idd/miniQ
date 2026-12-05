package dev.miniq.benchmark;

import static dev.miniq.benchmark.ServerProcessProbe.fakeServerCommand;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ServerProcessTest {
    private static final long DEADLINE_SECONDS = 30;

    @TempDir Path tmp;

    @Test void sigtermToTheHarnessStopsTheChildAndDeletesTheDataDir() throws Exception {
        sigtermProbe();
    }

    @Test void sigtermStopsAChildThatIgnoresSigterm() throws Exception {
        sigtermProbe("ignore-term");
    }

    @Test void closeStopsTheChildDeletesTheDataDirAndRemovesTheHook() throws Exception {
        Path dataDir = dataDir();
        ServerProcess server = ServerProcess.start(fakeServerCommand(List.of()), dataDir, tmp.resolve("err.log"), 30_000);
        try {
            assertThat(server.isAlive()).isTrue();
            server.close();
            assertThat(server.isAlive()).isFalse();
            assertThat(dataDir).doesNotExist();
            // false = close() had already removed it
            assertThat(Runtime.getRuntime().removeShutdownHook(server.shutdownHook())).isFalse();
            server.close();
        } finally {
            server.close();
        }
    }

    @Test void hookIsHarmlessWhenTheChildHasAlreadyExited() throws Exception {
        Path dataDir = dataDir();
        ServerProcess server = ServerProcess.start(fakeServerCommand(List.of()), dataDir, tmp.resolve("err.log"), 30_000);
        try {
            ProcessHandle child = ProcessHandle.of(server.pid()).orElseThrow();
            child.destroyForcibly();
            child.onExit().get(DEADLINE_SECONDS, TimeUnit.SECONDS);

            Thread hook = server.shutdownHook();
            assertThat(Runtime.getRuntime().removeShutdownHook(hook)).isTrue();
            AtomicReference<Throwable> thrown = new AtomicReference<>();
            hook.setUncaughtExceptionHandler((thread, failure) -> thrown.set(failure));
            hook.start();
            hook.join(TimeUnit.SECONDS.toMillis(DEADLINE_SECONDS));
            assertThat(hook.isAlive()).isFalse();
            assertThat(thrown.get()).isNull();
            assertThat(dataDir).doesNotExist();
            server.close();
        } finally {
            server.close();
        }
    }

    @Test void failedStartDeletesTheDataDir() throws Exception {
        Path dataDir = dataDir();
        List<String> exitsWithoutReadyLine = List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-version");
        assertThatThrownBy(() -> ServerProcess.start(exitsWithoutReadyLine, dataDir, tmp.resolve("err.log"), 30_000))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("did not become ready");
        assertThat(dataDir).doesNotExist();
    }

    /** Runs the probe as a separate JVM, sends it SIGTERM and checks what it leaves behind. */
    private void sigtermProbe(String... fakeServerArgs) throws Exception {
        Path dataDir = dataDir();
        Path probeLog = tmp.resolve("probe.log");
        List<String> args = new ArrayList<>(List.of(dataDir.toString(), tmp.resolve("fake.log").toString()));
        args.addAll(List.of(fakeServerArgs));
        Process probe = new ProcessBuilder(ServerProcessProbe.javaCommand(ServerProcessProbe.class, args))
                .redirectError(probeLog.toFile())
                .start();
        ProcessHandle fake = null;
        try {
            long pid = readFakePid(probe);
            fake = ProcessHandle.of(pid).orElseThrow();
            assertThat(fake.isAlive()).isTrue();
            assertThat(dataDir).exists();

            probe.destroy(); // SIGTERM

            assertThat(probe.waitFor(DEADLINE_SECONDS, TimeUnit.SECONDS)).as("probe exited").isTrue();
            ProcessHandle child = fake;
            assertThat(await(() -> !child.isAlive())).as("fake server %s stopped", pid).isTrue();
            assertThat(await(() -> Files.notExists(dataDir))).as("data directory deleted").isTrue();
        } finally {
            if (fake != null) fake.destroyForcibly();
            probe.descendants().forEach(ProcessHandle::destroyForcibly);
            probe.destroyForcibly();
            probe.waitFor(DEADLINE_SECONDS, TimeUnit.SECONDS);
        }
    }

    private static long readFakePid(Process probe) throws Exception {
        CompletableFuture<Long> pid = new CompletableFuture<>();
        Thread reader = new Thread(() -> {
            try (BufferedReader out = new BufferedReader(new InputStreamReader(probe.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while (!pid.isDone() && (line = out.readLine()) != null) {
                    if (line.startsWith("FAKE_PID=")) pid.complete(Long.parseLong(line.substring("FAKE_PID=".length())));
                }
                pid.completeExceptionally(new IOException("probe stdout closed before FAKE_PID"));
            } catch (IOException | RuntimeException failure) {
                pid.completeExceptionally(failure);
            }
        }, "probe-stdout");
        reader.setDaemon(true);
        reader.start();
        return pid.get(DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    private Path dataDir() throws IOException {
        Path dir = tmp.resolve("data-test");
        Files.createDirectories(dir.resolve("topic"));
        Files.writeString(dir.resolve("topic").resolve("segment.log"), "x");
        return dir;
    }

    private static boolean await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_SECONDS);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) return false;
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20));
        }
        return true;
    }
}
