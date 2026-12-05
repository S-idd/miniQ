package dev.miniq.benchmark;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Test-only stand-in for the harness: starts a {@link ServerProcess} around a {@link FakeServer}, prints the
 * child's pid and blocks without ever calling close(). Args: dataDir stderrLog [fake server args].
 */
public final class ServerProcessProbe {
    private ServerProcessProbe() { }

    public static void main(String[] args) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(FakeServer.LIFETIME_SECONDS);
        ServerProcess server = ServerProcess.start(
                fakeServerCommand(List.of(args).subList(2, args.length)), Path.of(args[0]), Path.of(args[1]), 30_000);
        System.out.println("FAKE_PID=" + server.pid());
        System.out.flush();
        FakeServer.parkUntil(deadline);
        Runtime.getRuntime().halt(3);
    }

    static List<String> javaCommand(Class<?> main, List<String> args) {
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx64m", "-cp", System.getProperty("java.class.path"), main.getName()));
        command.addAll(args);
        return command;
    }

    static List<String> fakeServerCommand(List<String> args) {
        return javaCommand(FakeServer.class, args);
    }
}
