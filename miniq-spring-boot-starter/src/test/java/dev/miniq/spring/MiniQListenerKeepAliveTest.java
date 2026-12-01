package dev.miniq.spring;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A listener-only application (no web server, nothing else keeping the JVM up) runs in a child JVM: it
 * must stay alive after main() returns, because the listener supervisor is a non-daemon thread, and it
 * must exit on its own once its context closes, because stop() ends that thread.
 */
class MiniQListenerKeepAliveTest {
    private static final Duration CHILD_START = Duration.ofSeconds(30);
    private static final long CHILD_EXIT_SECONDS = 15;

    /** The child application: main() starts the context and returns; a daemon thread closes it on request. */
    public static final class ListenerOnlyApp {
        public static void main(String[] args) {
            SpringApplication application = new SpringApplication(ListenerOnlyConfig.class);
            application.setWebApplicationType(WebApplicationType.NONE);
            application.setBannerMode(Banner.Mode.OFF);
            ConfigurableApplicationContext context = application.run(args);
            // Deliberate block on stdin on a DAEMON thread, so it cannot keep the JVM alive by itself.
            // Released by the test writing a line, or by end of input when the test JVM goes away.
            Thread.ofPlatform().daemon(true).name("close-on-stdin").start(() -> {
                try (BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                    in.readLine();
                } catch (IOException ignored) {
                    // End of input: close as well.
                }
                context.close();
                System.out.println("CHILD_CONTEXT_CLOSED");
            });
            System.out.println("CHILD_MAIN_RETURNED");
        }
    }

    static class IdleListener {
        @MiniQListener(topic = "keepalive") void on(String payload) { }
    }

    @Configuration(proxyBeanMethods = false)
    @ImportAutoConfiguration(MiniQAutoConfiguration.class)
    static class ListenerOnlyConfig {
        @Bean IdleListener idleListener() { return new IdleListener(); }
    }

    private static String output(Path log) {
        try {
            return Files.exists(log) ? Files.readString(log, StandardCharsets.UTF_8) : "";
        } catch (IOException unreadable) {
            return "";
        }
    }

    @Test
    void listenerOnlyApplicationStaysAliveUntilItsContextClosesThenExits(@TempDir Path dir) throws Exception {
        Path log = dir.resolve("child.log");
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        // No broker on this port: the listener stays in reconnect backoff, the realistic "no broker yet" case.
        Process child = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"),
                ListenerOnlyApp.class.getName(),
                "--miniq.host=127.0.0.1", "--miniq.port=" + BrokerFixture.unusedPort(),
                "--miniq.listener.reconnect-initial-ms=100", "--miniq.listener.reconnect-max-ms=100")
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            Await.until("child main() returned", () -> output(log).contains("CHILD_MAIN_RETURNED")
                    || !child.isAlive(), CHILD_START);
            Await.until("child listener supervisor retrying", () -> output(log).contains("reconnect attempt")
                    || !child.isAlive(), CHILD_START);
            ListenerTestSupport.holdsFor("child JVM alive after main() returned", child::isAlive, Duration.ofSeconds(1));

            try (OutputStream stdin = child.getOutputStream()) {
                stdin.write("close\n".getBytes(StandardCharsets.UTF_8));
            }
            assertThat(child.waitFor(CHILD_EXIT_SECONDS, TimeUnit.SECONDS))
                    .as("child JVM exits on its own within " + CHILD_EXIT_SECONDS + " s after its context closes")
                    .isTrue();
            assertThat(output(log)).contains("CHILD_CONTEXT_CLOSED");
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor(10, TimeUnit.SECONDS);
            }
        }
    }
}
