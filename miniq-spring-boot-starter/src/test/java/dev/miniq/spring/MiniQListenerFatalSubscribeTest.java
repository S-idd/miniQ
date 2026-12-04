package dev.miniq.spring;

import dev.miniq.client.Message;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class MiniQListenerFatalSubscribeTest {

    /**
     * Line server that answers SUBSCRIBE by topic: "fatal" gets an error-coded ERR, anything else gets OK
     * followed by one MSG; ACK gets OK. A real broker has no SUBSCRIBE error a fresh connection can hit.
     */
    static final class AutoReplyServer implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        final List<String> lines = new CopyOnWriteArrayList<>();
        final AtomicInteger accepted = new AtomicInteger();
        private final AtomicBoolean closed = new AtomicBoolean();
        private final Thread acceptThread;

        /** accept() and readLine() wake at least this often, so no server thread waits forever. */
        private static final int SO_TIMEOUT_MS = 500;

        AutoReplyServer() throws IOException {
            listener.setSoTimeout(SO_TIMEOUT_MS);
            acceptThread = Thread.ofPlatform().daemon(true).name("auto-reply-server").start(this::acceptLoop);
        }

        int port() { return listener.getLocalPort(); }

        long count(String line) { return lines.stream().filter(line::equals).count(); }

        private void acceptLoop() {
            while (!closed.get()) {
                Socket socket;
                try {
                    socket = listener.accept();
                    socket.setSoTimeout(SO_TIMEOUT_MS);
                } catch (SocketTimeoutException idle) {
                    continue; // Re-check closed.
                } catch (IOException stopped) {
                    return;
                }
                sockets.add(socket);
                accepted.incrementAndGet();
                Thread.ofVirtual().start(() -> serve(socket));
            }
        }

        private void serve(Socket socket) {
            try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
                OutputStream out = socket.getOutputStream();
                while (!closed.get()) {
                    String line;
                    try {
                        line = in.readLine();
                    } catch (SocketTimeoutException idle) {
                        continue; // Re-check closed; clients send whole lines in one write.
                    }
                    if (line == null) return;
                    lines.add(line);
                    String[] parts = line.split(" ");
                    if (parts[0].equals("SUBSCRIBE") && parts[1].equals("fatal")) {
                        write(out, "ERR SERVER_ERROR scripted rejection");
                    } else if (parts[0].equals("SUBSCRIBE")) {
                        write(out, "OK");
                        write(out, "MSG " + parts[1] + " 7 1 hello there");
                    } else if (parts[0].equals("ACK")) {
                        write(out, "OK");
                    }
                }
            } catch (IOException ignored) {
                // Connection closed.
            }
        }

        private static void write(OutputStream out, String line) throws IOException {
            out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
        }

        @Override
        public void close() throws InterruptedException {
            if (!closed.compareAndSet(false, true)) return;
            try { listener.close(); } catch (IOException ignored) { }
            for (Socket socket : sockets) {
                try { socket.close(); } catch (IOException ignored) { }
            }
            acceptThread.join(2_000);
        }
    }

    static class Listeners {
        final List<Message> good = new CopyOnWriteArrayList<>();
        final AtomicInteger fatalCalls = new AtomicInteger();

        @MiniQListener(topic = "fatal") void fatal(String payload) { fatalCalls.incrementAndGet(); }

        @MiniQListener(topic = "good", ackTimeoutMs = 300) void good(Message message) { good.add(message); }
    }

    @Test
    void errorCodedSubscribeIsFatalForThatListenerOnlyAndIsNeverRetried() throws Exception {
        try (AutoReplyServer server = new AutoReplyServer()) {
            new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(MiniQAutoConfiguration.class))
                    .withPropertyValues("miniq.host=127.0.0.1", "miniq.port=" + server.port(),
                            "miniq.reply-timeout-ms=1000",
                            "miniq.listener.reconnect-initial-ms=5", "miniq.listener.reconnect-max-ms=5")
                    .withBean("listeners", Listeners.class).run(context -> {
                        assertThat(context).hasNotFailed();
                        List<MiniQListenerContainer> containers = context
                                .getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers();
                        MiniQListenerContainer fatal = containers.stream()
                                .filter(c -> c.topic().equals("fatal")).findFirst().orElseThrow();
                        MiniQListenerContainer good = containers.stream()
                                .filter(c -> c.topic().equals("good")).findFirst().orElseThrow();
                        Await.until("fatal listener FAILED", () -> fatal.state() == MiniQListenerContainer.State.FAILED);
                        Listeners bean = context.getBean(Listeners.class);
                        Await.until("good listener received its message", () -> !bean.good.isEmpty());
                        Await.until("good listener acked", () -> server.count("ACK good 7 1") == 1);
                        Message message = bean.good.getFirst();
                        assertThat(message.offset()).isEqualTo(7);
                        assertThat(message.deliveryCount()).isEqualTo(1);
                        assertThat(message.payload()).isEqualTo("hello there");
                        assertThat(server.lines).contains("SUBSCRIBE good 300", "SUBSCRIBE fatal");
                        // With a 5 ms reconnect delay, any retry would show up many times in this window.
                        ListenerTestSupport.holdsFor("one fatal SUBSCRIBE, two connections, context up",
                                () -> server.count("SUBSCRIBE fatal") == 1 && server.accepted.get() == 2
                                        && fatal.state() == MiniQListenerContainer.State.FAILED
                                        && good.state() == MiniQListenerContainer.State.SUBSCRIBED
                                        && context.isRunning(),
                                Duration.ofMillis(500));
                        assertThat(fatal.connectAttempts.get()).isEqualTo(1);
                        assertThat(bean.fatalCalls.get()).isZero();
                    });
        }
        assertThat(ListenerTestSupport.listenerThreads()).isEmpty();
    }
}
