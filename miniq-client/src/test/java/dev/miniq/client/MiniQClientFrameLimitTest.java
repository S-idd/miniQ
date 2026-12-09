package dev.miniq.client;

import dev.miniq.core.Broker;
import dev.miniq.core.BrokerConfig;
import dev.miniq.server.MiniqServer;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A MSG line carries more header than the PUBLISH line that stored its payload (offset and delivery
 * count), so the client must accept inbound lines longer than the request line limit.
 */
class MiniQClientFrameLimitTest {
    private static final long WAIT_SECONDS = 10;
    private static final String TOPIC = "big";

    @Test
    void maxSizePayloadAtTwoDigitOffsetIsDeliveredWithoutDisconnect() throws Exception {
        BrokerConfig config = new BrokerConfig(5_000, 16, BrokerConfig.DEFAULT_MAX_LINE_BYTES);
        try (Broker broker = new Broker(Clock.systemUTC(), config)) {
            broker.start();
            try (MiniqServer server = new MiniqServer(broker, config, 0)) {
                server.start();
                try (MiniQClient producer = connect(server.port()); MiniQClient consumer = connect(server.port())) {
                    for (int i = 0; i < 10; i++) producer.publish(TOPIC, "filler-" + i);
                    String payload = "x".repeat(maxPayloadBytes(TOPIC));
                    assertThat(producer.publish(TOPIC, payload)).isEqualTo(10);

                    ArrayBlockingQueue<Message> received = new ArrayBlockingQueue<>(16);
                    consumer.subscribe(TOPIC, 5_000, received::offer, true);

                    Message big = null;
                    for (int i = 0; i < 11 && !consumer.isClosed(); i++) {
                        Message next = received.poll(WAIT_SECONDS, TimeUnit.SECONDS);
                        if (next == null) break;
                        if (next.offset() == 10) big = next;
                    }
                    // "MSG big 10 1 " + payload + LF is one byte over the 65,536-byte request limit.
                    assertThat(big).as("max-size MSG at offset 10 (consumer closed: %s)", consumer.isClosed())
                            .isNotNull();
                    assertThat(big.payload()).isEqualTo(payload);
                    assertThat(consumer.isClosed()).isFalse();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
                    while (broker.stats().acked() < 11 && System.nanoTime() < deadline) {
                        new CountDownLatch(1).await(20, TimeUnit.MILLISECONDS);
                    }
                    assertThat(broker.stats().acked()).isEqualTo(11);
                    assertThat(broker.stats().redeliveries()).isZero();
                }
            }
        }
    }

    @Test
    void acceptsInboundLineOfExactlyTheInboundLimit() throws Exception {
        String line = msgLineOfTotalBytes(MiniQClient.MAX_INBOUND_LINE_BYTES);
        try (FakeServer fake = new FakeServer(line); MiniQClient client = connect(fake.port())) {
            ArrayBlockingQueue<Message> received = new ArrayBlockingQueue<>(1);
            client.subscribe(TOPIC, received::offer);
            Message message = received.poll(WAIT_SECONDS, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            assertThat(message.offset()).isEqualTo(Long.MAX_VALUE);
            assertThat(message.deliveryCount()).isEqualTo(Integer.MAX_VALUE);
            assertThat(client.isClosed()).isFalse();
        }
    }

    @Test
    void closesOnInboundLineOneByteOverTheInboundLimit() throws Exception {
        String line = msgLineOfTotalBytes(MiniQClient.MAX_INBOUND_LINE_BYTES + 1);
        try (FakeServer fake = new FakeServer(line); MiniQClient client = connect(fake.port())) {
            client.subscribe(TOPIC, ignored -> { });
            assertThat(client.awaitClosed(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> client.publish(TOPIC, "x"))
                    .isInstanceOf(MiniQException.class)
                    .hasMessageContaining("exceeded line limit");
        }
    }

    @Test
    void inboundLimitCoversTheLargestPossibleMsgHeader() {
        // Largest MSG: PUBLISH line at the request limit, "PUBLISH " swapped for "MSG ", plus a
        // 19-digit offset and a 10-digit delivery count, each followed by a space.
        int largestMsg = MiniQClient.MAX_LINE_BYTES - "PUBLISH ".length() + "MSG ".length()
                + String.valueOf(Long.MAX_VALUE).length() + 1 + String.valueOf(Integer.MAX_VALUE).length() + 1;
        assertThat(MiniQClient.MAX_INBOUND_LINE_BYTES).isGreaterThanOrEqualTo(largestMsg);
    }

    private static int maxPayloadBytes(String topic) {
        return BrokerConfig.DEFAULT_MAX_LINE_BYTES - "PUBLISH ".length() - topic.length() - 1 - 1;
    }

    /** A MSG line with maximal offset and delivery count whose length including LF is {@code totalBytes}. */
    private static String msgLineOfTotalBytes(int totalBytes) {
        String header = "MSG " + TOPIC + " " + Long.MAX_VALUE + " " + Integer.MAX_VALUE + " ";
        return header + "y".repeat(totalBytes - header.length() - 1);
    }

    private static MiniQClient connect(int port) throws Exception {
        return MiniQClient.connect("127.0.0.1", port, 1_000);
    }

    /** Answers the first request with OK, then sends one prepared line. */
    private static final class FakeServer implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket(0);
        private final Thread thread;

        private FakeServer(String line) throws Exception {
            thread = Thread.ofVirtual().start(() -> {
                try (Socket socket = listener.accept()) {
                    BufferedReader in = new BufferedReader(
                            new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                    OutputStream out = socket.getOutputStream();
                    if (in.readLine() == null) return;
                    out.write("OK\n".getBytes(StandardCharsets.UTF_8));
                    out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
                    out.flush();
                    while (in.readLine() != null) {
                        // keep the connection open until the client closes it
                    }
                } catch (Exception ignored) {
                    // the client closing the socket ends the fake server
                }
            });
        }

        private int port() { return listener.getLocalPort(); }

        @Override public void close() throws Exception {
            listener.close();
            thread.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
        }
    }
}
