package dev.miniq.demo.e2e;

import dev.miniq.demo.notification.NotificationApplication;
import dev.miniq.demo.orders.OrdersApplication;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The demo end to end: HTTP to demo-orders, over TCP through a real MiniQ broker, to demo-notification,
 * and back out over HTTP. Every test gets its own broker and applications on free ports.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class DemoEndToEndTest {
    private static final Duration DEADLINE = Duration.ofSeconds(10);
    /** Longer than the broker's default 5 s ack timeout, so an unacked message would be redelivered. */
    private static final Duration SETTLE = Duration.ofSeconds(6);

    private final JsonMapper json = JsonMapper.builder().build();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final List<ConfigurableApplicationContext> apps = new ArrayList<>();
    private E2eBroker broker;

    @BeforeEach
    void startBroker() throws IOException {
        broker = E2eBroker.start(0);
    }

    @AfterEach
    void stopEverything() {
        try {
            // Apps first, newest first, so no listener is left retrying against a closed broker.
            for (ConfigurableApplicationContext app : apps.reversed()) app.close();
        } finally {
            apps.clear();
            broker.close();
            http.close();
        }
    }

    @Test
    void validOrderBecomesExactlyOneNotification() throws Exception {
        ConfigurableApplicationContext orders = startOrders();
        ConfigurableApplicationContext notification = startNotification();

        HttpResponse<String> response = postOrder(orders, "alice", "coffee beans", 2);

        assertThat(response.statusCode()).isEqualTo(202);
        String orderId = json.readTree(response.body()).get("orderId").asString();
        awaitNotifications(notification, 1);
        awaitAcked(1);
        List<JsonNode> received = notifications(notification);
        assertThat(received).hasSize(1);
        JsonNode only = received.getFirst();
        assertThat(only.get("orderId").asString()).isEqualTo(orderId);
        assertThat(only.get("customer").asString()).isEqualTo("alice");
        assertThat(only.get("item").asString()).isEqualTo("coffee beans");
        assertThat(only.get("quantity").asInt()).isEqualTo(2);
        assertThat(only.get("message").asString())
                .isEqualTo("NOTIFY customer=alice: order " + orderId + " for 2 x coffee beans received");
        assertThat(broker.stats().published()).isEqualTo(1);
    }

    @Test
    void sequentialOrdersAreNotifiedInOrder() throws Exception {
        ConfigurableApplicationContext orders = startOrders();
        ConfigurableApplicationContext notification = startNotification();

        List<String> posted = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            posted.add(accepted(postOrder(orders, "customer-" + i, "item-" + i, i)));
        }

        awaitNotifications(notification, 5);
        awaitAcked(5);
        assertThat(orderIds(notification)).containsExactlyElementsOf(posted);
    }

    @Test
    void orderPlacedBeforeNotificationEverStartedIsDeliveredOnce() throws Exception {
        ConfigurableApplicationContext orders = startOrders();
        String orderId = accepted(postOrder(orders, "bob", "pen", 1));
        assertThat(broker.stats().published()).isEqualTo(1);
        assertThat(broker.stats().acked()).isZero();

        ConfigurableApplicationContext notification = startNotification();

        awaitNotifications(notification, 1);
        awaitAcked(1);
        assertThat(orderIds(notification)).containsExactly(orderId);
    }

    @Test
    void orderPlacedWhileNotificationIsDownArrivesExactlyOnceAfterRestart() throws Exception {
        ConfigurableApplicationContext orders = startOrders();
        ConfigurableApplicationContext first = startNotification();
        String before = accepted(postOrder(orders, "carol", "mug", 1));
        awaitNotifications(first, 1);
        // Wait for the broker to record the ACK, or closing now could legitimately redeliver this order.
        awaitAcked(1);
        assertThat(orderIds(first)).containsExactly(before);
        first.close();

        String missed = accepted(postOrder(orders, "dave", "lamp", 4));
        assertThat(broker.stats().acked()).isEqualTo(1);
        ConfigurableApplicationContext second = startNotification();

        awaitNotifications(second, 1);
        awaitAcked(2);
        Await.holds("only the missed order is listed and nothing is redelivered", SETTLE,
                () -> orderIds(second).equals(List.of(missed)) && broker.stats().redeliveries() == 0);
        assertThat(broker.stats().inFlight()).isZero();
        assertThat(broker.stats().ready()).isZero();
    }

    @Test
    void malformedEventIsAckedAndDroppedAndTheNextOrderStillArrives() throws Exception {
        ConfigurableApplicationContext orders = startOrders();
        ConfigurableApplicationContext notification = startNotification();

        assertThat(rawPublish("orders", "not-json")).isEqualTo("OK 0");
        // Acked, not left for redelivery: the listener returned normally for the bad payload.
        awaitAcked(1);
        assertThat(notifications(notification)).isEmpty();
        String orderId = accepted(postOrder(orders, "erin", "cup", 1));

        awaitNotifications(notification, 1);
        awaitAcked(2);
        assertThat(orderIds(notification)).containsExactly(orderId);
        assertThat(broker.stats().redeliveries()).isZero();
    }

    @Test
    void brokerDownGives503AndOrdersReconnectsWhenItReturns() throws Exception {
        ConfigurableApplicationContext orders = startOrders();
        // Connect first, so the outage hits an established connection that then has to be replaced.
        accepted(postOrder(orders, "frank", "desk", 1));
        int port = broker.port();
        broker.close();

        HttpResponse<String> down = postOrder(orders, "grace", "chair", 1);

        assertThat(down.statusCode()).isEqualTo(503);
        assertThat(json.readTree(down.body()))
                .isEqualTo(json.readTree("{\"error\":\"message broker unavailable, order not accepted\"}"));

        broker = E2eBroker.start(port);
        HttpResponse<String> recovered = postOrder(orders, "heidi", "shelf", 1);

        assertThat(recovered.statusCode()).isEqualTo(202);
        assertThat(broker.stats().published()).isEqualTo(1);
    }

    // --- applications ---------------------------------------------------------------------------------

    private ConfigurableApplicationContext startOrders() throws IOException {
        return start(OrdersApplication.class, "demo-orders");
    }

    private ConfigurableApplicationContext startNotification() throws IOException {
        return start(NotificationApplication.class, "demo-notification");
    }

    private ConfigurableApplicationContext start(Class<?> application, String name) throws IOException {
        // Command-line arguments, because they override application.yml (builder properties would not).
        ConfigurableApplicationContext context = new SpringApplicationBuilder(application).run(
                "--spring.config.location=" + ownApplicationYml(application),
                "--server.port=0",
                "--miniq.host=127.0.0.1",
                "--miniq.port=" + broker.port());
        apps.add(context);
        // Proves the app read its own application.yml. (The log prefix cannot: Logback keeps the first name.)
        assertThat(context.getEnvironment().getProperty("spring.application.name")).isEqualTo(name);
        return context;
    }

    /**
     * Both demo jars have an {@code application.yml} at their root, and on one classpath Spring Boot would
     * load only the first for both apps. This returns the one packaged with {@code application}.
     */
    private static String ownApplicationYml(Class<?> application) throws IOException {
        String codeSource = application.getProtectionDomain().getCodeSource().getLocation().toString();
        List<URL> matches = Collections.list(application.getClassLoader().getResources("application.yml"))
                .stream().filter(url -> url.toString().contains(codeSource)).toList();
        assertThat(matches).as("application.yml next to %s", application.getName()).hasSize(1);
        return matches.getFirst().toString();
    }

    private static String baseUrl(ConfigurableApplicationContext app) {
        return "http://127.0.0.1:" + app.getEnvironment().getRequiredProperty("local.server.port");
    }

    // --- HTTP and broker --------------------------------------------------------------------------------

    private HttpResponse<String> postOrder(ConfigurableApplicationContext orders, String customer, String item,
                                           int quantity) throws IOException, InterruptedException {
        String body = json.writeValueAsString(
                json.createObjectNode().put("customer", customer).put("item", item).put("quantity", quantity));
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl(orders) + "/orders"))
                .timeout(DEADLINE)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private String accepted(HttpResponse<String> response) {
        assertThat(response.statusCode()).as(response.body()).isEqualTo(202);
        return json.readTree(response.body()).get("orderId").asString();
    }

    private List<JsonNode> notifications(ConfigurableApplicationContext notification) {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl(notification) + "/notifications"))
                .timeout(DEADLINE)
                .build();
        try {
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            List<JsonNode> result = new ArrayList<>();
            json.readTree(response.body()).forEach(result::add);
            return result;
        } catch (IOException failure) {
            throw new AssertionError("GET /notifications failed", failure);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted during GET /notifications", interrupted);
        }
    }

    private List<String> orderIds(ConfigurableApplicationContext notification) {
        return notifications(notification).stream().map(n -> n.get("orderId").asString()).toList();
    }

    private void awaitNotifications(ConfigurableApplicationContext notification, int count) {
        Await.until(count + " notification(s)", DEADLINE, () -> notifications(notification).size() >= count);
    }

    private void awaitAcked(long count) {
        Await.until("the broker to record " + count + " ack(s)", DEADLINE, () -> broker.stats().acked() >= count);
    }

    /** One {@code PUBLISH <topic> <payload>} line over a plain socket (docs/PROTOCOL.md); returns the reply. */
    private String rawPublish(String topic, String payload) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", broker.port()), 5_000);
            socket.setSoTimeout(5_000);
            socket.getOutputStream().write(("PUBLISH " + topic + " " + payload + "\n")
                    .getBytes(StandardCharsets.UTF_8));
            socket.getOutputStream().flush();
            return new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))
                    .readLine();
        }
    }
}
