package dev.miniq.demo.notification;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class NotificationServiceTest {
    private static final Instant NOW = Instant.parse("2026-12-04T10:00:00Z");
    private final JsonMapper json = JsonMapper.builder().build();
    private final NotificationService service =
            new NotificationService(json, Clock.fixed(NOW, ZoneOffset.UTC));

    private static String payload(UUID id, String customer, String item, int quantity) {
        return "{\"orderId\":\"" + id + "\",\"customer\":\"" + customer + "\",\"item\":\"" + item
                + "\",\"quantity\":" + quantity + ",\"createdAt\":\"2026-12-04T09:59:59Z\"}";
    }

    @Test
    void validPayloadBecomesANotificationWithTheExpectedLine() {
        UUID id = UUID.fromString("11111111-2222-3333-4444-555555555555");

        Notification n = service.handle(payload(id, "alice", "book", 2)).orElseThrow();

        assertThat(n.message())
                .isEqualTo("NOTIFY customer=alice: order 11111111-2222-3333-4444-555555555555 for 2 x book received");
        assertThat(n.orderId()).isEqualTo(id);
        assertThat(n.quantity()).isEqualTo(2);
        assertThat(n.createdAt()).isEqualTo(Instant.parse("2026-12-04T09:59:59Z"));
        assertThat(n.receivedAt()).isEqualTo(NOW);
        assertThat(service.recent()).containsExactly(n);
    }

    @Test
    void controlCharactersAreReplacedInTheLogLineButNotInTheStoredNotification() {
        String customer = "eve\r\nNOTIFY customer=mallory\u001b[2J";
        String item = "pen\tink\u0085\u2028\u2029end";
        UUID id = UUID.fromString("11111111-2222-3333-4444-555555555555");
        Logger logger = (Logger) LoggerFactory.getLogger(NotificationService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        Notification n;
        try {
            n = service.handle(json.writeValueAsString(new OrderCreated(id, customer, item, 1, NOW)))
                    .orElseThrow();
        } finally {
            logger.detachAppender(appender);
        }

        assertThat(appender.list).extracting(ILoggingEvent::getFormattedMessage).containsExactly(
                "NOTIFY customer=eve__NOTIFY customer=mallory_[2J: order " + id + " for 1 x pen_ink___end received");
        assertThat(n.customer()).isEqualTo(customer);
        assertThat(n.item()).isEqualTo(item);
        assertThat(n.message()).contains(customer, item);
        assertThat(service.recent()).containsExactly(n);
    }

    @Test
    void payloadWrittenByTheOrdersRecordShapeRoundTrips() {
        OrderCreated event = new OrderCreated(UUID.randomUUID(), "bob", "pen", 3, NOW);

        Notification n = service.handle(json.writeValueAsString(event)).orElseThrow();

        assertThat(n.orderId()).isEqualTo(event.orderId());
        assertThat(n.createdAt()).isEqualTo(NOW);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {
            "",
            "not json",
            "{\"orderId\":",
            "[1,2,3]",
            "null",
            "{}",
            "{\"orderId\":\"not-a-uuid\",\"customer\":\"a\",\"item\":\"b\",\"quantity\":1}",
            "{\"customer\":\"a\",\"item\":\"b\",\"quantity\":1}",
            "{\"orderId\":\"11111111-2222-3333-4444-555555555555\",\"customer\":\" \",\"item\":\"b\",\"quantity\":1}",
            "{\"orderId\":\"11111111-2222-3333-4444-555555555555\",\"customer\":\"a\",\"quantity\":1}",
            "{\"orderId\":\"11111111-2222-3333-4444-555555555555\",\"customer\":\"a\",\"item\":\"b\",\"quantity\":0}",
            "{\"orderId\":\"11111111-2222-3333-4444-555555555555\",\"customer\":\"a\",\"item\":\"b\",\"quantity\":\"x\"}"
    })
    void malformedPayloadIsIgnoredWithoutThrowing(String payload) {
        assertThat(service.handle(payload)).isEmpty();
        assertThat(service.recent()).isEmpty();
    }

    @Test
    void malformedPayloadDoesNotStopLaterMessages() {
        assertThat(service.handle("garbage")).isEmpty();
        assertThat(service.handle(payload(UUID.randomUUID(), "carol", "mug", 1))).isPresent();
        assertThat(service.recent()).hasSize(1);
    }

    @Test
    void listenerMethodReturnsNormallyForMalformedPayloadSoItIsAcked() {
        OrderEventsListener listener = new OrderEventsListener(service);
        listener.onOrder("{broken");
        listener.onOrder(payload(UUID.randomUUID(), "dave", "lamp", 4));
        assertThat(service.recent()).hasSize(1);
    }

    @Test
    void redeliveredEventIsNotNotifiedTwice() {
        String p = payload(UUID.randomUUID(), "erin", "cup", 1);
        assertThat(service.handle(p)).isPresent();
        assertThat(service.handle(p)).isEmpty();
        assertThat(service.recent()).hasSize(1);
    }

    @Test
    void keepsOnlyTheLast50OldestFirst() {
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            UUID id = UUID.randomUUID();
            ids.add(id);
            service.handle(payload(id, "c" + i, "item", 1));
        }
        assertThat(service.recent()).extracting(Notification::orderId).containsExactlyElementsOf(ids.subList(10, 60));
    }

    @Test
    void concurrentHandleAndReadKeepTheBufferBoundedAndLoseNothingRecent() throws Exception {
        int threads = 8;
        int perThread = 200;
        ExecutorService pool = Executors.newFixedThreadPool(threads + 1);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> writers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                writers.add(pool.submit(() -> {
                    start.await();
                    for (int i = 0; i < perThread; i++) {
                        service.handle(payload(UUID.randomUUID(), "c", "i", 1));
                    }
                    return null;
                }));
            }
            Future<?> reader = pool.submit(() -> {
                start.await();
                for (int i = 0; i < 500; i++) {
                    assertThat(service.recent().size()).isLessThanOrEqualTo(NotificationService.CAPACITY);
                }
                return null;
            });
            start.countDown();
            for (Future<?> w : writers) w.get(30, TimeUnit.SECONDS);
            reader.get(30, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
            assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(service.recent()).hasSize(NotificationService.CAPACITY)
                .extracting(Notification::orderId).doesNotHaveDuplicates();
    }
}
