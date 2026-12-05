package dev.miniq.demo.notification;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;

/**
 * Turns {@code orders} payloads into notifications and keeps the most recent {@value #CAPACITY}.
 *
 * <p>Called from the listener thread and read from HTTP threads, so the buffer is guarded by {@code this}.
 * Delivery is at-least-once: a redelivered event whose orderId is still in the buffer is ignored.
 */
@Service
public class NotificationService {
    static final int CAPACITY = 50;
    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final JsonMapper json;
    private final Clock clock;
    private final Deque<Notification> recent = new ArrayDeque<>(CAPACITY);

    @Autowired
    public NotificationService(JsonMapper json) {
        this(json, Clock.systemUTC());
    }

    NotificationService(JsonMapper json, Clock clock) {
        this.json = json;
        this.clock = clock;
    }

    /**
     * Handles one payload. Never throws for bad input: a malformed payload is logged as a warning and
     * returns empty, so the listener returns normally, the message is acknowledged and not redelivered.
     */
    public Optional<Notification> handle(String payload) {
        OrderCreated event;
        try {
            event = json.readValue(payload, OrderCreated.class);
        } catch (JacksonException | IllegalArgumentException e) {
            log.warn("Ignoring malformed orders payload ({}): {}", e.getClass().getSimpleName(), abbreviate(payload));
            return Optional.empty();
        }
        String problem = problem(event);
        if (problem != null) {
            log.warn("Ignoring malformed orders payload ({}): {}", problem, abbreviate(payload));
            return Optional.empty();
        }
        Notification notification = Notification.from(event, clock.instant());
        synchronized (this) {
            if (recent.stream().anyMatch(n -> n.orderId().equals(event.orderId()))) {
                log.info("Duplicate delivery of order {} ignored", event.orderId());
                return Optional.empty();
            }
            if (recent.size() == CAPACITY) recent.removeFirst();
            recent.addLast(notification);
        }
        log.info(singleLine(notification.message()));
        return Optional.of(notification);
    }

    /** The most recent notifications, oldest first. */
    public synchronized List<Notification> recent() {
        return new ArrayList<>(recent);
    }

    private static String problem(OrderCreated event) {
        if (event == null) return "empty event";
        if (event.orderId() == null) return "missing orderId";
        if (event.customer() == null || event.customer().isBlank()) return "missing customer";
        if (event.item() == null || event.item().isBlank()) return "missing item";
        if (event.quantity() < 1) return "quantity below 1";
        return null;
    }

    /**
     * Replaces control characters and Unicode line/paragraph separators with {@code _}, so customer or item
     * text cannot start a forged log line. Only the logged copy changes, never the stored notification.
     */
    private static String singleLine(String text) {
        return text.replaceAll("[\\p{Cc}\\p{Zl}\\p{Zp}]", "_");
    }

    private static String abbreviate(String payload) {
        if (payload == null) return "null";
        return payload.length() <= 200 ? payload : payload.substring(0, 200) + "...";
    }
}
