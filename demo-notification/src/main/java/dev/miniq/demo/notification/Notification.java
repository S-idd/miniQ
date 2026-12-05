package dev.miniq.demo.notification;

import java.time.Instant;
import java.util.UUID;

/**
 * One notification produced from an {@link OrderCreated} event. {@code message} is the logged line, except that
 * the log copy has control characters replaced.
 */
public record Notification(UUID orderId, String customer, String item, int quantity, Instant createdAt,
                           Instant receivedAt, String message) {

    static Notification from(OrderCreated event, Instant receivedAt) {
        String message = "NOTIFY customer=" + event.customer() + ": order " + event.orderId() + " for "
                + event.quantity() + " x " + event.item() + " received";
        return new Notification(event.orderId(), event.customer(), event.item(), event.quantity(),
                event.createdAt(), receivedAt, message);
    }
}
