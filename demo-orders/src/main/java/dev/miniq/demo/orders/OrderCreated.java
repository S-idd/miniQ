package dev.miniq.demo.orders;

import java.time.Instant;
import java.util.UUID;

/**
 * Event published to the {@code orders} topic. A copy of this record lives in demo-notification;
 * keep the two in sync (there is deliberately no shared module yet).
 */
public record OrderCreated(UUID orderId, String customer, String item, int quantity, Instant createdAt) {
}
