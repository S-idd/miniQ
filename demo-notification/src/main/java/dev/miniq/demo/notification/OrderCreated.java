package dev.miniq.demo.notification;

import java.time.Instant;
import java.util.UUID;

/**
 * Event read from the {@code orders} topic. A copy of the record in demo-orders; keep the two in sync
 * (there is deliberately no shared module yet).
 */
public record OrderCreated(UUID orderId, String customer, String item, int quantity, Instant createdAt) {
}
