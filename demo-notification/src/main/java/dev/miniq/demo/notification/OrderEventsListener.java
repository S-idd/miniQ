package dev.miniq.demo.notification;

import dev.miniq.spring.MiniQListener;
import org.springframework.stereotype.Component;

/** Subscribes to {@code orders}; the message is acknowledged when {@link #onOrder} returns. */
@Component
public class OrderEventsListener {
    private final NotificationService notifications;

    public OrderEventsListener(NotificationService notifications) {
        this.notifications = notifications;
    }

    @MiniQListener(topic = "orders")
    void onOrder(String payload) {
        notifications.handle(payload);
    }
}
