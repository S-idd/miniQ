package dev.miniq.demo.notification;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
public class NotificationController {
    private final NotificationService notifications;

    public NotificationController(NotificationService notifications) {
        this.notifications = notifications;
    }

    /** The last 50 notifications, oldest first. */
    @GetMapping("/notifications")
    public List<Notification> recent() {
        return notifications.recent();
    }
}
