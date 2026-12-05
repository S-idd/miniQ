package dev.miniq.demo.orders;

import dev.miniq.client.MiniQException;
import dev.miniq.spring.MiniQTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@RestController
public class OrderController {
    static final String TOPIC = "orders";
    /** Longest accepted customer or item, in characters (code points) after stripping. */
    static final int MAX_FIELD_LENGTH = 100;
    private static final Logger log = LoggerFactory.getLogger(OrderController.class);

    private final MiniQTemplate miniQ;
    private final JsonMapper json;

    public OrderController(MiniQTemplate miniQ, JsonMapper json) {
        this.miniQ = miniQ;
        this.json = json;
    }

    /** Request body. {@code quantity} is boxed so a missing value is rejected rather than read as 0. */
    public record CreateOrderRequest(String customer, String item, Integer quantity) {
    }

    @PostMapping("/orders")
    public ResponseEntity<Map<String, Object>> create(@RequestBody CreateOrderRequest request) {
        String problem = validate(request);
        if (problem != null) {
            return ResponseEntity.badRequest().body(Map.of("error", problem));
        }
        OrderCreated event = new OrderCreated(UUID.randomUUID(), request.customer().strip(),
                request.item().strip(), request.quantity(), Instant.now(Clock.systemUTC()));
        // Compact JSON: Jackson escapes any newline inside a string, so the payload is one line.
        String payload = json.writeValueAsString(event);
        try {
            long offset = miniQ.send(TOPIC, payload);
            log.info("Published order {} to topic {} at offset {}", event.orderId(), TOPIC, offset);
        } catch (MiniQException failure) {
            // No retry: the broker may already have stored the event (see MiniQTemplate#send).
            log.warn("Could not publish order {}: {}", event.orderId(), failure.getMessage());
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "message broker unavailable, order not accepted"));
        }
        return ResponseEntity.accepted().body(Map.of("orderId", event.orderId()));
    }

    static String validate(CreateOrderRequest request) {
        if (request == null) return "request body is required";
        if (request.customer() == null || request.customer().isBlank()) return "customer must not be blank";
        if (request.item() == null || request.item().isBlank()) return "item must not be blank";
        // Checked here so an over-long value is a 400, not a broker line-limit failure reported as 503.
        if (tooLong(request.customer())) return "customer must be at most " + MAX_FIELD_LENGTH + " characters";
        if (tooLong(request.item())) return "item must be at most " + MAX_FIELD_LENGTH + " characters";
        if (request.quantity() == null || request.quantity() < 1) return "quantity must be at least 1";
        return null;
    }

    private static boolean tooLong(String value) {
        String stripped = value.strip();
        return stripped.codePointCount(0, stripped.length()) > MAX_FIELD_LENGTH;
    }
}
