package dev.miniq.demo.notification;

import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts the real application context (no web server, no broker) so wiring errors and an invalid
 * {@code @MiniQListener} signature fail the build. The listener connects in the background, so a
 * missing broker does not block startup; closing the context stops it. Plain JUnit rather than
 * SpringExtension because of the root pom's junit-bom 5.12.2.
 */
class NotificationApplicationContextTest {
    @Test
    void contextStartsWithoutABrokerAndWiresTheListener() {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(NotificationApplication.class)
                .web(WebApplicationType.NONE)
                .run("--miniq.host=127.0.0.1", "--miniq.port=1")) {
            assertThat(context.getBean(OrderEventsListener.class)).isNotNull();
            assertThat(context.getBean(NotificationController.class).recent()).isEmpty();
        }
    }
}
