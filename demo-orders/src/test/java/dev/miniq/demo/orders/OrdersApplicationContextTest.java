package dev.miniq.demo.orders;

import dev.miniq.spring.MiniQTemplate;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts the real application context (no web server, no broker) so wiring errors fail the build.
 * MiniQTemplate connects on the first send, so no broker is needed. Plain JUnit rather than
 * SpringExtension because of the root pom's junit-bom 5.12.2.
 */
class OrdersApplicationContextTest {
    @Test
    void contextStartsWithoutABroker() {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(OrdersApplication.class)
                .web(WebApplicationType.NONE)
                .run("--miniq.host=127.0.0.1", "--miniq.port=1")) {
            assertThat(context.getBean(OrderController.class)).isNotNull();
            assertThat(context.getBean(MiniQTemplate.class)).isNotNull();
        }
    }
}
