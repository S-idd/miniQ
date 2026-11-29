package dev.miniq.spring;

import com.sun.management.UnixOperatingSystemMXBean;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class MiniQListenerLeakTest {
    private static final int ITERATIONS = 100;
    private static final int WARMUP = 5;
    private static final long ALLOWED_GROWTH = 40;

    static class OneListener {
        @MiniQListener(topic = "leak") void handle(String payload) { }
    }

    @Test
    void openingAndClosingListenerContextsLeaksNoDescriptorsOrThreads() throws Exception {
        OperatingSystemMXBean os = ManagementFactory.getOperatingSystemMXBean();
        assumeTrue(os instanceof UnixOperatingSystemMXBean, "open descriptor count unavailable on this JVM/OS");
        UnixOperatingSystemMXBean unix = (UnixOperatingSystemMXBean) os;

        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            ApplicationContextRunner runner = new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(MiniQAutoConfiguration.class))
                    .withPropertyValues("miniq.host=127.0.0.1", "miniq.port=" + broker.port())
                    .withBean("one", OneListener.class);
            for (int i = 0; i < WARMUP; i++) subscribeOnce(runner);
            long baseline = unix.getOpenFileDescriptorCount();
            long max = baseline;
            for (int i = 0; i < ITERATIONS; i++) {
                subscribeOnce(runner);
                max = Math.max(max, unix.getOpenFileDescriptorCount());
                assertThat(ListenerTestSupport.listenerThreads()).as("listener threads after context " + i).isEmpty();
            }
            System.out.printf("listener descriptor baseline=%d max=%d growth=%d over %d contexts%n",
                    baseline, max, max - baseline, ITERATIONS);
            assertThat(max - baseline).as("max open descriptors above baseline").isLessThan(ALLOWED_GROWTH);
        }
    }

    private static void subscribeOnce(ApplicationContextRunner runner) {
        runner.run(context -> Await.until("listener subscribed", () -> context
                .getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers().getFirst().state()
                == MiniQListenerContainer.State.SUBSCRIBED));
    }
}
