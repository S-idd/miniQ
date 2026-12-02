package dev.miniq.spring;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ConfigurableApplicationContext;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static dev.miniq.spring.ListenerTestSupport.listenerThreads;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code @Lazy} listener bean whose creation overlaps {@code context.close()}. Spring runs every
 * {@code destroy()} first and only then waits for the creation in progress, so the listener is registered
 * after the processor's {@code destroy()} ran. Its container must never start: the supervisor is a
 * non-daemon thread and would keep the JVM alive after the context closed.
 */
class MiniQListenerCloseRaceTest {
    private static final CountDownLatch IN_CONSTRUCTOR = new CountDownLatch(1);
    private static final CountDownLatch RELEASE = new CountDownLatch(1);

    static class BlockingLazyListener {
        BlockingLazyListener() {
            IN_CONSTRUCTOR.countDown();
            // Deliberate block, released by the test in a finally, or after 10 s at the latest.
            try {
                RELEASE.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        @MiniQListener(topic = "race") void on(String payload) { }
    }

    @Test
    void lazyListenerCreatedWhileTheContextClosesIsNeverStarted() throws Exception {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(MiniQAutoConfiguration.class))
                .withPropertyValues("miniq.host=127.0.0.1", "miniq.port=" + BrokerFixture.unusedPort(),
                        "miniq.listener.reconnect-initial-ms=50", "miniq.listener.reconnect-max-ms=50")
                .withBean(BlockingLazyListener.class, BlockingLazyListener::new, definition -> definition.setLazyInit(true))
                .run(assertable -> {
                    ConfigurableApplicationContext context =
                            assertable.getSourceApplicationContext(ConfigurableApplicationContext.class);
                    MiniQListenerAnnotationBeanPostProcessor processor =
                            context.getBean(MiniQListenerAnnotationBeanPostProcessor.class);
                    AtomicReference<Throwable> creatorFailure = new AtomicReference<>();
                    Thread creator = Thread.ofPlatform().daemon(true).name("lazy-creator").start(() -> {
                        try {
                            context.getBean(BlockingLazyListener.class);
                        } catch (Throwable failure) {
                            creatorFailure.set(failure);
                        }
                    });
                    AtomicReference<Thread> closer = new AtomicReference<>();
                    try {
                        assertThat(IN_CONSTRUCTOR.await(5, TimeUnit.SECONDS)).as("creator inside the constructor within 5 s").isTrue();
                        closer.set(Thread.ofPlatform().daemon(true).name("closer").start(context::close));
                        // The closer has run every destroy() and now waits (an untimed lock) for the creation.
                        Await.until("closer ran destroy() and waits for the creation in progress",
                                () -> closer.get().getState() == Thread.State.WAITING);
                    } finally {
                        RELEASE.countDown();
                    }
                    Await.until("creator finished", () -> !creator.isAlive());
                    Await.until("closer finished within 10 s", () -> !closer.get().isAlive(), Duration.ofSeconds(10));
                    try {
                        assertThat(creatorFailure.get()).as("the lazy bean itself is still created").isNull();
                        assertThat(processor.containers()).as("no container running after close")
                                .noneMatch(MiniQListenerContainer::isRunning);
                        assertThat(processor.containers()).as("no container registered or kept after destroy()")
                                .isEmpty();
                        assertThat(listenerThreads()).as("no supervisor thread after close").isEmpty();
                    } finally {
                        for (MiniQListenerContainer container : processor.containers()) container.stop();
                    }
                });
        assertThat(listenerThreads()).isEmpty();
    }
}
