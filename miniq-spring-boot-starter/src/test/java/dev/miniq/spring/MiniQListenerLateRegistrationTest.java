package dev.miniq.spring;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ConfigurableApplicationContext;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static dev.miniq.spring.ListenerTestSupport.holdsFor;
import static dev.miniq.spring.ListenerTestSupport.listenerThreads;
import static dev.miniq.spring.ListenerTestSupport.publish;
import static org.assertj.core.api.Assertions.assertThat;

/** Containers registered after startup: while destroy() runs, and while the context is stopped. */
class MiniQListenerLateRegistrationTest {
    private static ApplicationContextRunner runner(int port) {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(MiniQAutoConfiguration.class))
                .withPropertyValues("miniq.host=127.0.0.1", "miniq.port=" + port, "miniq.reply-timeout-ms=2000",
                        "miniq.listener.reconnect-initial-ms=10", "miniq.listener.reconnect-max-ms=50");
    }

    static class LazyListener {
        final List<String> payloads = new CopyOnWriteArrayList<>();
        @MiniQListener(topic = "lazy") void on(String payload) { payloads.add(payload); }
    }

    /**
     * destroy() starts exactly between register()'s destroyed check and its add-and-start. destroy() must
     * wait for the monitor and then stop the container; with a gap between check and start it would finish
     * first, never see the container, and leave it running.
     */
    @Test
    void destroyRacingARegistrationNeverLeavesARunningContainer() throws Exception {
        runner(BrokerFixture.unusedPort())
                .withBean(LazyListener.class, LazyListener::new, definition -> definition.setLazyInit(true))
                .run(assertable -> {
                    ConfigurableApplicationContext context =
                            assertable.getSourceApplicationContext(ConfigurableApplicationContext.class);
                    MiniQListenerAnnotationBeanPostProcessor processor =
                            context.getBean(MiniQListenerAnnotationBeanPostProcessor.class);
                    AtomicReference<Thread> destroyer = new AtomicReference<>();
                    processor.afterDestroyedCheck = () -> {
                        Thread thread = Thread.ofPlatform().daemon(true).name("destroyer").start(processor::destroy);
                        destroyer.set(thread);
                        // Bounded: destroy() either blocks on the monitor (the fix) or runs to completion.
                        Await.until("destroy() blocked on the monitor or finished",
                                () -> thread.getState() == Thread.State.BLOCKED || !thread.isAlive());
                    };
                    try {
                        context.getBean(LazyListener.class);
                    } finally {
                        processor.afterDestroyedCheck = () -> { };
                    }
                    try {
                        assertThat(destroyer.get()).as("the hook ran inside register()").isNotNull();
                        Await.until("destroy() finished within 10 s", () -> !destroyer.get().isAlive(), Duration.ofSeconds(10));
                        assertThat(processor.containers()).as("the container was registered").hasSize(1);
                        assertThat(processor.containers().get(0).state())
                                .as("destroy() waited for the registration and then stopped the container")
                                .isEqualTo(MiniQListenerContainer.State.STOPPED);
                        Await.until("no supervisor thread after destroy()", () -> listenerThreads().isEmpty());
                        assertThat(processor.containers()).as("no container running after destroy()")
                                .noneMatch(MiniQListenerContainer::isRunning);
                    } finally {
                        for (MiniQListenerContainer container : processor.containers()) container.stop();
                    }
                });
        assertThat(listenerThreads()).isEmpty();
    }

    @Test
    void lazyListenerFetchedWhileTheContextIsStoppedStartsOnlyWhenTheContextStartsAgain() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port())
                    .withBean(LazyListener.class, LazyListener::new, definition -> definition.setLazyInit(true))
                    .run(assertable -> {
                        ConfigurableApplicationContext context =
                                assertable.getSourceApplicationContext(ConfigurableApplicationContext.class);
                        context.stop();
                        LazyListener bean = context.getBean(LazyListener.class);
                        List<MiniQListenerContainer> containers =
                                context.getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers();
                        assertThat(containers).as("the container is registered").hasSize(1);
                        MiniQListenerContainer container = containers.get(0);
                        holdsFor("container stays stopped while the context is stopped",
                                () -> !container.isRunning() && listenerThreads().isEmpty(), Duration.ofMillis(300));

                        context.start();
                        Await.until("container started by the context's start() and subscribed",
                                () -> container.isRunning() && container.state() == MiniQListenerContainer.State.SUBSCRIBED);
                        publish(broker.port(), "lazy", "after-restart");
                        Await.until("lazy listener received", () -> bean.payloads.contains("after-restart"));
                        assertThat(bean.payloads).containsExactly("after-restart");
                    });
        }
        assertThat(listenerThreads()).as("container stopped with the context").isEmpty();
    }
}
