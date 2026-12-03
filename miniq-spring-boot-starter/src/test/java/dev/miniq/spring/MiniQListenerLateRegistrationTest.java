package dev.miniq.spring;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.SmartLifecycle;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static dev.miniq.spring.ListenerTestSupport.holdsFor;
import static dev.miniq.spring.ListenerTestSupport.listenerThreads;
import static dev.miniq.spring.ListenerTestSupport.publish;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Containers registered after startup (while destroy() runs, while the context is stopped, inside another
 * lifecycle bean's start(), while the context is paused) and listeners across a context stop/start and
 * pause/restart.
 */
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

    /** A lifecycle bean in phase 0 that fetches the lazy listener in its own start(). */
    static class LazyFetcher implements SmartLifecycle, BeanFactoryAware {
        private BeanFactory beanFactory;
        volatile boolean running;
        volatile List<Boolean> containersRunningInStart = List.of();

        @Override
        public void setBeanFactory(BeanFactory beanFactory) {
            this.beanFactory = beanFactory;
        }

        @Override
        public void start() {
            beanFactory.getBean(LazyListener.class);
            containersRunningInStart = beanFactory.getBean(MiniQListenerAnnotationBeanPostProcessor.class)
                    .containers().stream().map(MiniQListenerContainer::isRunning).toList();
            running = true;
        }

        @Override public void stop() { running = false; }
        @Override public boolean isRunning() { return running; }
        @Override public int getPhase() { return 0; }
    }

    /**
     * The context's lifecycle processor collects its beans once, before any of them starts, so a container
     * created inside another lifecycle bean's start() is started only by the listener processor. That works
     * only because the processor runs in the lowest phase, before every other lifecycle bean.
     */
    @Test
    void lazyListenerFetchedByALifecycleBeanInItsOwnStartIsStartedThere() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port())
                    .withBean(LazyListener.class, LazyListener::new, definition -> definition.setLazyInit(true))
                    .withBean(LazyFetcher.class)
                    .run(assertable -> {
                        assertThat(assertable).hasNotFailed();
                        assertThat(assertable.getBean(LazyFetcher.class).containersRunningInStart)
                                .as("container started inside the phase-0 bean's start()").containsExactly(true);
                        MiniQListenerContainer container =
                                assertable.getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers().get(0);
                        Await.until("lazy container subscribed",
                                () -> container.state() == MiniQListenerContainer.State.SUBSCRIBED);
                        publish(broker.port(), "lazy", "from-lifecycle");
                        LazyListener bean = assertable.getBean(LazyListener.class);
                        Await.until("lazy listener received", () -> bean.payloads.contains("from-lifecycle"));
                    });
        }
        assertThat(listenerThreads()).as("container stopped with the context").isEmpty();
    }

    /**
     * A container's stop() is permanent, so a listener that was running when the context stopped stays
     * stopped after the context's start() or restart(): no new supervisor, no delivery.
     */
    @Test
    void aListenerRunningWhenTheContextStopsIsNotRestartedByStartOrRestart() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port()).withBean(LazyListener.class).run(assertable -> {
                ConfigurableApplicationContext context =
                        assertable.getSourceApplicationContext(ConfigurableApplicationContext.class);
                MiniQListenerContainer container =
                        context.getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers().get(0);
                Await.until("subscribed", () -> container.state() == MiniQListenerContainer.State.SUBSCRIBED);
                int before = MiniQListenerContainer.supervisorsCreated();

                context.stop();
                Await.until("supervisor ended after context.stop()", () -> listenerThreads().isEmpty());
                context.start();
                assertThat(context.isRunning()).as("context running again").isTrue();
                context.restart();

                publish(broker.port(), "lazy", "after-restart");
                LazyListener bean = context.getBean(LazyListener.class);
                holdsFor("stopped listener not restarted by start() or restart()",
                        () -> !container.isRunning() && listenerThreads().isEmpty()
                                && MiniQListenerContainer.supervisorsCreated() == before && bean.payloads.isEmpty(),
                        Duration.ofMillis(500));
            });
        }
        assertThat(listenerThreads()).isEmpty();
    }

    /**
     * Listeners are not pauseable: pause() and restart() leave a running listener running on the same
     * supervisor and connection, and it keeps receiving. Were the container pauseable, pause() would stop it
     * for good, because a container's stop() is permanent.
     */
    @Test
    void pauseAndRestartLeaveARunningListenerRunning() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port()).withBean(LazyListener.class).run(assertable -> {
                ConfigurableApplicationContext context =
                        assertable.getSourceApplicationContext(ConfigurableApplicationContext.class);
                MiniQListenerContainer container =
                        context.getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers().get(0);
                Await.until("subscribed", () -> container.state() == MiniQListenerContainer.State.SUBSCRIBED);
                Thread supervisor = container.supervisorThread();
                long generation = container.currentGeneration();
                int before = MiniQListenerContainer.supervisorsCreated();

                context.pause();
                assertThat(container.isRunning()).as("listener still running after pause()").isTrue();
                publish(broker.port(), "lazy", "while-paused");
                LazyListener bean = context.getBean(LazyListener.class);
                Await.until("delivered while paused", () -> bean.payloads.contains("while-paused"));

                context.restart();
                publish(broker.port(), "lazy", "after-restart");
                Await.until("delivered after restart()", () -> bean.payloads.contains("after-restart"));
                assertThat(bean.payloads).containsExactly("while-paused", "after-restart");
                assertThat(container.isRunning()).as("listener running after restart()").isTrue();
                assertThat(container.supervisorThread()).as("same supervisor thread").isSameAs(supervisor);
                assertThat(supervisor.isAlive()).as("supervisor alive").isTrue();
                assertThat(container.currentGeneration()).as("same connection, no reconnect").isEqualTo(generation);
                assertThat(MiniQListenerContainer.supervisorsCreated()).as("no new supervisor").isEqualTo(before);
            });
        }
        assertThat(listenerThreads()).as("container stopped with the context").isEmpty();
    }

    /** The processor is not pauseable either, so a lazy listener fetched while the context is paused starts at once. */
    @Test
    void lazyListenerFetchedWhileTheContextIsPausedStartsAtOnce() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port())
                    .withBean(LazyListener.class, LazyListener::new, definition -> definition.setLazyInit(true))
                    .run(assertable -> {
                        ConfigurableApplicationContext context =
                                assertable.getSourceApplicationContext(ConfigurableApplicationContext.class);
                        context.pause();
                        LazyListener bean = context.getBean(LazyListener.class);
                        MiniQListenerContainer container =
                                context.getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers().get(0);
                        assertThat(container.isRunning()).as("started on registration while paused").isTrue();
                        Await.until("lazy container subscribed while paused",
                                () -> container.state() == MiniQListenerContainer.State.SUBSCRIBED);
                        publish(broker.port(), "lazy", "fetched-while-paused");
                        Await.until("lazy listener received while paused",
                                () -> bean.payloads.contains("fetched-while-paused"));
                    });
        }
        assertThat(listenerThreads()).as("container stopped with the context").isEmpty();
    }

    /** After pause() and restart() the processor is running, so a lazy listener fetched then starts at once. */
    @Test
    void lazyListenerFetchedAfterPauseAndRestartStartsAtOnce() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port())
                    .withBean(LazyListener.class, LazyListener::new, definition -> definition.setLazyInit(true))
                    .run(assertable -> {
                        ConfigurableApplicationContext context =
                                assertable.getSourceApplicationContext(ConfigurableApplicationContext.class);
                        context.pause();
                        context.restart();
                        LazyListener bean = context.getBean(LazyListener.class);
                        MiniQListenerContainer container =
                                context.getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers().get(0);
                        assertThat(container.isRunning()).as("started on registration after restart()").isTrue();
                        Await.until("lazy container subscribed after restart()",
                                () -> container.state() == MiniQListenerContainer.State.SUBSCRIBED);
                        publish(broker.port(), "lazy", "fetched-after-restart");
                        Await.until("lazy listener received after restart()",
                                () -> bean.payloads.contains("fetched-after-restart"));
                    });
        }
        assertThat(listenerThreads()).as("container stopped with the context").isEmpty();
    }
}
