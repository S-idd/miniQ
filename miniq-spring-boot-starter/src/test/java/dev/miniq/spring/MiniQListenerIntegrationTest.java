package dev.miniq.spring;

import dev.miniq.client.Message;
import dev.miniq.core.BrokerStats.TopicStats;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.aop.framework.Advised;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static dev.miniq.spring.ListenerTestSupport.holdsFor;
import static dev.miniq.spring.ListenerTestSupport.listenerThreads;
import static dev.miniq.spring.ListenerTestSupport.publish;
import static org.assertj.core.api.Assertions.assertThat;

class MiniQListenerIntegrationTest {
    private static final Duration LONG = Duration.ofSeconds(10);

    private static ApplicationContextRunner runner(int port) {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(MiniQAutoConfiguration.class))
                .withPropertyValues("miniq.host=127.0.0.1", "miniq.port=" + port, "miniq.reply-timeout-ms=2000",
                        "miniq.listener.reconnect-initial-ms=10", "miniq.listener.reconnect-max-ms=50");
    }

    private static Collection<MiniQListenerContainer> containers(org.springframework.context.ApplicationContext context) {
        return context.getBeansOfType(MiniQListenerContainer.class).values();
    }

    private static void awaitSubscribed(org.springframework.context.ApplicationContext context, int expected) {
        Await.until(expected + " listener containers SUBSCRIBED", () -> {
            Collection<MiniQListenerContainer> all = containers(context);
            return all.size() == expected
                    && all.stream().allMatch(c -> c.state() == MiniQListenerContainer.State.SUBSCRIBED);
        });
    }

    private static TopicStats stats(BrokerFixture broker, String topic) {
        return broker.broker.stats().perTopic().get(topic);
    }

    // ---- listener beans ----

    static final class Recorder {
        final List<String> payloads = new CopyOnWriteArrayList<>();
        final List<Message> messages = new CopyOnWriteArrayList<>();
        final List<String> threads = new CopyOnWriteArrayList<>();
    }

    static class TextListener {
        final Recorder recorder = new Recorder();

        @MiniQListener(topic = "text")
        void onText(String payload) {
            recorder.threads.add(Thread.currentThread().getName());
            recorder.payloads.add(payload);
        }
    }

    static class MetaListener {
        final Recorder recorder = new Recorder();

        @MiniQListener(topic = "meta")
        public void onMessage(Message message) {
            recorder.threads.add(Thread.currentThread().getName());
            recorder.messages.add(message);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class PayloadConfig {
        @Bean TextListener textListener() { return new TextListener(); }
        @Bean MetaListener metaListener() { return new MetaListener(); }
    }

    @Test
    void stringAndMessageParametersReceiveExactValuesOnTheDispatcherThread() throws Exception {
        String[] payloads = {"hello world", "  leading and trailing  ", "ünïcødé 日本語 🚀 ✓", ""};
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port()).withUserConfiguration(PayloadConfig.class).run(context -> {
                assertThat(context).hasNotFailed();
                awaitSubscribed(context, 2);
                publish(broker.port(), "text", payloads);
                publish(broker.port(), "meta", "a", "b", "c");
                Recorder text = context.getBean(TextListener.class).recorder;
                Recorder meta = context.getBean(MetaListener.class).recorder;
                Await.until("4 text payloads", () -> text.payloads.size() >= 4);
                Await.until("3 meta messages", () -> meta.messages.size() >= 3);
                assertThat(text.payloads).containsExactly(payloads);
                assertThat(meta.messages).extracting(Message::topic).containsOnly("meta");
                assertThat(meta.messages).extracting(Message::offset).containsExactly(0L, 1L, 2L);
                assertThat(meta.messages).extracting(Message::deliveryCount).containsOnly(1);
                assertThat(meta.messages).extracting(Message::payload).containsExactly("a", "b", "c");
                List<String> threads = new ArrayList<>(text.threads);
                threads.addAll(meta.threads);
                assertThat(threads).allSatisfy(name -> assertThat(name)
                        .isEqualTo("miniq-client-dispatcher")
                        .doesNotStartWith(MiniQListenerContainer.THREAD_PREFIX));
            });
        }
    }

    static class AckingListener {
        final Recorder recorder = new Recorder();

        @MiniQListener(topic = "acked", ackTimeoutMs = 300)
        void on(Message message) { recorder.messages.add(message); }
    }

    @Test
    void returningNormallyAcksAndNothingIsRedeliveredAfterTheAckTimeout() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port()).withBean(AckingListener.class).run(context -> {
                awaitSubscribed(context, 1);
                publish(broker.port(), "acked", "1", "2", "3", "4", "5");
                Recorder recorder = context.getBean(AckingListener.class).recorder;
                Await.until("acked == 5, ready == 0, inFlight == 0", () -> {
                    TopicStats s = stats(broker, "acked");
                    return s != null && s.acked() == 5 && s.ready() == 0 && s.inFlight() == 0;
                });
                // Three full 300 ms ack timeouts: a missing ACK would be redelivered inside this window.
                holdsFor("no redelivery and exactly 5 handled", () -> stats(broker, "acked").redeliveries() == 0
                        && recorder.messages.size() == 5, Duration.ofMillis(1_000));
                assertThat(recorder.messages).extracting(Message::deliveryCount).containsOnly(1);
            });
        }
    }

    static class FlakyListener {
        final Recorder recorder = new Recorder();

        @MiniQListener(topic = "flaky", ackTimeoutMs = 300)
        void on(Message message) {
            recorder.messages.add(message);
            if (message.deliveryCount() == 1) throw new IllegalStateException("first attempt fails on purpose");
        }
    }

    @Test
    void throwingMeansNoAckAndRedeliveryWithAHigherDeliveryCount() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port()).withBean(FlakyListener.class).run(context -> {
                awaitSubscribed(context, 1);
                publish(broker.port(), "flaky", "x", "y", "z");
                Recorder recorder = context.getBean(FlakyListener.class).recorder;
                Await.until("all 3 acked after redelivery", () -> {
                    TopicStats s = stats(broker, "flaky");
                    return s != null && s.acked() == 3 && s.ready() == 0 && s.inFlight() == 0;
                }, LONG);
                for (long offset = 0; offset < 3; offset++) {
                    long o = offset;
                    assertThat(recorder.messages).filteredOn(m -> m.offset() == o)
                            .extracting(Message::deliveryCount).contains(1).anySatisfy(c -> assertThat(c).isGreaterThanOrEqualTo(2));
                }
                assertThat(stats(broker, "flaky").redeliveries()).isGreaterThanOrEqualTo(3);
            });
        }
    }

    static class SlowListener {
        final Recorder recorder = new Recorder();
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @MiniQListener(topic = "slow", ackTimeoutMs = 300)
        void on(Message message) throws InterruptedException {
            recorder.messages.add(message);
            entered.countDown();
            if (message.offset() == 0 && message.deliveryCount() == 1) {
                release.await(); // Deliberate block; released by the test in a finally, or by client close.
            }
        }
    }

    @Test
    void aListenerSlowerThanItsAckTimeoutSeesRedeliveryAndDelaysItsOwnLaterMessages() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            AtomicReference<SlowListener> bean = new AtomicReference<>();
            try {
                runner(broker.port()).withBean(SlowListener.class).run(context -> {
                    awaitSubscribed(context, 1);
                    bean.set(context.getBean(SlowListener.class));
                    Recorder recorder = bean.get().recorder;
                    publish(broker.port(), "slow", "first", "second");
                    assertThat(bean.get().entered.await(5, TimeUnit.SECONDS)).as("listener entered within 5 s").isTrue();
                    Await.until("broker redelivered offset 0 while the listener still works",
                            () -> stats(broker, "slow").redeliveries() >= 1);
                    assertThat(recorder.messages).as("one message at a time: nothing else handled while blocked")
                            .hasSize(1);
                    bean.get().release.countDown();
                    Await.until("both offsets acked", () -> stats(broker, "slow").acked() == 2, LONG);
                    assertThat(recorder.messages).filteredOn(m -> m.offset() == 0)
                            .extracting(Message::deliveryCount).contains(1).anySatisfy(c -> assertThat(c).isGreaterThanOrEqualTo(2));
                });
            } finally {
                if (bean.get() != null) bean.get().release.countDown();
            }
        }
    }

    static class AlphaListener {
        final Recorder recorder = new Recorder();
        @MiniQListener(topic = "alpha") void on(String payload) { recorder.payloads.add(payload); }
    }

    static class BetaListener {
        final Recorder recorder = new Recorder();
        @MiniQListener(topic = "beta") void on(String payload) { recorder.payloads.add(payload); }
    }

    @Test
    void twoListenersOnTwoTopicsUseExactlyTwoConnections() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0); CountingProxy proxy = new CountingProxy(broker.port())) {
            runner(proxy.port()).withBean(AlphaListener.class).withBean(BetaListener.class).run(context -> {
                awaitSubscribed(context, 2);
                publish(broker.port(), "alpha", "a1");
                publish(broker.port(), "beta", "b1");
                Await.until("alpha received", () -> context.getBean(AlphaListener.class).recorder.payloads.contains("a1"));
                Await.until("beta received", () -> context.getBean(BetaListener.class).recorder.payloads.contains("b1"));
                assertThat(proxy.accepted()).as("connections through the proxy").isEqualTo(2);
            });
        }
    }

    /** Two methods on one topic compete; each blocks on its first message until the other has one too. */
    static class SharedListeners {
        final Set<Long> first = ConcurrentHashMap.newKeySet();
        final Set<Long> second = ConcurrentHashMap.newKeySet();
        final CountDownLatch firstGotOne = new CountDownLatch(1);
        final CountDownLatch secondGotOne = new CountDownLatch(1);

        @MiniQListener(topic = "shared", ackTimeoutMs = 30_000)
        void one(Message message) throws InterruptedException {
            first.add(message.offset());
            firstGotOne.countDown();
            secondGotOne.await(5, TimeUnit.SECONDS); // Bounded: lets the other method receive its share.
        }

        @MiniQListener(topic = "shared", ackTimeoutMs = 30_000)
        void two(Message message) throws InterruptedException {
            second.add(message.offset());
            secondGotOne.countDown();
            firstGotOne.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void twoMethodsOnOneTopicBothReceive() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0); CountingProxy proxy = new CountingProxy(broker.port())) {
            runner(proxy.port()).withBean(SharedListeners.class).run(context -> {
                awaitSubscribed(context, 2);
                String[] payloads = new String[40];
                for (int i = 0; i < payloads.length; i++) payloads[i] = "m" + i;
                publish(broker.port(), "shared", payloads);
                SharedListeners bean = context.getBean(SharedListeners.class);
                Await.until("all 40 acked", () -> {
                    TopicStats s = stats(broker, "shared");
                    return s != null && s.acked() == 40;
                }, LONG);
                assertThat(bean.first).as("method one").isNotEmpty();
                assertThat(bean.second).as("method two").isNotEmpty();
                Set<Long> union = ConcurrentHashMap.newKeySet();
                union.addAll(bean.first);
                union.addAll(bean.second);
                assertThat(union).hasSize(40);
                assertThat(proxy.accepted()).isEqualTo(2);
            });
        }
    }

    static class BacklogListener {
        final Recorder recorder = new Recorder();
        @MiniQListener(topic = "backlog") void on(String payload) { recorder.payloads.add(payload); }
    }

    @Test
    void contextStartsWithNoBrokerAndLaterReceivesTheBacklog() throws Exception {
        int port = BrokerFixture.unusedPort();
        // A 2 s fixed delay keeps the listener in backoff while the backlog is published.
        runner(port).withPropertyValues("miniq.listener.reconnect-initial-ms=2000",
                        "miniq.listener.reconnect-max-ms=2000")
                .withBean(BacklogListener.class).run(context -> {
                    assertThat(context).hasNotFailed();
                    MiniQListenerContainer container = containers(context).iterator().next();
                    Await.until("first attempt failed, in backoff",
                            () -> container.state() == MiniQListenerContainer.State.BACKOFF);
                    try (BrokerFixture broker = BrokerFixture.inMemory(port)) {
                        publish(port, "backlog", "b0", "b1", "b2");
                        assertThat(container.connectAttempts.get()).as("published before the listener connected").isEqualTo(1);
                        Recorder recorder = context.getBean(BacklogListener.class).recorder;
                        Await.until("backlog received", () -> recorder.payloads.size() >= 3, LONG);
                        assertThat(recorder.payloads).containsExactly("b0", "b1", "b2");
                    }
                });
    }

    static class RestartListener {
        final Set<String> seen = ConcurrentHashMap.newKeySet();
        @MiniQListener(topic = "restart", ackTimeoutMs = 300) void on(String payload) { seen.add(payload); }
    }

    @Test
    void brokerRestartReconnectsWithBackoffAndEveryMessageArrives(@TempDir Path data) throws Exception {
        int port = BrokerFixture.unusedPort();
        BrokerFixture first = BrokerFixture.persistent(data, port);
        try (CountingProxy proxy = new CountingProxy(port)) {
            runner(proxy.port()).withPropertyValues("miniq.listener.reconnect-initial-ms=20",
                    "miniq.listener.reconnect-max-ms=200").withBean(RestartListener.class).run(context -> {
                awaitSubscribed(context, 1);
                RestartListener listener = context.getBean(RestartListener.class);
                List<String> expected = new ArrayList<>();
                for (int i = 0; i < 40; i++) expected.add("m" + i);
                publish(port, "restart", expected.subList(0, 20).toArray(String[]::new));
                Await.until("some messages flowed before the crash", () -> listener.seen.size() >= 5);
                first.close();
                Await.until("two failed reconnects while the broker is down", () -> proxy.accepted() >= 3);
                try (BrokerFixture second = BrokerFixture.persistent(data, port)) {
                    publish(port, "restart", expected.subList(20, 40).toArray(String[]::new));
                    Await.until("every published message received at least once",
                            () -> listener.seen.containsAll(expected), LONG);
                    awaitSubscribed(context, 1);
                    assertThat(proxy.accepted()).as("bounded connect attempts across the restart").isLessThanOrEqualTo(15);
                }
            });
        } finally {
            first.close();
        }
    }

    static class IdleListener {
        @MiniQListener(topic = "idle") void on(String payload) { }
    }

    @Test
    void contextCloseClosesTheClientEndsTheSupervisorAndNeverReconnects() throws Exception {
        int deadPort = BrokerFixture.unusedPort();
        try (BrokerFixture broker = BrokerFixture.inMemory(0); CountingProxy proxy = new CountingProxy(broker.port())) {
            runner(proxy.port()).withBean(IdleListener.class).run(context -> {
                awaitSubscribed(context, 1);
                assertThat(proxy.open()).isEqualTo(1);
            });
            assertThat(listenerThreads()).as("miniq-listener threads after close").isEmpty();
            Await.until("client connection closed", () -> proxy.open() == 0);
            assertThat(proxy.accepted()).isEqualTo(1);
        }
        // Broker down while the context closes; it comes up afterwards and must see no connection.
        try (CountingProxy proxy = new CountingProxy(deadPort)) {
            runner(proxy.port()).withBean(IdleListener.class).run(context ->
                    Await.until("listener retrying", () -> proxy.accepted() >= 2));
            assertThat(listenerThreads()).isEmpty();
            int attempts = proxy.accepted();
            try (BrokerFixture late = BrokerFixture.inMemory(deadPort)) {
                holdsFor("no reconnect after close", () -> proxy.accepted() == attempts, Duration.ofMillis(500));
            }
        }
    }

    static class BlockingListener {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @MiniQListener(topic = "blocking")
        void on(String payload) throws InterruptedException {
            entered.countDown();
            release.await(); // Deliberate block; the test releases it in a finally, and client close interrupts it.
        }
    }

    @Test
    void closingTheContextWhileAListenerBlocksDoesNotWaitForTheListener() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            AtomicReference<BlockingListener> bean = new AtomicReference<>();
            try {
                runner(broker.port()).withBean(BlockingListener.class).run(context -> {
                    awaitSubscribed(context, 1);
                    bean.set(context.getBean(BlockingListener.class));
                    publish(broker.port(), "blocking", "hold");
                    assertThat(bean.get().entered.await(5, TimeUnit.SECONDS)).as("listener entered within 5 s").isTrue();
                    CompletableFuture<Void> close = CompletableFuture.runAsync(context::close,
                            runnable -> Thread.ofPlatform().daemon(true).name("test-closer").start(runnable));
                    close.get(3, TimeUnit.SECONDS);
                });
            } finally {
                if (bean.get() != null) bean.get().release.countDown();
            }
            assertThat(listenerThreads()).isEmpty();
        }
    }

    static class LateListener {
        final Recorder recorder = new Recorder();
        @MiniQListener(topic = "late") void on(String payload) { recorder.payloads.add(payload); }
    }

    @Test
    void lazyListenerBeanFetchedAfterStartupIsStartedAndReceives() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port()).withBean(LateListener.class, LateListener::new,
                    definition -> definition.setLazyInit(true)).run(context -> {
                assertThat(context).hasNotFailed();
                assertThat(context.isRunning()).as("context started before the lazy bean exists").isTrue();
                assertThat(containers(context)).as("no container before the lazy bean is fetched").isEmpty();
                LateListener bean = context.getBean(LateListener.class);
                awaitSubscribed(context, 1);
                publish(broker.port(), "late", "after-startup");
                Await.until("lazy listener received", () -> bean.recorder.payloads.contains("after-startup"));
                assertThat(bean.recorder.payloads).containsExactly("after-startup");
            });
        }
        assertThat(listenerThreads()).as("late container stopped with the context").isEmpty();
    }

    /** Created after the listener bean, while singletons are still being created: records container states. */
    static class StartupProbe {
        final List<Boolean> runningDuringBeanCreation;

        StartupProbe(IdleListener listener, MiniQListenerAnnotationBeanPostProcessor processor) {
            runningDuringBeanCreation = processor.containers().stream().map(MiniQListenerContainer::isRunning).toList();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class EagerConfig {
        @Bean IdleListener idleListener() { return new IdleListener(); }
        @Bean StartupProbe startupProbe(IdleListener listener, MiniQListenerAnnotationBeanPostProcessor processor) {
            return new StartupProbe(listener, processor);
        }
    }

    @Test
    void eagerListenerContainersStartWithTheContextNotDuringBeanCreation() throws Exception {
        runner(BrokerFixture.unusedPort()).withUserConfiguration(EagerConfig.class).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(StartupProbe.class).runningDuringBeanCreation)
                    .as("container not started while singletons are still being created").containsExactly(false);
            assertThat(containers(context)).allMatch(MiniQListenerContainer::isRunning);
        });
        assertThat(listenerThreads()).isEmpty();
    }

    /** A lifecycle bean in phase 0: records whether the listener containers run when it starts and stops. */
    static class PhaseZeroProbe implements SmartLifecycle {
        private final MiniQListenerAnnotationBeanPostProcessor processor;
        volatile boolean running;
        volatile List<Boolean> containersRunningAtStart = List.of();
        volatile List<Boolean> containersRunningAtStop = List.of();

        PhaseZeroProbe(MiniQListenerAnnotationBeanPostProcessor processor) {
            this.processor = processor;
        }

        private List<Boolean> states() {
            return processor.containers().stream().map(MiniQListenerContainer::isRunning).toList();
        }

        @Override public void start() { containersRunningAtStart = states(); running = true; }
        @Override public void stop() { containersRunningAtStop = states(); running = false; }
        @Override public boolean isRunning() { return running; }
        @Override public int getPhase() { return 0; }
    }

    @Configuration(proxyBeanMethods = false)
    static class PhaseConfig {
        @Bean IdleListener idleListener() { return new IdleListener(); }
        @Bean PhaseZeroProbe phaseZeroProbe(MiniQListenerAnnotationBeanPostProcessor processor) {
            return new PhaseZeroProbe(processor);
        }
    }

    /**
     * Eager containers run in their own phase (DEFAULT_PHASE), not in the listener processor's lowest phase:
     * they start after every lower-phase lifecycle bean and stop before it, so a listener never consumes
     * while the rest of the application is not yet started or already stopping.
     */
    @Test
    void eagerListenerContainersStartAfterAndStopBeforeLowerPhaseLifecycleBeans() throws Exception {
        AtomicReference<PhaseZeroProbe> probe = new AtomicReference<>();
        runner(BrokerFixture.unusedPort()).withUserConfiguration(PhaseConfig.class).run(context -> {
            assertThat(context).hasNotFailed();
            probe.set(context.getBean(PhaseZeroProbe.class));
            assertThat(probe.get().containersRunningAtStart)
                    .as("eager container not yet running when a phase-0 bean starts").containsExactly(false);
            assertThat(containers(context)).hasSize(1).allMatch(MiniQListenerContainer::isRunning);
        });
        assertThat(probe.get().containersRunningAtStop)
                .as("eager container already stopped when a phase-0 bean stops").containsExactly(false);
        assertThat(listenerThreads()).isEmpty();
    }

    static class SelfClosingListener implements ApplicationContextAware {
        volatile ConfigurableApplicationContext context;
        final AtomicReference<String> closingThread = new AtomicReference<>();
        final CountDownLatch closeReturned = new CountDownLatch(1);

        @Override
        public void setApplicationContext(ApplicationContext applicationContext) {
            context = (ConfigurableApplicationContext) applicationContext;
        }

        @MiniQListener(topic = "selfclose") void on(String payload) {
            closingThread.set(Thread.currentThread().getName());
            context.close(); // On the dispatcher thread, as in production.
            closeReturned.countDown();
        }
    }

    @Test
    void aListenerThatClosesItsOwnContextDoesNotDeadlock() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0)) {
            runner(broker.port()).withBean(SelfClosingListener.class).run(assertable -> {
                ConfigurableApplicationContext context =
                        assertable.getSourceApplicationContext(ConfigurableApplicationContext.class);
                awaitSubscribed(assertable, 1);
                SelfClosingListener bean = assertable.getBean(SelfClosingListener.class);
                publish(broker.port(), "selfclose", "close-now");
                assertThat(bean.closeReturned.await(10, TimeUnit.SECONDS))
                        .as("context.close() inside the listener returned within 10 s").isTrue();
                assertThat(bean.closingThread.get()).as("closed on the dispatcher thread")
                        .startsWith("miniq-client-dispatcher");
                assertThat(context.isActive()).as("context closed").isFalse();
            });
        }
        Await.until("no supervisor thread after a self-close", () -> listenerThreads().isEmpty());
    }

    interface Greeter {
        void greet(String payload);
    }

    static class GreeterImpl implements Greeter {
        final Recorder recorder = new Recorder();

        @Override
        @MiniQListener(topic = "proxied")
        public void greet(String payload) { recorder.payloads.add(payload); }
    }

    @Configuration(proxyBeanMethods = false)
    static class ProxyConfig {
        /** Only the JDK proxy is a bean; its target is not, so the listener can be found only through the proxy. */
        @Bean Greeter greeter() {
            ProxyFactory factory = new ProxyFactory(new GreeterImpl());
            factory.addInterface(Greeter.class);
            factory.setProxyTargetClass(false);
            return (Greeter) factory.getProxy();
        }
    }

    @Test
    void proxiedBeanStillRegistersItsListener() throws Exception {
        try (BrokerFixture broker = BrokerFixture.inMemory(0); CountingProxy proxy = new CountingProxy(broker.port())) {
            runner(proxy.port()).withUserConfiguration(ProxyConfig.class).run(context -> {
                Object greeter = context.getBean("greeter");
                assertThat(java.lang.reflect.Proxy.isProxyClass(greeter.getClass())).as("JDK proxy").isTrue();
                assertThat(context.getBean(MiniQListenerAnnotationBeanPostProcessor.class).containers())
                        .extracting(MiniQListenerContainer::name).containsExactly("greeter.greet");
                awaitSubscribed(context, 1);
                publish(broker.port(), "proxied", "p1", "p2");
                GreeterImpl target = (GreeterImpl) ((Advised) greeter).getTargetSource().getTarget();
                Await.until("both proxied messages", () -> target.recorder.payloads.size() >= 2);
                assertThat(target.recorder.payloads).containsExactlyInAnyOrder("p1", "p2");
            });
        }
    }
}
