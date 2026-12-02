package dev.miniq.spring;

import dev.miniq.client.MiniQException;
import dev.miniq.spring.ListenerTestSupport.FakeConnection;
import dev.miniq.spring.ListenerTestSupport.FakeFactory;
import dev.miniq.spring.MiniQListenerContainer.State;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class MiniQListenerContainerTest {
    private final List<MiniQListenerContainer> started = new ArrayList<>();

    @AfterEach
    void stopAll() {
        for (MiniQListenerContainer container : started) container.stop();
    }

    private MiniQListenerContainer container(FakeFactory factory, long initialMs, long maxMs) {
        MiniQListenerContainer container = new MiniQListenerContainer("bean.method", "orders", OptionalLong.of(300),
                message -> { }, factory, initialMs, maxMs);
        started.add(container);
        return container;
    }

    /** stop() runs on a helper thread so a stop that never returns fails this test instead of hanging it. */
    private static long stopWithin(MiniQListenerContainer container, Duration deadline) throws Exception {
        long begin = System.nanoTime();
        CompletableFuture<Void> stop = CompletableFuture.runAsync(container::stop,
                runnable -> Thread.ofPlatform().daemon(true).name("test-stopper").start(runnable));
        stop.get(deadline.toMillis(), TimeUnit.MILLISECONDS);
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
    }

    @Test
    void staleGenerationCloseDoesNotTearDownTheCurrentClient() throws Exception {
        FakeConnection first = new FakeConnection();
        FakeConnection second = new FakeConnection();
        MiniQListenerContainer container = container(new FakeFactory().then(first).then(second), 1, 1);
        container.start();
        Await.until("first generation subscribed", () -> container.state() == State.SUBSCRIBED
                && container.currentGeneration() == 1);
        first.close(); // The server side closes generation 1.
        Await.until("second generation subscribed", () -> container.state() == State.SUBSCRIBED
                && container.currentGeneration() == 2);

        assertThat(container.connectionLost(1)).as("stale generation 1 teardown").isFalse();
        assertThat(second.isClosed()).as("current client after a stale close event").isFalse();
        assertThat(container.currentGeneration()).isEqualTo(2);
        assertThat(container.state()).isEqualTo(State.SUBSCRIBED);

        assertThat(container.connectionLost(2)).as("current generation teardown").isTrue();
        assertThat(second.isClosed()).isTrue();
    }

    @Test
    void backoffDoublesIsCappedAndResetsAfterASuccessfulSubscribe() throws Exception {
        FakeConnection first = new FakeConnection();
        FakeConnection second = new FakeConnection();
        FakeFactory factory = new FakeFactory().failTimes(4).then(first).failTimes(2).then(second);
        MiniQListenerContainer container = container(factory, 1, 4);
        container.start();
        assertThat(first.subscribed.await(5, TimeUnit.SECONDS)).as("first subscribe within 5 s").isTrue();
        assertThat(container.backoffDelays).containsExactly(1L, 2L, 4L, 4L);
        Await.until("first subscription marked", () -> container.state() == State.SUBSCRIBED);
        first.close();
        assertThat(second.subscribed.await(5, TimeUnit.SECONDS)).as("second subscribe within 5 s").isTrue();
        assertThat(container.backoffDelays).containsExactly(1L, 2L, 4L, 4L, 1L, 2L, 4L);
        assertThat(container.connectAttempts.get()).isEqualTo(8);
    }

    @Test
    void eachRetryActuallyWaitsItsBackoffDelay() throws Exception {
        FakeConnection connection = new FakeConnection();
        MiniQListenerContainer container = container(new FakeFactory().failTimes(3).then(connection), 100, 100);
        long begin = System.nanoTime();
        container.start();
        assertThat(connection.subscribed.await(5, TimeUnit.SECONDS)).as("subscribe within 5 s").isTrue();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
        assertThat(container.backoffDelays).containsExactly(100L, 100L, 100L);
        assertThat(elapsedMs).as("three 100 ms backoff waits").isGreaterThanOrEqualTo(300);
    }

    @Test
    void errorCodedSubscribeIsFatalAndNotRetried() throws Exception {
        FakeConnection rejected = new FakeConnection();
        rejected.subscribeFailure = new MiniQException("ERR SERVER_ERROR scripted", "SERVER_ERROR");
        FakeFactory factory = new FakeFactory().then(rejected).then(new FakeConnection());
        MiniQListenerContainer container = container(factory, 1, 1);
        container.start();
        Await.until("container FAILED", () -> container.state() == State.FAILED);
        Thread supervisor = container.supervisorThread();
        supervisor.join(5_000);
        assertThat(supervisor.isAlive()).as("supervisor ended after fatal subscribe (joined 5 s)").isFalse();
        assertThat(factory.calls.get()).as("connection attempts").isEqualTo(1);
        assertThat(container.backoffDelays).isEmpty();
        assertThat(rejected.isClosed()).isTrue();
        assertThat(container.isRunning()).as("still running until stopped").isTrue();
        stopWithin(container, Duration.ofSeconds(2));
        assertThat(container.state()).isEqualTo(State.FAILED);
    }

    @Test
    void subscribeFailureWithoutErrorCodeIsRetried() throws Exception {
        FakeConnection broken = new FakeConnection();
        broken.subscribeFailure = new MiniQException("MiniQ server closed the connection");
        FakeConnection healthy = new FakeConnection();
        MiniQListenerContainer container = container(new FakeFactory().then(broken).then(healthy), 1, 1);
        container.start();
        assertThat(healthy.subscribed.await(5, TimeUnit.SECONDS)).as("retry subscribes within 5 s").isTrue();
        assertThat(broken.isClosed()).isTrue();
        assertThat(container.backoffDelays).containsExactly(1L);
        assertThat(healthy.topic).isEqualTo("orders");
        assertThat(healthy.ackTimeoutMs).isEqualTo(OptionalLong.of(300));
    }

    @Test
    void stopTwiceDoesNotThrowAndStopDuringBackoffReturnsPromptly() throws Exception {
        FakeFactory factory = new FakeFactory();
        MiniQListenerContainer container = container(factory, 60_000, 60_000);
        container.start();
        Await.until("container in a 60 s backoff", () -> container.state() == State.BACKOFF);
        long tookMs = stopWithin(container, Duration.ofSeconds(4));
        // Generous bound for a loaded machine; a stop that waited out the 60 s backoff would still fail.
        assertThat(tookMs).as("stop during backoff").isLessThan(3_000);
        stopWithin(container, Duration.ofSeconds(2));
        assertThat(container.supervisorThread().isAlive()).isFalse();
        assertThat(container.state()).isEqualTo(State.STOPPED);
        assertThat(container.isRunning()).isFalse();
        int attempts = factory.calls.get();
        container.start(); // Permanent stop: start after stop does nothing.
        ListenerTestSupport.holdsFor("no connect attempt after stop", () -> factory.calls.get() == attempts,
                Duration.ofMillis(300));
        assertThat(attempts).isEqualTo(1);
    }

    @Test
    void stopLatchAloneWakesABackoffWait() throws Exception {
        MiniQListenerContainer container = container(new FakeFactory(), 60_000, 60_000);
        container.interrupter = thread -> { }; // Only the stop latch may wake the wait.
        container.start();
        Await.until("container in a 60 s backoff", () -> container.state() == State.BACKOFF);
        long tookMs = stopWithin(container, Duration.ofSeconds(4));
        // Generous bound for a loaded machine; without the latch the stop would block on the 5 s join.
        assertThat(tookMs).as("stop during backoff without interrupt").isLessThan(3_000);
        assertThat(container.supervisorThread().isAlive()).isFalse();
    }

    @Test
    void stopClosesTheClientAndJoinsTheSupervisorWhoseWaitIgnoresInterrupts() throws Exception {
        FakeConnection connection = new FakeConnection();
        connection.stubbornAwait = true;
        MiniQListenerContainer container = container(new FakeFactory().then(connection), 1, 1);
        container.start();
        Await.until("subscribed and waiting", () -> container.state() == State.SUBSCRIBED
                && !connection.awaitTimeoutsMs.isEmpty());
        long tookMs = stopWithin(container, Duration.ofSeconds(4));
        assertThat(connection.isClosed()).as("client closed by stop").isTrue();
        assertThat(container.supervisorThread().isAlive()).as("supervisor joined by stop").isFalse();
        // Generous bound for a loaded machine; one unsliced stubborn wait takes 3 s, and the slice check
        // below fails such a wait regardless of timing.
        assertThat(tookMs).as("stop bounded by one 250 ms slice").isLessThan(3_000);
        assertThat(connection.awaitTimeoutsMs).allSatisfy(ms -> assertThat(ms).isLessThanOrEqualTo(250L));
    }

    @Test
    void stopDuringConnectClosesTheLateConnectionAndNeverSubscribes() throws Exception {
        FakeConnection late = new FakeConnection();
        CountDownLatch connecting = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger connects = new AtomicInteger();
        // Models a socket connect that stop() cannot cut short: it ignores interrupts and completes only
        // when the test releases it, or fails after 5 s so the supervisor can never block forever.
        MiniQListenerContainer.ConnectionFactory slowConnect = () -> {
            connects.incrementAndGet();
            connecting.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) throw new IOException("test never released the connect");
                try {
                    if (release.await(remaining, TimeUnit.NANOSECONDS)) return late;
                } catch (InterruptedException ignored) {
                    // Deliberately not interruptible, like a blocking socket connect.
                }
            }
        };
        MiniQListenerContainer container = new MiniQListenerContainer("bean.method", "orders", OptionalLong.of(300),
                message -> { }, slowConnect, 1, 1);
        started.add(container);
        container.start();
        assertThat(connecting.await(5, TimeUnit.SECONDS)).as("connect in progress within 5 s").isTrue();

        CompletableFuture<Void> stop = CompletableFuture.runAsync(container::stop,
                runnable -> Thread.ofPlatform().daemon(true).name("test-stopper").start(runnable));
        Await.until("stop() marked the container stopped", () -> !container.isRunning());
        release.countDown(); // The connection completes only now, after stop().
        stop.get(5, TimeUnit.SECONDS);

        assertThat(container.supervisorThread().isAlive()).as("supervisor ended (joined by stop)").isFalse();
        assertThat(late.isClosed()).as("connection that completed after stop() is closed").isTrue();
        assertThat(late.subscribed.getCount()).as("subscribe never called on the late connection").isEqualTo(1);
        assertThat(late.handler).as("no handler installed on the late connection").isNull();
        assertThat(connects.get()).as("no connect after stop").isEqualTo(1);
        assertThat(container.state()).isEqualTo(State.STOPPED);
    }

    @Test
    void startTwiceRunsOneSupervisorAndStartAfterStopDoesNothing() throws Exception {
        FakeConnection connection = new FakeConnection();
        FakeFactory factory = new FakeFactory().then(connection);
        MiniQListenerContainer container = container(factory, 1, 1);
        int before = MiniQListenerContainer.supervisorsCreated();
        container.start();
        container.start();
        Await.until("subscribed after two starts", () -> container.state() == State.SUBSCRIBED);
        ListenerTestSupport.holdsFor("one supervisor and one connect after two starts",
                () -> MiniQListenerContainer.supervisorsCreated() == before + 1 && factory.calls.get() == 1,
                Duration.ofMillis(300));
        Thread supervisor = container.supervisorThread();

        stopWithin(container, Duration.ofSeconds(4));
        container.start();
        assertThat(container.supervisorThread()).as("start() after stop() creates no supervisor").isSameAs(supervisor);
        ListenerTestSupport.holdsFor("start() after stop() creates no thread and connects nothing",
                () -> MiniQListenerContainer.supervisorsCreated() == before + 1 && factory.calls.get() == 1
                        && !container.isRunning(),
                Duration.ofMillis(300));
        assertThat(supervisor.isAlive()).isFalse();
        assertThat(container.state()).isEqualTo(State.STOPPED);
    }

    @Test
    void stopBeforeStartNeverConnects() throws Exception {
        FakeFactory factory = new FakeFactory().then(new FakeConnection());
        MiniQListenerContainer container = container(factory, 1, 1);
        container.stop();
        container.start();
        assertThat(container.supervisorThread()).isNull();
        assertThat(factory.calls.get()).isZero();
        assertThat(container.isRunning()).isFalse();
    }
}
