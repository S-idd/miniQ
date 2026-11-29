package dev.miniq.spring;

import dev.miniq.client.MiniQException;
import dev.miniq.spring.ListenerTestSupport.FakeConnection;
import dev.miniq.spring.ListenerTestSupport.FakeFactory;
import dev.miniq.spring.MiniQListenerContainer.State;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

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
        long tookMs = stopWithin(container, Duration.ofSeconds(2));
        assertThat(tookMs).as("stop during backoff").isLessThan(1_000);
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
        long tookMs = stopWithin(container, Duration.ofSeconds(3));
        assertThat(tookMs).as("stop during backoff without interrupt").isLessThan(1_000);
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
        long tookMs = stopWithin(container, Duration.ofSeconds(2));
        assertThat(connection.isClosed()).as("client closed by stop").isTrue();
        assertThat(container.supervisorThread().isAlive()).as("supervisor joined by stop").isFalse();
        assertThat(tookMs).as("stop bounded by one 250 ms slice").isLessThan(1_000);
        assertThat(connection.awaitTimeoutsMs).allSatisfy(ms -> assertThat(ms).isLessThanOrEqualTo(250L));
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
