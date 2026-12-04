package dev.miniq.spring;

import dev.miniq.client.MessageHandler;
import dev.miniq.client.MiniQClient;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/** Shared helpers for the Day 19 listener tests. No helper waits without a deadline. */
final class ListenerTestSupport {
    private ListenerTestSupport() { }

    /**
     * Polls {@code condition} for the whole {@code window} and fails as soon as it is false. Used to show
     * that something does NOT happen (no redelivery, no reconnect) within a bounded observation window.
     */
    static void holdsFor(String description, BooleanSupplier condition, Duration window) {
        long deadline = System.nanoTime() + window.toNanos();
        while (System.nanoTime() - deadline < 0) {
            if (!condition.getAsBoolean()) throw new AssertionError("violated within " + window.toMillis() + " ms: " + description);
            LockSupport.parkNanos(2_000_000);
        }
        if (!condition.getAsBoolean()) throw new AssertionError("violated at end of window: " + description);
    }

    static List<String> listenerThreads() {
        List<String> names = new ArrayList<>();
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            if (thread.isAlive() && thread.getName().startsWith(MiniQListenerContainer.THREAD_PREFIX)) {
                names.add(thread.getName());
            }
        }
        return names;
    }

    /** Publishes through a plain client with bounded connect and reply timeouts. */
    static void publish(int port, String topic, String... payloads) throws IOException {
        try (MiniQClient client = MiniQClient.connect("127.0.0.1", port, 2_000, 5_000)) {
            for (String payload : payloads) client.publish(topic, payload);
        }
    }

    /** A scripted connection: records what the container does to it, never touches a socket. */
    static final class FakeConnection implements MiniQListenerContainer.ListenerConnection {
        final CountDownLatch closed = new CountDownLatch(1);
        final AtomicInteger closeCalls = new AtomicInteger();
        final List<Long> awaitTimeoutsMs = new CopyOnWriteArrayList<>();
        final CountDownLatch subscribed = new CountDownLatch(1);
        volatile RuntimeException subscribeFailure;
        volatile String topic;
        volatile OptionalLong ackTimeoutMs;
        volatile MessageHandler handler;
        /** When true, awaitClosed ignores interrupts and close and waits its full timeout, capped at 3 s. */
        volatile boolean stubbornAwait;

        @Override
        public void subscribe(String topic, OptionalLong ackTimeoutMs, MessageHandler handler) {
            RuntimeException failure = subscribeFailure;
            if (failure != null) throw failure;
            this.topic = topic;
            this.ackTimeoutMs = ackTimeoutMs;
            this.handler = handler;
            subscribed.countDown();
        }

        @Override
        public boolean awaitClosed(long timeout, TimeUnit unit) throws InterruptedException {
            awaitTimeoutsMs.add(unit.toMillis(timeout));
            if (!stubbornAwait) return closed.await(timeout, unit);
            long waitNanos = Math.min(unit.toNanos(timeout), TimeUnit.SECONDS.toNanos(3));
            long deadline = System.nanoTime() + waitNanos;
            CountDownLatch never = new CountDownLatch(1);
            long remaining;
            while ((remaining = deadline - System.nanoTime()) > 0) {
                try {
                    never.await(remaining, TimeUnit.NANOSECONDS);
                } catch (InterruptedException ignored) {
                    // Deliberately stubborn: models a wait that neither close nor interrupt cuts short.
                }
            }
            return closed.getCount() == 0;
        }

        @Override
        public void close() {
            closeCalls.incrementAndGet();
            closed.countDown();
        }

        boolean isClosed() { return closed.getCount() == 0; }
    }

    /** Returns scripted outcomes in order: a FakeConnection, or an IOException to throw; then fails forever. */
    static final class FakeFactory implements MiniQListenerContainer.ConnectionFactory {
        private final List<Object> script = new CopyOnWriteArrayList<>();
        final AtomicInteger calls = new AtomicInteger();
        final List<FakeConnection> created = new CopyOnWriteArrayList<>();

        FakeFactory then(Object outcome) {
            script.add(outcome);
            return this;
        }

        FakeFactory failTimes(int times) {
            for (int i = 0; i < times; i++) script.add(new IOException("scripted connect failure " + i));
            return this;
        }

        @Override
        public MiniQListenerContainer.ListenerConnection connect() throws IOException {
            int index = calls.getAndIncrement();
            Object outcome = index < script.size() ? script.get(index) : new IOException("scripted: broker down");
            if (outcome instanceof IOException failure) throw failure;
            FakeConnection connection = (FakeConnection) outcome;
            created.add(connection);
            return connection;
        }
    }
}
