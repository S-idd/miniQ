package dev.miniq.spring;

import dev.miniq.client.MessageHandler;
import dev.miniq.client.MiniQClient;
import dev.miniq.client.MiniQException;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.context.SmartLifecycle;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Runs one {@link MiniQListener} method on its own MiniQ connection, reconnecting with backoff.
 *
 * <p>One supervisor thread ({@code miniq-listener-<n>}) connects, subscribes with {@code autoAck=true},
 * waits for the connection to close in 250 ms slices, and backs off before the next attempt. The listener
 * method runs on the client's dispatcher thread, never on the supervisor and never under the container
 * lock. A subscribe rejected with an error code is fatal for this container only. {@link #stop()} is
 * idempotent and permanent: no connection attempt is made after it.
 *
 * <p>The supervisor is a non-daemon thread, so an application whose only work is listening stays alive
 * until its context closes; {@link #stop()} ends the supervisor (bounded by one wait slice, a connect
 * timeout or a reply timeout) and joins it for at most {@value #JOIN_TIMEOUT_MS} ms.
 */
public final class MiniQListenerContainer implements SmartLifecycle {
    private static final Log LOG = LogFactory.getLog(MiniQListenerContainer.class);
    private static final AtomicInteger THREAD_IDS = new AtomicInteger();
    static final String THREAD_PREFIX = "miniq-listener-";
    static final long WAIT_SLICE_MS = 250;
    static final long JOIN_TIMEOUT_MS = 5_000;

    enum State { NEW, CONNECTING, SUBSCRIBED, BACKOFF, FAILED, STOPPED }

    /** Opens one connection for this listener. */
    @FunctionalInterface
    interface ConnectionFactory {
        ListenerConnection connect() throws IOException;
    }

    /** The parts of a client the container uses; the production adapter wraps {@link MiniQClient}. */
    interface ListenerConnection {
        /** Subscribes with autoAck=true; throws {@link MiniQException} on failure. */
        void subscribe(String topic, OptionalLong ackTimeoutMs, MessageHandler handler);

        boolean awaitClosed(long timeout, TimeUnit unit) throws InterruptedException;

        void close();
    }

    private final String name;
    private final String topic;
    private final OptionalLong ackTimeoutMs;
    private final MessageHandler handler;
    private final ConnectionFactory factory;
    private final ReconnectBackoff backoff;
    private final ReentrantLock lock = new ReentrantLock();
    private final CountDownLatch stopLatch = new CountDownLatch(1);
    private final AtomicLong generations = new AtomicLong();
    /** Test observation: every connection attempt and every backoff delay waited, in order. */
    final AtomicInteger connectAttempts = new AtomicInteger();
    final List<Long> backoffDelays = new CopyOnWriteArrayList<>();
    /** Test seam only; lets a test prove that the stop latch alone wakes a backoff wait. */
    volatile Consumer<Thread> interrupter = Thread::interrupt;

    private volatile boolean started;
    private volatile boolean stopped;
    private volatile State state = State.NEW;
    // Guarded by lock.
    private Thread supervisor;
    private ListenerConnection current;
    private long currentGeneration;

    MiniQListenerContainer(String name, String topic, OptionalLong ackTimeoutMs, MessageHandler handler,
                           ConnectionFactory factory, long reconnectInitialMs, long reconnectMaxMs) {
        this.name = Objects.requireNonNull(name, "name must not be null");
        this.topic = Objects.requireNonNull(topic, "topic must not be null");
        this.ackTimeoutMs = Objects.requireNonNull(ackTimeoutMs, "ackTimeoutMs must not be null");
        this.handler = Objects.requireNonNull(handler, "handler must not be null");
        this.factory = Objects.requireNonNull(factory, "factory must not be null");
        this.backoff = new ReconnectBackoff(reconnectInitialMs, reconnectMaxMs);
    }

    /** The production factory: one new {@link MiniQClient} per call. */
    static ConnectionFactory clientFactory(MiniQProperties properties) {
        String host = properties.getHost();
        int port = properties.getPort();
        int connectTimeoutMs = properties.getConnectTimeoutMs();
        long replyTimeoutMs = properties.getReplyTimeoutMs();
        return () -> new ClientConnection(MiniQClient.connect(host, port, connectTimeoutMs, replyTimeoutMs));
    }

    /** Adapts a real client; acking is the client's autoAck, never reimplemented here. */
    private record ClientConnection(MiniQClient client) implements ListenerConnection {
        @Override
        public void subscribe(String topic, OptionalLong ackTimeoutMs, MessageHandler handler) {
            client.subscribe(topic, ackTimeoutMs, handler, true);
        }

        @Override
        public boolean awaitClosed(long timeout, TimeUnit unit) throws InterruptedException {
            return client.awaitClosed(timeout, unit);
        }

        @Override
        public void close() {
            client.close();
        }
    }

    String name() { return name; }
    String topic() { return topic; }
    OptionalLong ackTimeoutMs() { return ackTimeoutMs; }
    State state() { return state; }

    /** Test observation: how many supervisor threads were ever created in this JVM. */
    static int supervisorsCreated() { return THREAD_IDS.get(); }

    long currentGeneration() {
        lock.lock();
        try { return currentGeneration; } finally { lock.unlock(); }
    }

    Thread supervisorThread() {
        lock.lock();
        try { return supervisor; } finally { lock.unlock(); }
    }

    @Override
    public void start() {
        lock.lock();
        try {
            if (started || stopped) return;
            started = true;
            // Non-daemon: a listener-only application must not exit while its listeners run.
            supervisor = Thread.ofPlatform().daemon(false).name(THREAD_PREFIX + THREAD_IDS.incrementAndGet())
                    .unstarted(this::supervise);
            supervisor.start();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void stop() {
        Thread thread;
        ListenerConnection connection;
        lock.lock();
        try {
            if (stopped) return;
            stopped = true;
            stopLatch.countDown();
            connection = current;
            current = null;
            thread = supervisor;
        } finally {
            lock.unlock();
        }
        if (connection != null) connection.close();
        if (thread != null && thread != Thread.currentThread()) {
            interrupter.accept(thread);
            try {
                thread.join(JOIN_TIMEOUT_MS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            if (thread.isAlive()) {
                LOG.warn("MiniQ listener " + name + ": supervisor " + thread.getName()
                        + " did not stop within " + JOIN_TIMEOUT_MS + " ms");
            }
        }
        if (state != State.FAILED) state = State.STOPPED;
    }

    @Override
    public boolean isRunning() {
        return started && !stopped;
    }

    @Override
    public int getPhase() {
        return SmartLifecycle.DEFAULT_PHASE;
    }

    /**
     * Not pauseable: {@link #stop()} is permanent, so a container that took part in {@code pause()} could
     * never resume. Opting out keeps a listener running across {@code pause()} and {@code restart()}; it is
     * still stopped by {@code context.stop()} and on close.
     */
    @Override
    public boolean isPauseable() {
        return false;
    }

    private void supervise() {
        int attempt = 0;
        while (!stopped) {
            long generation = generations.incrementAndGet();
            state = State.CONNECTING;
            connectAttempts.incrementAndGet();
            ListenerConnection connection;
            try {
                connection = factory.connect();
            } catch (IOException | RuntimeException failure) {
                if (!backOff(++attempt, "could not connect", failure)) break;
                continue;
            }
            if (!install(generation, connection)) {
                connection.close(); // Never installed, so this thread is its only owner.
                break;
            }
            try {
                connection.subscribe(topic, ackTimeoutMs, handler);
            } catch (MiniQException failure) {
                if (failure.errorCode().isPresent()) {
                    fatal(generation, failure);
                    return;
                }
                connectionLost(generation);
                if (!backOff(++attempt, "could not subscribe", failure)) break;
                continue;
            } catch (IllegalArgumentException failure) {
                fatal(generation, failure);
                return;
            }
            backoff.reset();
            attempt = 0;
            markSubscribed(generation);
            awaitClose(connection);
            connectionLost(generation);
            if (!backOff(++attempt, "lost its connection", null)) break;
        }
    }

    private boolean install(long generation, ListenerConnection connection) {
        lock.lock();
        try {
            if (stopped) return false;
            current = connection;
            currentGeneration = generation;
            return true;
        } finally {
            lock.unlock();
        }
    }

    private void markSubscribed(long generation) {
        lock.lock();
        try {
            if (!stopped && generation == currentGeneration && current != null) {
                state = State.SUBSCRIBED;
                LOG.info("MiniQ listener " + name + " subscribed to " + topic);
            }
        } finally {
            lock.unlock();
        }
    }

    /** Waits for the connection to close in bounded slices so a stop is noticed within one slice. */
    private void awaitClose(ListenerConnection connection) {
        while (!stopped) {
            try {
                if (connection.awaitClosed(WAIT_SLICE_MS, TimeUnit.MILLISECONDS)) return;
            } catch (InterruptedException interrupted) {
                if (stopped) return;
                LOG.warn("MiniQ listener " + name + ": supervisor interrupted without stop; still waiting");
            }
        }
    }

    /**
     * Tears down the connection of {@code generation} if it is still the current one, and returns whether
     * it did. A late close or failure from an older generation must never close or replace a newer client.
     */
    boolean connectionLost(long generation) {
        ListenerConnection connection;
        lock.lock();
        try {
            if (generation != currentGeneration || current == null) return false;
            connection = current;
            current = null;
        } finally {
            lock.unlock();
        }
        connection.close();
        return true;
    }

    private void fatal(long generation, RuntimeException failure) {
        ListenerConnection connection = null;
        lock.lock();
        try {
            if (generation == currentGeneration && current != null) {
                connection = current;
                current = null;
            }
            state = State.FAILED;
        } finally {
            lock.unlock();
        }
        if (connection != null) connection.close();
        LOG.error("MiniQ listener " + name + " failed permanently: subscribe to " + topic
                + " was rejected; this listener will not retry", failure);
    }

    /** Waits the next backoff delay on the stop latch; returns false if stopped. */
    private boolean backOff(int attempt, String reason, Throwable failure) {
        if (stopped) return false;
        long delay = backoff.nextDelayMs();
        state = State.BACKOFF;
        backoffDelays.add(delay);
        String cause = failure == null ? "" : " (" + failure + ")";
        LOG.warn("MiniQ listener " + name + " " + reason + cause + "; reconnect attempt " + attempt
                + " in " + delay + " ms");
        try {
            return !stopLatch.await(delay, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            if (!stopped) LOG.warn("MiniQ listener " + name + ": backoff interrupted without stop; retrying now");
            return !stopped;
        }
    }

    @Override
    public String toString() {
        return "MiniQListenerContainer[" + name + " -> " + topic + ", " + state + "]";
    }
}
