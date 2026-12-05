package dev.miniq.demo.e2e;

import dev.miniq.core.Broker;
import dev.miniq.core.BrokerConfig;
import dev.miniq.core.BrokerStats;
import dev.miniq.server.MiniqServer;

import java.io.IOException;
import java.time.Clock;

/**
 * A real in-memory broker and TCP server inside the test JVM.
 *
 * <p>In-process rather than a subprocess: {@link Broker} and {@link MiniqServer} are public, port 0 gives a
 * free port without a probe, there is no MINIQ_READY output to parse and no child process to leak, and the
 * broker's counters let a test wait for an ACK. {@code MiniQServerMain.main} is not used because it blocks
 * forever and calls {@code System.exit}. The apps still talk to it over real TCP. Crash behaviour (kill -9)
 * is covered by miniq-chaos, not here.
 */
final class E2eBroker implements AutoCloseable {
    private final Broker broker;
    private final MiniqServer server;
    private boolean closed;

    private E2eBroker(Broker broker, MiniqServer server) {
        this.broker = broker;
        this.server = server;
    }

    /** Starts on {@code port}; 0 picks a free one. Default settings, so the ack timeout is 5 s. */
    static E2eBroker start(int port) throws IOException {
        BrokerConfig config = new BrokerConfig();
        Broker broker = new Broker(Clock.systemUTC(), config);
        try {
            broker.start();
            MiniqServer server = new MiniqServer(broker, config, port);
            server.start();
            return new E2eBroker(broker, server);
        } catch (IOException | RuntimeException failure) {
            broker.close();
            throw failure;
        }
    }

    int port() {
        return server.port();
    }

    BrokerStats stats() {
        return broker.stats();
    }

    /** Stops the server and then the broker. Idempotent. */
    @Override
    public void close() {
        if (closed) return;
        closed = true;
        try {
            server.close();
        } finally {
            broker.close();
        }
    }
}
