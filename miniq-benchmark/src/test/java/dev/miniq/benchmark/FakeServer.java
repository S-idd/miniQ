package dev.miniq.benchmark;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Test-only stand-in for the server: prints the ready line and blocks. With the argument
 * {@code ignore-term} it does not exit on SIGTERM, only on SIGKILL. It halts itself after
 * {@link #LIFETIME_SECONDS} so a failed test cannot leave it running for ever.
 */
public final class FakeServer {
    static final long LIFETIME_SECONDS = 90;

    private FakeServer() { }

    public static void main(String[] args) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(LIFETIME_SECONDS);
        if (args.length > 0 && args[0].equals("ignore-term")) {
            // SIGTERM starts the JVM shutdown, which then waits for this hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> parkUntil(deadline)));
        }
        System.out.println("MINIQ_READY port=1");
        System.out.flush();
        parkUntil(deadline);
        Runtime.getRuntime().halt(3);
    }

    static void parkUntil(long deadlineNanos) {
        long left;
        while ((left = deadlineNanos - System.nanoTime()) > 0) LockSupport.parkNanos(left);
    }
}
