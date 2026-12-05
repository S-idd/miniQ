package dev.miniq.benchmark;

/**
 * Latency payload: {@code "<seq> <intendedNanos> <actualNanos> "} followed by ASCII {@code 'x'} filler
 * up to exactly {@code payloadBytes} bytes. ASCII only, no LF, so it fits the single-line protocol and
 * byte length equals character length.
 */
public final class PayloadCodec {
    /** Smallest payload that always fits the header (3 longs with sign and 3 spaces is at most 63). */
    public static final int MIN_PAYLOAD_BYTES = 64;

    public record Stamp(long seq, long intendedNanos, long actualNanos) { }

    private PayloadCodec() { }

    public static String encode(long seq, long intendedNanos, long actualNanos, int payloadBytes) {
        StringBuilder sb = new StringBuilder(payloadBytes);
        sb.append(seq).append(' ').append(intendedNanos).append(' ').append(actualNanos).append(' ');
        if (sb.length() > payloadBytes) throw new IllegalArgumentException("payload too small for header: " + payloadBytes);
        while (sb.length() < payloadBytes) sb.append('x');
        return sb.toString();
    }

    public static Stamp decode(String payload) {
        int a = payload.indexOf(' ');
        int b = payload.indexOf(' ', a + 1);
        int c = payload.indexOf(' ', b + 1);
        if (a <= 0 || b <= a || c <= b) throw new IllegalArgumentException("not a benchmark payload");
        return new Stamp(Long.parseLong(payload, 0, a, 10),
                Long.parseLong(payload, a + 1, b, 10),
                Long.parseLong(payload, b + 1, c, 10));
    }

    /** Plain ASCII filler for the publish-throughput scenario. */
    public static String filler(int payloadBytes) {
        return "x".repeat(payloadBytes);
    }
}
