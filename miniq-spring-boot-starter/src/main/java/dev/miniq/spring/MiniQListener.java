package dev.miniq.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a method of a Spring bean as a MiniQ listener for one topic.
 *
 * <p>The method must be non-static and non-private and take exactly one parameter: a {@code String}
 * (the payload) or a {@link dev.miniq.client.Message} (topic, offset, deliveryCount and payload). Any
 * other signature, a blank or invalid topic, or an out-of-range {@link #ackTimeoutMs()} fails context
 * startup with a message naming the bean and the method.
 *
 * <p>Semantics:
 * <ul>
 *   <li>The message is acknowledged when the method <em>returns normally</em>. If it throws, nothing is
 *       acknowledged and the broker redelivers the message after the ack timeout with a higher
 *       {@code deliveryCount}.</li>
 *   <li>Delivery is at-least-once: the same message can arrive more than once, so listeners must be
 *       idempotent.</li>
 *   <li>Each listener handles one message at a time, in the order the broker sends them; redelivery can
 *       reorder messages.</li>
 *   <li>A listener that runs longer than the ack timeout sees the message redelivered while it is still
 *       working. A listener that blocks for long delays its own later messages.</li>
 *   <li>Each annotated method gets its own connection. Connecting happens in the background with
 *       exponential backoff, so the application starts even when no broker is running. A subscribe that
 *       the broker rejects with an error code stops that one listener permanently; the application and
 *       other listeners keep running.</li>
 * </ul>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface MiniQListener {
    /** Server default ack timeout marker. */
    long SERVER_DEFAULT_ACK_TIMEOUT = -1;

    /** Topic to subscribe to; must match {@code [A-Za-z0-9][A-Za-z0-9._-]{0,127}}. */
    String topic();

    /** Ack timeout in milliseconds: -1 for the server default, otherwise 100 through 300000. */
    long ackTimeoutMs() default SERVER_DEFAULT_ACK_TIMEOUT;
}
