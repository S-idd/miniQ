# MiniQ

MiniQ is a lightweight local broker so developers can test event-driven Spring Boot apps without installing Kafka.

## Status

**v0.2 adds opt-in persistence.** Without `--data-dir`, messages remain in memory and do not survive a broker restart.

## Quickstart

Run these commands from the repository root:

```sh
mvn -q -DskipTests package
java -jar miniq-server/target/miniq-server.jar
bash scripts/chaos-demo.sh
```

The server prints `MINIQ_READY port=<port>` when it is listening. The chaos demo uses the shaded server and chaos JARs produced by the build.

## Persistence (v0.2)

Persistence is opt-in. Pass `--data-dir <path>` to store topic logs on disk. `--fsync NONE|EVERY_WRITE` selects the durability mode and defaults to `NONE`. With `NONE`, completed writes survive broker `kill -9` but are not promised to survive power loss. Without `--data-dir`, the broker writes nothing to disk.

```sh
java -jar miniq-server/target/miniq-server.jar --port 7070 --data-dir ./miniq-data --fsync NONE
```

The protocol still has exactly three commands:

```text
C: PUBLISH orders item-42
S: OK 0
C: SUBSCRIBE orders
S: OK
S: MSG orders 0 1 item-42
C: ACK orders 0 1
S: OK
```

`NONE` does not promise power-loss durability. `EVERY_WRITE` forces each record and best-effort syncs parent directories when files are created; it cannot promise survival of failed devices or filesystems that do not honor flush requests. Persistence does not provide replication, backup, or protection from disk failure.

## Java client

```java
import dev.miniq.client.MiniQClient;

class Example {
    public static void main(String[] args) throws Exception {
        try (var client = MiniQClient.connect("127.0.0.1", 7070, 2_000)) {
            client.subscribe("orders", message -> System.out.println(message.payload()), true);
            long offset = client.publish("orders", "{\"id\":1}");
            System.out.println("published at offset " + offset);
        }}
}
```

The subscription handler receives each `Message`; `autoAck=true` acknowledges it after the handler returns successfully. Start the server with the quickstart command first; its default port is 7070.

## Spring Boot (preview)

The starter auto-configures a `MiniQTemplate` for publishing. It is built against Spring Boot 4.1.2. Install it locally with `mvn install`, then add:

```xml
<dependency>
  <groupId>dev.miniq</groupId>
  <artifactId>miniq-spring-boot-starter</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Properties, with their defaults:

```properties
miniq.enabled=true
miniq.host=localhost
miniq.port=7070
miniq.connect-timeout-ms=2000
miniq.reply-timeout-ms=5000
```

```java
@Component
record OrderPublisher(MiniQTemplate miniQ) {
    long publish(String json) { return miniQ.send("orders", json); } // returns the offset
}
```

- The connection is created on the first `send`, so the application starts even when no broker is running. All sends share one connection.
- `send` does not retry. A failed publish may already have been stored, so a retry could duplicate it.
- After a connection failure, `send` throws `MiniQException` and the next `send` reconnects. A broker error such as `PAYLOAD_LIMIT` throws with an error code and keeps the connection.
- An invalid property value (blank host, port outside 1–65535, timeout below 1) fails startup. `miniq.enabled=false` registers no MiniQ beans.
- To consume messages through Spring, see [Listeners (preview)](#listeners-preview) below.

## Listeners (preview)

With the same starter dependency, annotate a method of any Spring bean with `@MiniQListener`:

```java
@Component
class OrderListener {
    @MiniQListener(topic = "orders")                    // server default ack timeout
    void onOrder(String payload) { /* the payload, unchanged */ }

    @MiniQListener(topic = "audit", ackTimeoutMs = 300)  // 100..300000 ms
    void onAudit(dev.miniq.client.Message message) { /* topic, offset, deliveryCount, payload */ }
}
```

- The method takes exactly one parameter, `String` (the payload) or `Message`. Any other signature, a static or private method, an invalid topic or an out-of-range `ackTimeoutMs` fails startup (for a `@Lazy` bean, the first fetch of that bean) with a message naming the bean and the method.
- The message is acknowledged when the method returns normally. If it throws, nothing is acknowledged and the broker redelivers it after the ack timeout with a higher `deliveryCount`.
- Delivery is at-least-once, so duplicates are possible and listeners must be idempotent. Each listener handles one message at a time; a listener slower than its ack timeout sees the message redelivered while it is still working.
- Each annotated method has its own connection. Connecting happens in the background, so the application starts with no broker running; after a failure or a lost connection the listener reconnects with backoff (`miniq.listener.reconnect-initial-ms=500`, doubling up to `miniq.listener.reconnect-max-ms=30000`, no jitter, reset after a successful subscribe).
- If the broker rejects a subscribe with an error code, that listener logs an error once and stops for good; the application and other listeners keep running.
- Each listener runs a non-daemon supervisor thread, so an application whose only work is listening (no web server) stays up until its context closes, for example on Ctrl+C or SIGTERM; closing the context ends those threads and the JVM can exit. A listener stopped for good by a rejected subscribe has no thread left, so once every listener has stopped that way, the listeners no longer keep the application running.
- A listener on a bean created after startup (for example a `@Lazy` bean fetched later) starts at once if the context is running; if the context is stopped it stays stopped until the context starts again, and if the context is closing it never starts. A listener that was running when the context stopped stays stopped for good: a later `start()` or `restart()` of the context does not restart it. Listeners are not paused: `pause()` and `restart()` leave running listeners running, and a `@Lazy` listener fetched while the context is paused starts at once. A listener on a prototype-scoped (or any non-singleton) bean is rejected with a message naming the bean and the method.

## Wire protocol cheat sheet

MiniQ uses UTF-8 text over TCP, with one LF-terminated command or response per line. The three client commands are:

| Line | Meaning |
|---|---|
| `PUBLISH <topic> <payload>` | Append a message; response is `OK <offset>`. |
| `SUBSCRIBE <topic> [ackTimeoutMs]` | Subscribe to a topic; response is `OK`, then messages may arrive. Timeout defaults to 5,000 ms. |
| `ACK <topic> <offset> <deliveryCount>` | Acknowledge the current delivery attempt; response is `OK`. |
| `MSG <topic> <offset> <deliveryCount> <payload>` | Broker-pushed message delivery. |
| `OK [offset]` | Successful command response. |
| `ERR <code> <message>` | Rejected command or broker error. |

Example session, matching [the protocol specification](docs/PROTOCOL.md):

```text
C: PUBLISH orders {"id":1,"status":"new"}
S: OK 0
C: SUBSCRIBE orders
S: OK
S: MSG orders 0 1 {"id":1,"status":"new"}
C: ACK orders 0 1
S: OK
```

## Delivery guarantee

MiniQ provides at-least-once delivery. A message can be delivered more than once if it is not acknowledged before the ack timeout or the consumer disconnects. Redelivery can happen after either event. Ordering is not guaranteed after redelivery: a later message may arrive before an older message is retried.

## Architecture and message states

```mermaid
flowchart LR
    P[Producer] -->|PUBLISH| L[MiniQ]
    subgraph MiniQ
        L --> TL[In-memory topic log with offsets]
        TL --> R[READY]
        R -->|dispatch| F[IN_FLIGHT]
        F -->|ACK| A[ACKED]
        F -->|ack timeout or disconnect| R
        T[Timeout thread] -->|deadline expires| R
    end
    F -->|MSG| C[Consumer]
    C -->|ACK| L
```

```mermaid
stateDiagram-v2
    [*] --> READY: PUBLISH accepted and offset assigned
    READY --> IN_FLIGHT: assigned and delivered
    IN_FLIGHT --> ACKED: matching ACK before deadline
    IN_FLIGHT --> READY: ack timeout or consumer disconnect
```

## Chaos demo

The chaos demo runs both Stage A and Stage B locally. Stage A kills a consumer and verifies at-least-once delivery. Stage B kills the broker during publishing, restarts it with the same data directory, and verifies every publish confirmed with `OK` against the receive and ACK logs. Run it with:

```sh
mvn -q -DskipTests package
scripts/chaos-demo.sh
```

One run reported `Stage B PASS (exit 0): published OK=402, received=403, duplicates=1, redeliveries=0, resurrected=none, recovered messages=402`. Counts vary because the broker is killed while publishing. The automated tests cover the default fsync mode and `EVERY_WRITE`; the max-in-flight-1,000 recovery variant uses a 30-second ACK deadline. See [docs/CHAOS.md](docs/CHAOS.md) for the acceptance rules and limits.

## Scope and limitations

MiniQ is single-node. Persistence is opt-in through `--data-dir`; the default remains in-memory. It supports exactly three commands: `PUBLISH`, `SUBSCRIBE`, and `ACK`. There is no authentication or consumer-group support. See [FUTURE.md](FUTURE.md) for planned work and [docs/](docs/) for design, protocol, and chaos documentation.

## Project layout

| Module | Purpose |
|---|---|
| `miniq-core` | In-memory broker, topics, delivery state, and timeout scheduling; no Spring dependency. |
| `miniq-server` | TCP server and line protocol; builds `miniq-server.jar`. |
| `miniq-client` | Plain-JDK TCP client with handler-based subscription and auto-ACK. |
| `miniq-chaos` | Process-based chaos demo tools and acceptance tests; builds `miniq-chaos.jar`. |
| `miniq-spring-boot-starter` | Spring Boot integration module. |
| `demo-producer` | Sample producer application. |
| `demo-consumer` | Sample consumer application. |
| `miniq-benchmark` | Benchmark module. |

## CI status

[![CI](https://github.com/<owner>/<repository>/actions/workflows/ci.yml/badge.svg)](https://github.com/<owner>/<repository>/actions/workflows/ci.yml) <!-- Replace <owner>/<repository> with the GitHub repository path. -->

## Demo

`demo-orders` (port 8081) publishes `OrderCreated` events with `MiniQTemplate`, and `demo-notification` (port 8082) consumes them with `@MiniQListener` and lists them at `GET /notifications`. See [docs/DEMO.md](docs/DEMO.md) for the commands to run the server, both apps and the curl calls.
