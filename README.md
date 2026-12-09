# MiniQ

MiniQ is a single-node message broker for local development and testing. Clients talk to it over TCP with a line-based text protocol of exactly three commands (`PUBLISH`, `SUBSCRIBE`, `ACK`), and it delivers each message at least once, redelivering it when it is not acknowledged before its ack timeout. Messages are kept in memory by default; with `--data-dir` each topic is stored in an append-only log on disk, with the fsync mode `NONE` or `EVERY_WRITE`. The repository also contains a plain-JDK Java client and a Spring Boot starter with `MiniQTemplate` for publishing and `@MiniQListener` for consuming.

> **Security:** the broker has no authentication and no TLS and listens on all network interfaces. Use it only on a trusted local machine. See [Security](#security).

## Status

This README describes the code at the git tag `v0.3`. The module versions in the poms are still `0.1.0-SNAPSHOT` and the Docker images are tagged `:dev`; the tag identifies the release. See [docs/RELEASE-NOTES-v0.3.md](docs/RELEASE-NOTES-v0.3.md).

## Requirements and build

Maven must run on **JDK 21**; check with `mvn -version`. If Maven picks another JDK, set `JAVA_HOME` for that one command. From the repository root:

```sh
mvn clean verify                 # build and run all tests
mvn -q -DskipTests package       # build the jars only
```

| Module | Purpose |
|---|---|
| `miniq-core` | Broker, topics, delivery state, timeout scheduling and the optional on-disk log; no Spring dependency. |
| `miniq-server` | TCP server and line protocol; builds `miniq-server.jar`. |
| `miniq-client` | Plain-JDK TCP client with handler-based subscription and auto-ACK. |
| `miniq-spring-boot-starter` | Spring Boot auto-configuration: `MiniQTemplate` and `@MiniQListener`. |
| `miniq-chaos` | Process-based chaos demo tools and acceptance tests; builds `miniq-chaos.jar`. |
| `miniq-benchmark` | Benchmark harness and results summarizer; see [docs/BENCHMARKS.md](docs/BENCHMARKS.md). |
| `demo-orders` | Demo service that publishes `OrderCreated` events (port 8081). |
| `demo-notification` | Demo service that consumes them with `@MiniQListener` (port 8082). |
| `demo-e2e` | End-to-end tests of the two demo services against a broker. |
| `demo-producer`, `demo-consumer` | Placeholder modules from the initial skeleton. |

## Run the broker

```sh
java -jar miniq-server/target/miniq-server.jar
```

The server prints `MINIQ_READY port=<port>` on stdout when it is listening. With `--data-dir`, it first prints a `MINIQ_RECOVERED ...` line with the recovery counts on stderr.

| Flag | Default | Meaning |
|---|---|---|
| `--port <0..65535>` | `7070` | TCP port; `0` picks a free port, which the ready line reports. |
| `--max-in-flight <positive>` | `16` | Maximum unacknowledged deliveries per subscriber. |
| `--ack-timeout-ms <100..300000>` | `5000` | Ack timeout for subscriptions that do not set their own. |
| `--data-dir <path>` | none | Store topic logs in this directory. Without it, messages stay in memory and do not survive a restart. |
| `--fsync NONE\|EVERY_WRITE` | `NONE` | Durability mode; requires `--data-dir`. |

```sh
java -jar miniq-server/target/miniq-server.jar --port 7070 --data-dir ./miniq-data --fsync NONE
```

Publish one message from a shell (bash):

```sh
exec 3<>/dev/tcp/127.0.0.1/7070; printf 'PUBLISH orders item-42\n' >&3; head -n 1 <&3; exec 3<&-
```

The reply is `OK <offset>`, for example `OK 0` for the first message of the topic.

### Persistence

Persistence is opt-in. Pass `--data-dir <path>` to store topic logs on disk. `--fsync NONE|EVERY_WRITE` selects the durability mode and defaults to `NONE`. With `NONE`, completed writes survive broker `kill -9` but are not promised to survive power loss. Without `--data-dir`, the broker writes nothing to disk.

`NONE` does not promise power-loss durability. `EVERY_WRITE` forces each record and best-effort syncs parent directories when files are created; it cannot promise survival of failed devices or filesystems that do not honor flush requests. Persistence does not provide replication, backup, or protection from disk failure. See [docs/PERSISTENCE.md](docs/PERSISTENCE.md).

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
In memory mode the topic log lives in the heap; with --data-dir it is an append-only file (see docs/PERSISTENCE.md).


```mermaid
stateDiagram-v2
    [*] --> READY: PUBLISH accepted and offset assigned
    READY --> IN_FLIGHT: assigned and delivered
    IN_FLIGHT --> ACKED: matching ACK before deadline
    IN_FLIGHT --> READY: ack timeout or consumer disconnect
```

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

The subscription handler receives each `Message`; `autoAck=true` acknowledges it after the handler returns successfully. Start the server first; its default port is 7070.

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

## Demos

`demo-orders` (port 8081) publishes `OrderCreated` events with `MiniQTemplate`, and `demo-notification` (port 8082) consumes them with `@MiniQListener` and lists them at `GET /notifications`. See [docs/DEMO.md](docs/DEMO.md) for the commands to run the server, both apps and the curl calls.

### Chaos demo

The chaos demo runs both Stage A and Stage B locally. Stage A kills a consumer and verifies at-least-once delivery. Stage B kills the broker during publishing, restarts it with the same data directory, and verifies every publish confirmed with `OK` against the receive and ACK logs. Run it with:

```sh
mvn -q -DskipTests package
scripts/chaos-demo.sh
```

Counts vary because the broker is killed while publishing. The automated tests cover the default fsync mode and `EVERY_WRITE`; the max-in-flight-1,000 recovery variant uses a 30-second ACK deadline. See [docs/CHAOS.md](docs/CHAOS.md) for the acceptance rules, limits and a recorded run.

## Docker

The broker and both demo services can run as a local Docker Compose stack. From the repository root:

```sh
docker compose up --build
scripts/docker-smoke.sh
```

The first command builds the images and starts the stack; the second builds the images and checks the stack in its own compose project. Read [docs/DOCKER.md](docs/DOCKER.md) first: it covers the security notes, flags, data volume, clean-up and what was tested.

## Benchmarks

Selected cells from the generated results in [docs/BENCHMARKS.md](docs/BENCHMARKS.md), payload 128 B. Each value is `median [min, max]` over three runs, copied as printed there. Publish is closed-loop with 1 connection; latency is open-loop at an offered rate of 1000 messages/s, in microseconds from the intended send time to receipt in the consumer's handler.

| Payload 128 B | memory | NONE | EVERY_WRITE |
|---|---|---|---|
| Publish, messages/s | 21890.2 [21706.0, 22300.6] | 19634.8 [19500.5, 19837.3] | 252.7 [252.3, 252.8] |
| Latency p50 µs | 383.4 [379.0, 386.9] | 395.7 [394.0, 396.9] | no figure |
| Latency p99 µs | 432.8 [432.5, 445.5] | 469.9 [458.9, 528.9] | no figure |
| Latency p99.9 µs | 6152.1 [4989.5, 7052.8] | 5703.2 [4250.3, 6041.3] | no figure |
| Latency max µs | 12044.3 [11506.6, 12517.1] | 11365.4 [8551.3, 14034.8] | no figure |

- One machine (Apple A18 Pro, 8 GiB, macOS), loopback TCP; the harness and the broker share the CPU. The results are from the date and commit stated in docs/BENCHMARKS.md.
- There is no latency figure for `EVERY_WRITE`: its cells were dropped (see "The EVERY_WRITE latency decision" in BENCHMARKS.md).
- In these 1000 messages/s rows, p99.9 and max are much larger than p99.
- The latency rows at 200 messages/s are flagged `SATURATED` by the harness rule and should not be read as broker latency.
- Everything else (other payloads, 4 connections, method and caveats) is in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Security

- **The broker has NO authentication and no TLS.** Anyone who can open a TCP connection to it can publish, subscribe and acknowledge.
- **It listens on all network interfaces.** Use it only on a trusted local machine, and do not expose its port to a network.
- The Docker setup publishes every port on `127.0.0.1` only, and **that must stay so**. See [docs/DOCKER.md](docs/DOCKER.md#security).

## Known limits

- **Line limit.** A request line is at most 65,536 bytes including its LF, so the largest payload is 65,526 bytes minus the length of the topic name (`Topic.validatePayload` in `miniq-core`; [docs/PROTOCOL.md](docs/PROTOCOL.md)). The figure 65,521 in BENCHMARKS.md is this limit for the topic `bench`.
- **Payload budget with `--data-dir`.** At most 256 MiB of payload per data directory. Acknowledged messages count, and recovery counts the stored messages again at startup, so a restart does not free the budget; further publishes get `ERR PAYLOAD_LIMIT` ([docs/DOCKER.md](docs/DOCKER.md#data-and-limits), [docs/PERSISTENCE.md](docs/PERSISTENCE.md)).
- **Memory mode** keeps every message in the Java heap ([docs/DOCKER.md](docs/DOCKER.md#data-and-limits)).
- **Single node.** No replication, no clustering, no consumer groups; exactly three commands ([AGENTS.md](AGENTS.md)).
- **Platforms tested.** The benchmark and Docker runs were on macOS arm64 only; amd64 images were not tested, and no CI job builds the Docker images ([docs/BENCHMARKS.md](docs/BENCHMARKS.md), [docs/DOCKER.md](docs/DOCKER.md#what-was-tested)).
- **KNOWN ISSUE in v0.3: near-maximum payloads.** The broker's `MSG` line adds the offset and delivery count to the header (`ResponseFormatter.msg`), and the v0.3 Java client reads lines of at most 65,536 bytes (`MiniQClient.readFrame`). For a payload near the maximum, once the offset or the delivery count has two digits the `MSG` line exceeds that limit, the client closes its connection and the message is redelivered. v0.3 is affected; the fix (a larger inbound line bound in the client) is on main after the v0.3 tag. Recorded in [FUTURE.md](FUTURE.md).

See [FUTURE.md](FUTURE.md) for planned work and follow-ups.

## Documentation

- [docs/PROTOCOL.md](docs/PROTOCOL.md): wire protocol and error codes.
- [docs/DESIGN.md](docs/DESIGN.md): design decisions.
- [docs/PERSISTENCE.md](docs/PERSISTENCE.md): on-disk format, fsync modes and recovery.
- [docs/CHAOS.md](docs/CHAOS.md): chaos acceptance tests.
- [docs/DEMO.md](docs/DEMO.md), [docs/DOCKER.md](docs/DOCKER.md), [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## CI status

[![CI](https://github.com/S-idd/miniQ/actions/workflows/ci.yml/badge.svg)](https://github.com/S-idd/miniQ/actions/workflows/ci.yml)
