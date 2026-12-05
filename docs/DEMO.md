# Demo: orders → MiniQ → notification

Two small Spring Boot apps show MiniQ end to end:

| Module | Port | Role |
|---|---|---|
| `demo-orders` | 8081 | `POST /orders` validates the order, publishes an `OrderCreated` event to topic `orders` with `MiniQTemplate`, returns 202 with the `orderId` (400 for invalid input, 503 if the publish fails). |
| `demo-notification` | 8082 | `@MiniQListener(topic = "orders")` logs one `NOTIFY ...` line per event and keeps the last 50 in memory; `GET /notifications` returns them as JSON (oldest first). |

Everything runs locally. The demo needs Java 21, Maven and `curl`, and no Docker.

## Requirements

Maven commands must run on **JDK 21**; check with `mvn -version`. If Maven picks another JDK, set `JAVA_HOME` for that one command:

```sh
# macOS
JAVA_HOME=$(/usr/libexec/java_home -v 21) mvn -q -DskipTests package
# Linux (the path depends on the distribution; this one is Debian/Ubuntu on x86-64)
JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 mvn -q -DskipTests package
```

The `java -jar` commands below need Java 21 or newer.

## Run it

Run each step from the repository root, in its own terminal for steps 2–4.

**1. Build and start the MiniQ server** (in-memory, port 7070):

```sh
mvn -q -DskipTests package
java -jar miniq-server/target/miniq-server.jar
```

Expected: `MINIQ_READY port=7070`.

**2. Start the notification service:**

```sh
java -jar demo-notification/target/demo-notification.jar
```

**3. Start the orders service:**

```sh
java -jar demo-orders/target/demo-orders.jar
```

**4. Place an order:**

```sh
curl -i -X POST localhost:8081/orders \
  -H 'Content-Type: application/json' \
  -d '{"customer":"alice","item":"coffee beans","quantity":2}'
```

Actual output from a run on 2026-12-04:

```text
HTTP/1.1 202
Content-Type: application/json
Transfer-Encoding: chunked
Date: Fri, 04 Dec 2026 15:16:07 GMT

{"orderId":"e3ee63f1-eefb-4256-93c5-b39e4e450625"}
```

The orders log shows `Published order e3ee63f1-... to topic orders at offset 0` and the notification log shows:

```text
... INFO ... NotificationService : NOTIFY customer=alice: order e3ee63f1-eefb-4256-93c5-b39e4e450625 for 2 x coffee beans received
```

**5. See the notification:**

```sh
curl -s localhost:8082/notifications
```

Actual output:

```json
[{"orderId":"e3ee63f1-eefb-4256-93c5-b39e4e450625","customer":"alice","item":"coffee beans","quantity":2,"createdAt":"2026-12-04T15:16:07.508849Z","receivedAt":"2026-12-04T15:16:07.545995Z","message":"NOTIFY customer=alice: order e3ee63f1-eefb-4256-93c5-b39e4e450625 for 2 x coffee beans received"}]
```

Stop the three processes with Ctrl+C when done.

## Other things to try (also run for real)

- **Invalid input → 400**: `quantity` 0 returns `HTTP/1.1 400` and `{"error":"quantity must be at least 1"}`. Blank `customer`/`item`, a missing or non-numeric `quantity`, or a body that is not JSON also get 400.
- **Length limit → 400**: `customer` and `item` may be at most 100 characters after surrounding whitespace is stripped. Longer values return, for example, `{"error":"customer must be at most 100 characters"}`.
- **Malformed event → warning, listener keeps going**: `printf 'PUBLISH orders not-json\n' | nc -w 2 localhost 7070` prints `OK 1`. The notification log shows `WARN ... Ignoring malformed orders payload (StreamReadException): not-json`, the message is acknowledged rather than redelivered, and the next order is notified as usual. This example needs `nc` (netcat); without it, the end-to-end test below covers the same case over a plain socket.
- **Broker down → 503**: stop the server and POST again. You get `HTTP/1.1 503` and `{"error":"message broker unavailable, order not accepted"}`. The orders app does not retry; the next request reconnects.

## Run the end-to-end test

From the repository root, on JDK 21 (see Requirements):

```sh
mvn -pl demo-e2e -am verify
```

`demo-e2e` runs an in-process broker and both apps on random free ports, so it does not collide with a running demo. It covers the happy path, ordering, a backlog, a notification restart, a malformed event and a broker outage. Use `verify` (or `install`), not `test`: the module depends on jars that are built in the `package` phase. `-am` also runs the tests of the modules it depends on.

## Configuration

Both apps read the broker address from `miniq.host` / `miniq.port` in their `application.yml` (default `localhost:7070`). Override at launch with `--miniq.port=7171` or `MINIQ_PORT=7171`. The notification app can start before the broker: its listener connects in the background and retries with backoff (`miniq.listener.*`).

## Design notes

- `OrderCreated(orderId, customer, item, quantity, createdAt)` is copied into both apps on purpose. There is no shared module yet, so keep the two copies in sync.
- The payload is compact JSON from Jackson, which escapes newlines inside strings, so it is always a single protocol line.
- The orders app never retries a failed publish: per `MiniQTemplate`, the broker may already have stored it. Any `MiniQException` maps to 503.
- The notification listener always returns normally, so the message is acknowledged. A malformed payload is logged and dropped rather than redelivered forever. Delivery is at-least-once, so a redelivered event whose `orderId` is still among the last 50 is ignored.
- The `NOTIFY` log line shows control characters in `customer`/`item` as `_`; the stored notification keeps the original text.
- Each demo app also builds a plain `-lib` jar, used only by `demo-e2e`; run the apps from the jars without that suffix.
