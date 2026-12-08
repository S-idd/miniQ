# MiniQ v0.3 release notes

The git tag `v0.3` identifies this release. The module versions in the poms are still `0.1.0-SNAPSHOT`, and the Docker
images are tagged `:dev`. Nothing is published to a registry or deployed.

## What v0.3 contains

v0.3 covers the work since the project start up to and including Day 24. Pull request numbers refer to
[github.com/S-idd/miniQ](https://github.com/S-idd/miniQ/pulls?q=is%3Apr+is%3Amerged).

### Broker and persistence

- Single-node broker with exactly three commands (`PUBLISH`, `SUBSCRIBE`, `ACK`) over a line-based TCP text protocol,
  at-least-once delivery through ack timeout and redelivery, competing consumers per topic (Days 1–8b, v0.1).
- Opt-in persistence with `--data-dir`: append-only segment logs per topic with CRC validation and torn-tail repair,
  startup recovery of offsets and ACK state, a 256 MiB payload budget, and fsync modes `NONE` and `EVERY_WRITE`
  (#1, #2, #3, #4, #7, #8, #9).
- Deterministic outbound backpressure on the server (#10) and the `MINIQ_RECOVERED` startup marker before
  `MINIQ_READY` (#11).

### Java client

- Plain-JDK TCP client with request/reply handling, a bounded message dispatcher and auto-ACK (Day 9).
- `MiniQClient.isClosed()` and `awaitClosed(timeout, unit)` (#15); deterministic dispatcher overflow test (#13).

### Spring Boot starter and `@MiniQListener`

- Auto-configuration with validated `miniq.*` properties and `MiniQTemplate` for publishing over a lazily connecting,
  shared connection (#14).
- `@MiniQListener` with one connection and one supervisor thread per listener, ack on normal return, background
  connecting with capped backoff and lifecycle handling for lazy beans (#16).
- Spring Boot's BOM now manages the JUnit version (#19).

### Demos and end-to-end tests

- `demo-orders` and `demo-notification`: an order service that publishes `OrderCreated` events and a notification
  service that consumes them (#17); see [DEMO.md](DEMO.md).
- `demo-e2e`: end-to-end tests for the happy path, ordering, a backlog, a notification restart, a malformed event and a
  broker outage (#18).

### Chaos tests

- Stage A (consumer crash, v0.1) and Stage B (broker crash and recovery with `--data-dir`, default and `EVERY_WRITE`)
  as separate-process JUnit tests and `scripts/chaos-demo.sh` (#12); see [CHAOS.md](CHAOS.md).

### Benchmark harness and first results

- `miniq-benchmark`: closed-loop publish throughput and open-loop end-to-end latency against a broker in its own
  process, `scripts/bench.sh` (#20).
- Results summarizer, headline matrix and the first results on one macOS arm64 machine, with the raw records in
  `docs/benchmark-data/` (#21). For the figures and their caveats see [BENCHMARKS.md](BENCHMARKS.md).

### Docker packaging

- Images `miniq-server:dev`, `miniq-demo-orders:dev` and `miniq-demo-notification:dev`, a compose stack that publishes
  ports on `127.0.0.1` only, and `scripts/docker-smoke.sh` (#22); see [DOCKER.md](DOCKER.md).

## Build and run

```sh
mvn clean verify                                     # on JDK 21
java -jar miniq-server/target/miniq-server.jar       # prints MINIQ_READY port=7070
java -jar miniq-server/target/miniq-server.jar --data-dir ./miniq-data --fsync EVERY_WRITE
docker compose up --build                            # broker and demos on 127.0.0.1
scripts/docker-smoke.sh                              # builds and checks the Docker stack
```

## Security

The broker has no authentication and no TLS and listens on all network interfaces. Use it only on a trusted local
machine. The Docker setup publishes ports on `127.0.0.1` only, and that must stay so.

## Known limitations

- A request line is at most 65,536 bytes including its LF, so the largest payload is 65,526 bytes minus the length of
  the topic name (`Topic.validatePayload`).
- With `--data-dir`, at most 256 MiB of payload per data directory. Acknowledged messages count, and recovery counts the
  stored messages again, so a restart does not free the budget.
- Memory mode keeps every message in the Java heap.
- Single node, no replication.
- The benchmark and Docker runs were on macOS arm64 only; amd64 was not tested, and no CI job builds the Docker images.
- Known issue: a near-maximum payload produces a `MSG` line longer than the Java client's 65,536-byte read limit once the
  offset or the delivery count has two digits; the client then closes its connection and the message is redelivered
  (`ResponseFormatter.msg`, `MiniQClient.readFrame`). Found by static analysis and not run; recorded in
  [FUTURE.md](../FUTURE.md) with the other follow-ups.

## Verification

- CI runs `mvn clean verify` on every pull request (`.github/workflows/ci.yml`).
- CI (mvn clean verify) ran on every pull request. Pull requests #16 to #22 (Days 19 to 24) were also checked by an
  independent review gate before merging, which re-derived the changed-file list, the CI test counts and the merged
  tree hash; the Day 25 pull request goes through the same gate.
- The benchmark runs ([BENCHMARKS.md](BENCHMARKS.md)) and the Docker build and smoke test ([DOCKER.md](DOCKER.md)) were
  run on macOS arm64 only.
