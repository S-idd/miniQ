# MiniQ benchmarks

This document describes the benchmark harness in `miniq-benchmark` and the runner `scripts/bench.sh`.
It does not compare MiniQ with any other system.

## Method

**Separate processes.** The broker under test is the packaged `miniq-server/target/miniq-server.jar`, started by the
harness as its own JVM (`ProcessBuilder`) with `--port 0`. The harness waits for the `MINIQ_READY port=<n>` line on stdout
(deadline `--ready-timeout-ms`, default 30 s) and connects to that port. Each run gets a fresh server process and, in
data-dir modes, a fresh data directory that is deleted after the run. The server is destroyed in a `finally` block (then
forcibly after 5 s), and a JVM shutdown hook does the same, including deleting the data directory, when the harness gets
SIGTERM or SIGINT, where `finally` blocks do not run. SIGKILL cannot be covered (see Known limitations); for that case
`scripts/bench.sh` refuses to start while a `miniq-server.jar` process is running. Server stderr goes to `bench-results/logs/<run-id>-server.log`. The load generator (producers and
consumer) runs in the harness JVM, so the JIT and GC activity of the server and the generator are kept separate.

**Scenario A, publish throughput (closed loop).** `--connections N` producer connections (one platform thread each)
publish a fixed ASCII payload of `--payload-bytes` bytes to topic `bench`. MiniQ allows one outstanding command per
connection, so each thread sends the next `PUBLISH` only after the previous `OK <offset>`. A warmup window
(`--warmup-ms`) is followed by a measurement window (`--measure-ms`); only publishes whose `OK` arrives at a time `t` with
`windowStart <= t < windowEnd` are counted (`WindowCounter`). Reported: messages/s and MiB/s (2^20 bytes) over the
measurement window, plus the total published including warmup.

**Scenario B, end-to-end latency at a fixed offered rate (open loop).** One producer connection publishes at
`--rate` messages/s; one consumer connection in the same JVM subscribes with auto-ACK and a 60 s ACK timeout. Message `i`
has the intended send time `start + floor(i * 1e9 / rate)` (`PacingSchedule`), computed from the start time and the rate,
never from the previous send. The producer waits for that time with `LockSupport.parkNanos` (or sends at once if it is
already behind). Each payload is `"<seq> <intendedNanos> <actualNanos> "` followed by ASCII `x` filler up to the payload
size. The consumer takes `System.nanoTime()` when its handler runs. Both clocks are the same JVM's `System.nanoTime()`.
**Latency = receive time − intended send time**, so a stall that delays later sends is included in their latency
(no coordinated omission). Only first deliveries of messages whose intended time is in the measurement window are sampled.
Reported: count, p50, p95, p99, p99.9, max (nanoseconds), and:

- `lost`: publishes that got `OK` but were not received within `--drain-ms` (default 10 s) after the last send;
- `duplicates`: deliveries of a sequence number that was already received;
- `late_sends`: messages in the window that the producer sent more than 1 ms after their intended time. A large count
  means the offered rate was not sustained; the latencies then include the queueing this caused.

A run is marked `valid: false` (and the runner exits non-zero) if any publish or subscribe fails, a message is lost or
duplicated, there are no samples, or the server process died during the run.

**Statistics.** Percentiles use the nearest-rank method: for `n` sorted values, percentile `p` (0 < p ≤ 100) is the value
at 1-based rank `ceil(p * n / 100)`, computed in exact decimal arithmetic; p100 is the maximum (`Percentiles`). Across
`--runs` repetitions the harness prints median, min and max of the headline metric (messages/s for A, p99 for B); the median
of an even count is the mean of the two middle values (`Aggregate`).

**Parameters.** `--payload-bytes` (64 to 65,521: the server's 65,536-byte line limit minus `PUBLISH bench ` and LF),
`--warmup-ms`, `--measure-ms`, `--rate` (B), `--connections` (A), `--server-mode memory|NONE|EVERY_WRITE` (no data dir, or
`--data-dir` with `--fsync NONE` or `--fsync EVERY_WRITE`, the two modes the server offers), `--runs`,
`--max-in-flight` (server flag, default 16 like the server), `--server-heap` (server `-Xmx`, default `2g`).
The server's ACK timeout flag is left at its default; the latency consumer sets its own 60 s timeout on `SUBSCRIBE`.

**Output.** One JSON line per run appended to `bench-results/results.jsonl` with: `run_id`, `timestamp`, `git_commit`
(with `-dirty` if the tree had changes), the full parameter set, the environment (OS, CPU model, core count, RAM, JDK),
the exact server command line, the generator JVM, `valid`, `error`, and the metrics. A human summary goes to stdout.

## How to run

Requires Maven running on Java 21. If your default JDK is not 21, set `JAVA_HOME` for the command only.

```sh
JAVA_HOME=/path/to/jdk-21 scripts/bench.sh quick           # about 20 s; smoke check, not a result
JAVA_HOME=/path/to/jdk-21 scripts/bench.sh full --dry-run  # print the Day 23 matrix commands
JAVA_HOME=/path/to/jdk-21 scripts/bench.sh full            # the Day 23 matrix (long)
JAVA_HOME=/path/to/jdk-21 scripts/bench.sh headline --dry-run   # print the headline invocations
JAVA_HOME=/path/to/jdk-21 scripts/bench.sh headline        # the headline matrix (see below)
```

The script checks that both `mvn` and `java` are Java 21 and (except for `--dry-run`) that no java process with
`miniq-server.jar` on its command line is running, in which case it prints the pids and the `kill` command. A harness
that is still running matches too (its `--server-jar` argument names the jar), so two matrices cannot overlap. It then
prints the environment, builds the two jars with
`mvn -q -pl miniq-server,miniq-benchmark -am -DskipTests package`, then runs the harness. SIGINT (Ctrl-C) or SIGTERM sent to the script stops the harness and the matrix; the script sends
the harness SIGTERM in both cases and exits with 130 or 143. A single invocation:

```sh
java -jar miniq-benchmark/target/miniq-benchmark.jar --scenario latency --rate 1000 --payload-bytes 1024 \
  --warmup-ms 10000 --measure-ms 30000 --server-mode NONE --runs 5 --git-commit "$(git rev-parse HEAD)"
```

`java -jar miniq-benchmark/target/miniq-benchmark.jar` with no arguments prints all options. Results go to
`bench-results/` (git-ignored); set `BENCH_OUT` to change it for the script.

## Headline matrix and summarizer

`scripts/bench.sh headline` runs exactly the non-comment lines of `scripts/headline-matrix.txt`, one harness invocation
(three runs) per line; `--dry-run` prints them. A real headline run refuses to start on a dirty git tree, because every
result records the commit hash. The file starts with the machine's RAM, the server heap setting and the sizing rules, and
each cell has a comment line with the pilot rate it was sized from.

**Sizing.** The broker keeps every message: in memory mode in the server heap, in data-dir modes up to 256 MiB of payload per
server process (ACKed messages count too). On the 8 GiB benchmark machine every invocation sets `--server-heap 1g`; memory
mode counts each retained message as payload bytes plus 200 bytes and keeps the total below 400 MiB; data-dir modes keep
the total payload below 200 MiB. The total is `(warmup + measure + drain) seconds x max(pilot-observed or offered rate) x bytes
per message x 1.3`. The rates come from one short pilot run per cell (warmup 2 s, measure 5 s, or shorter where even that
would break the rules), written to a separate directory (`bench-results/pilot`) and not reported as results. A cell whose
measure window would have to be under 5 s is skipped; the matrix file lists each skipped cell with its reason.

**Summarizer.** After a run, `results.jsonl` is turned into Markdown tables with

```sh
java -cp miniq-benchmark/target/miniq-benchmark.jar dev.miniq.benchmark.ResultsSummarizer --summarize bench-results/results.jsonl
```

- Only records with `valid: true` enter the tables. Invalid runs are listed in their own section; a line that cannot be
  read is listed too and makes the command exit with status 1.
- Runs are grouped by their full parameter set (the `params` object, including the requested `runs`). Each cell shows
  `median [min, max]` over its valid runs, computed with `Aggregate` (median of an even count is the mean of the two
  middle values).
- Latency unit rule: the harness records nanoseconds; the tables show microseconds as `ns / 1000`, rounded half-up to one
  decimal. Throughput is shown in messages/s (one decimal) and MiB/s (three decimals).
- A cell with fewer valid runs than the requested `runs` is flagged `INCOMPLETE`.
- A latency cell is flagged `SATURATED` when `late_sends` exceeds 1% of `sent_in_window` in at least one of its valid runs
  (exactly 1% does not). The percentiles of such a cell include producer-side queueing and are not latency figures for the
  offered rate. Note that `late_sends` counts sends more than 1 ms behind their intended time, so scheduler or timer jitter
  on the machine can also raise it at low rates, not only a saturated broker.

## What is measured and what is not

- One MiniQ node on one machine over loopback TCP. No network, no replication, no partitions.
- The load generator and the broker share the same CPU cores, memory and OS scheduler. Numbers describe this pair
  on this machine, not the broker alone.
- Scenario A measures the closed-loop rate of synchronous publishes (one request at a time per connection), which is
  bounded by round-trip time. It does not measure consumer throughput.
- Scenario B measures publish → delivery to the consumer's handler, including client-side dispatch. It does not
  include the ACK round trip; ACKs are sent but not timed.
- Only the default line limit and the server flags listed above are varied. ACK timeout, segment size and the
  payload cap are server defaults.

## Known limitations

- **SIGKILL of the harness.** `kill -9` (or the OS out-of-memory killer) gives the harness no chance to run any code, so
  the server child keeps running and listening, and in data-dir modes `data-<run-id>` stays in the output directory.
  Stop the server with `kill <pid>` and delete the directory by hand. `scripts/bench.sh` refuses to start while such a
  server is running; a direct `java -jar` invocation does not check. A leftover data directory is not detected.
- **Interrupted runs.** A run cut short by SIGTERM or SIGINT may or may not append a record to `results.jsonl`; if it
  does, the record has `valid: false`.
- **Payload cap in data-dir modes.** With `--data-dir`, the broker accepts at most 256 MiB of payload in total (ACKed
  messages count too). A long Scenario A run with large payloads can reach it; the publish then fails with
  `PAYLOAD_LIMIT` and the run is marked invalid. Choose `--measure-ms` and payload size so that the total stays below
  the cap.
- **Memory growth in memory mode.** The in-memory broker keeps every message, so a long run at a high rate grows the
  server heap until `-Xmx` is reached. If the server dies, the run is marked invalid.
- **EVERY_WRITE saturates easily.** Every publish and ACK is forced to disk under the per-topic lock. If the offered rate
  in Scenario B is higher than the broker can sustain, `late_sends` approaches the message count and latencies grow
  over the run (the open loop reports this instead of hiding it). Such a run shows the broker is saturated; it is not a
  latency figure for that rate.
- Clocks: `System.nanoTime()` resolution and `parkNanos` wake-up jitter (tens of microseconds on typical OSes) set the
  lowest latencies that can be measured.
- No CPU pinning, no isolation from other processes, no control of CPU frequency scaling or thermal throttling
  (especially on laptops).
- Fresh server per run, but the generator JVM is warmed only by the warmup window of each invocation.
- At the end of a latency run the last auto-ACK may still be in flight when the consumer closes; the client then
  logs an `autoAck failed ... client is closed` warning. It does not affect the measurement.

## Results

No numbers are published yet. Day 23 part 1 added the summarizer, the sizing pilot (not a result) and the headline matrix;
the measurement and its write-up follow in part 2. Numbers from smoke runs and pilots were only used to check that the
harness works and to size the matrix.
