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

Date: 2026-12-06 (local time UTC+05:30). All numbers in this section come from the summarizer applied to the committed raw
records `docs/benchmark-data/2026-12-06-macos-arm64.jsonl`, except the environment block and the control-run drift below.
Pilot runs used for sizing are not results and are not in the data file.

### Environment

| | |
|---|---|
| Machine | Apple A18 Pro, 6 cores, 8 GiB RAM (8589934592 bytes) |
| OS | macOS 26.5.2, aarch64 (`Darwin 25.5.0`) |
| JDK | Oracle 21.0.11+9-LTS-211 for broker and harness (Maven 3.9.16) |
| Broker | `miniq-server.jar` started by the harness as its own process, `-Xmx1g`, `--max-in-flight 16`, `--port 0`; data-dir modes add `--data-dir <fresh dir> --fsync NONE` or `--fsync EVERY_WRITE` |
| Code measured | git commit `d4361e084d506db22923eac20cdac36a99697361` (clean tree, recorded in every record) |
| Matrix run | 2026-12-06 13:03:52 to 13:24:13, on AC Power with the battery charging (pmset: 91% and charging at the start, 13:03:52; 99%, "finishing charge", at 13:22:47, still on AC Power), no thermal or performance warning recorded at the start, at five-minute intervals during the run, or afterwards |
| Rerun and control runs | 2026-12-06 13:28:39 to 13:31:25, on Battery Power (see "Reruns and drift") |
| Load | one machine, loopback TCP; harness and broker share the CPU and the 8 GiB of RAM |

Commands (run from the repository root; `JAVA_HOME` is set for the command only):

```sh
JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-21.jdk/Contents/Home scripts/bench.sh headline
```

This runs the 21 lines of `scripts/headline-matrix.txt` at the measured commit; `bench.sh` adds
`--server-jar miniq-server/target/miniq-server.jar --out bench-results --git-commit <commit>` to each line. The rerun and the two
control invocations were run directly with the same appended arguments:

```sh
java -jar miniq-benchmark/target/miniq-benchmark.jar --scenario latency --rate 200 --payload-bytes 1024 --server-mode memory --warmup-ms 5000 --measure-ms 15000 --runs 4 --server-heap 1g --drain-ms 10000
java -jar miniq-benchmark/target/miniq-benchmark.jar --scenario publish --connections 1 --payload-bytes 128 --server-mode memory --warmup-ms 5000 --measure-ms 15000 --runs 2 --server-heap 1g
java -jar miniq-benchmark/target/miniq-benchmark.jar --scenario latency --rate 200 --payload-bytes 128 --server-mode memory --warmup-ms 5000 --measure-ms 15000 --runs 2 --server-heap 1g --drain-ms 10000
```

The tables below are the output of
`java -cp miniq-benchmark/target/miniq-benchmark.jar dev.miniq.benchmark.ResultsSummarizer --summarize docs/benchmark-data/2026-12-06-macos-arm64.jsonl`,
pasted verbatim between the markers. Its own headings appear inside this section.

<!-- BEGIN GENERATED RESULTS -->
# MiniQ benchmark summary

Source: `2026-12-06-macos-arm64.jsonl`

Records: 71 read, 71 valid, 0 invalid, 0 unreadable.

Cell values are `median [min, max]` over the valid runs of the cell (median of an even count is the mean of
the two middle values). Latency percentiles are nearest-rank. Latency unit rule: microseconds = nanoseconds / 1000,
rounded half-up to one decimal. Throughput: messages/s one decimal, MiB/s (2^20 bytes) three decimals.
INCOMPLETE = fewer valid runs than requested. SATURATED = in at least one valid run `late_sends` exceeded 1% of
`sent_in_window` (the offered rate was not sustained; the percentiles then include producer-side queueing).

## Publish throughput (closed loop)

| payload B | connections | server mode | warmup ms | measure ms | heap | max-in-flight | valid/requested | messages/s | MiB/s | flags |
|---:|---:|---|---:|---:|---|---:|---:|---|---|---|
| 128 | 1 | memory | 5000 | 15000 | 1g | 16 | 2/2 | 22983.9 [22674.5, 23293.4] | 2.806 [2.768, 2.843] |  |
| 128 | 1 | memory | 5000 | 15000 | 1g | 16 | 3/3 | 21890.2 [21706.0, 22300.6] | 2.672 [2.650, 2.722] |  |
| 128 | 1 | NONE | 5000 | 15000 | 1g | 16 | 3/3 | 19634.8 [19500.5, 19837.3] | 2.397 [2.380, 2.422] |  |
| 128 | 1 | EVERY_WRITE | 5000 | 15000 | 1g | 16 | 3/3 | 252.7 [252.3, 252.8] | 0.031 [0.031, 0.031] |  |
| 128 | 4 | memory | 5000 | 15000 | 1g | 16 | 3/3 | 40646.9 [40190.3, 42657.3] | 4.962 [4.906, 5.207] |  |
| 128 | 4 | NONE | 5000 | 15000 | 1g | 16 | 3/3 | 35130.5 [34478.1, 35695.3] | 4.288 [4.209, 4.357] |  |
| 128 | 4 | EVERY_WRITE | 5000 | 15000 | 1g | 16 | 3/3 | 255.4 [253.6, 256.1] | 0.031 [0.031, 0.031] |  |
| 1024 | 1 | memory | 2000 | 12000 | 1g | 16 | 3/3 | 17781.2 [17717.3, 18804.7] | 17.364 [17.302, 18.364] |  |
| 1024 | 1 | NONE | 2000 | 7000 | 1g | 16 | 3/3 | 16286.0 [16268.1, 16351.9] | 15.904 [15.887, 15.969] |  |
| 1024 | 1 | EVERY_WRITE | 5000 | 15000 | 1g | 16 | 3/3 | 248.7 [248.5, 263.3] | 0.243 [0.243, 0.257] |  |
| 1024 | 4 | memory | 2000 | 5000 | 1g | 16 | 3/3 | 35951.2 [35922.4, 38432.6] | 35.109 [35.080, 37.532] |  |
| 1024 | 4 | EVERY_WRITE | 5000 | 15000 | 1g | 16 | 3/3 | 251.4 [250.5, 253.2] | 0.246 [0.245, 0.247] |  |
| 8192 | 1 | EVERY_WRITE | 5000 | 15000 | 1g | 16 | 3/3 | 235.7 [218.3, 236.8] | 1.841 [1.706, 1.850] |  |
| 8192 | 4 | EVERY_WRITE | 5000 | 15000 | 1g | 16 | 3/3 | 251.6 [250.1, 252.5] | 1.966 [1.954, 1.973] |  |

## Latency (open loop, receive time minus intended send time)

| payload B | rate/s | server mode | warmup ms | measure ms | heap | max-in-flight | valid/requested | late sends / sent in window | p50 µs | p95 µs | p99 µs | p99.9 µs | max µs | flags |
|---:|---:|---|---:|---:|---|---:|---:|---:|---|---|---|---|---|---|
| 128 | 200 | memory | 5000 | 15000 | 1g | 16 | 2/2 | 341 / 6000 | 1211.1 [1210.4, 1211.7] | 1355.6 [1317.2, 1394.0] | 1513.7 [1422.8, 1604.6] | 1991.7 [1616.4, 2367.0] | 2530.8 [1638.9, 3422.7] | SATURATED |
| 128 | 200 | memory | 5000 | 15000 | 1g | 16 | 3/3 | 411 / 9000 | 1212.6 [1208.5, 1214.2] | 1320.4 [1276.9, 1333.0] | 1448.2 [1399.9, 1457.3] | 1795.1 [1679.4, 2191.7] | 2718.4 [2314.0, 3864.3] | SATURATED |
| 128 | 200 | NONE | 5000 | 15000 | 1g | 16 | 3/3 | 377 / 9000 | 1238.0 [1233.0, 1239.9] | 1355.2 [1323.6, 1407.3] | 1465.1 [1458.9, 1528.5] | 1791.9 [1670.6, 1955.6] | 3342.1 [3012.0, 3856.9] | SATURATED |
| 128 | 1000 | memory | 5000 | 15000 | 1g | 16 | 3/3 | 127 / 45000 | 383.4 [379.0, 386.9] | 403.1 [401.2, 408.5] | 432.8 [432.5, 445.5] | 6152.1 [4989.5, 7052.8] | 12044.3 [11506.6, 12517.1] |  |
| 128 | 1000 | NONE | 5000 | 15000 | 1g | 16 | 3/3 | 125 / 45000 | 395.7 [394.0, 396.9] | 423.6 [419.7, 426.3] | 469.9 [458.9, 528.9] | 5703.2 [4250.3, 6041.3] | 11365.4 [8551.3, 14034.8] |  |
| 1024 | 200 | memory | 5000 | 15000 | 1g | 16 | 3/3 | 939 / 9000 | 1268.1 [1266.9, 1288.0] | 1393.1 [1362.3, 2186.5] | 1495.5 [1479.8, 2777.3] | 2122.8 [1903.0, 7801.0] | 6606.5 [4849.5, 13919.7] | SATURATED |
| 1024 | 200 | memory | 5000 | 15000 | 1g | 16 | 4/4 | 590 / 12000 | 1268.3 [1268.1, 1274.5] | 1395.2 [1362.5, 1462.9] | 1506.5 [1485.1, 1616.4] | 2235.2 [1833.3, 24778.2] | 4900.1 [4521.8, 38978.5] | SATURATED |
| 1024 | 200 | NONE | 5000 | 15000 | 1g | 16 | 3/3 | 335 / 9000 | 1315.8 [1310.7, 1317.6] | 1417.7 [1404.8, 1456.3] | 1548.1 [1529.4, 1570.8] | 1886.0 [1714.8, 2356.2] | 4745.3 [3048.8, 6058.6] | SATURATED |
| 1024 | 1000 | memory | 5000 | 15000 | 1g | 16 | 3/3 | 126 / 45000 | 434.4 [433.0, 436.8] | 460.3 [460.0, 465.1] | 507.0 [506.4, 507.8] | 4376.9 [4038.6, 4461.1] | 7820.9 [7294.3, 9261.1] |  |
| 1024 | 1000 | NONE | 5000 | 15000 | 1g | 16 | 3/3 | 161 / 45000 | 466.2 [462.3, 469.9] | 495.5 [491.5, 497.4] | 547.0 [540.3, 565.3] | 4608.3 [3943.3, 4789.3] | 6886.5 [6301.3, 7646.2] |  |

## Invalid runs (excluded from the tables above)

none

<!-- END GENERATED RESULTS -->

### How to read this

- **messages/s** is the number of `PUBLISH` commands per second whose `OK` arrived inside the measurement window, with the
  connections of the cell publishing in a closed loop (one outstanding command per connection). **MiB/s** is the payload
  bytes of those messages per second (2^20 bytes per MiB), without protocol overhead.
- **Latency** is the time from a message's intended send time to its receipt in the consumer's handler, in microseconds,
  at a fixed offered rate (open loop). `p50`, `p95`, `p99` and `p99.9` are nearest-rank percentiles; `max` is the largest
  sample. The ACK round trip is not timed.
- A cell shows `median [min, max]` over the valid runs of that cell (three runs unless the `valid/requested` column says
  otherwise). The median of an even number of runs is the mean of the middle two.
- The tables describe this broker and this load generator on one machine over loopback, with both sharing the CPU and
  the 8 GiB of RAM. The warmup and measure windows differ between rows where the sizing rules required it (columns
  `warmup ms` and `measure ms`); rows with different windows are separate cells.

### Cells not measured

Nine of the 30 cells in the original plan are not in the tables. Each skipped publish cell is listed with its reason at the
end of `scripts/headline-matrix.txt`.

- **Publish, payload 1024, 4 connections, NONE** and **publish, payload 8192, 1 and 4 connections, memory and NONE**
  (five cells): the measure window would have had to be under 5 s. The broker keeps every message: with `--data-dir` it
  accepts at most 256 MiB of payload per server process (ACKed messages count too), and in memory mode every message stays
  in the server heap, on a machine with 8 GiB of RAM. The sizing rules were: `--server-heap 1g` for every invocation;
  in memory mode each retained message counts as its payload plus 200 bytes and the total stays below 400 MiB; in data-dir
  modes the total payload stays below 200 MiB; the total is `(warmup + measure + drain) x rate x bytes per message x 1.3`,
  using the rate seen in one short pilot run per cell. A cell whose measure window would be under 5 s was skipped.
- **Latency, EVERY_WRITE** (four cells, payloads 128 and 1024 at 200 and 1000 messages/s): dropped; see the next section.

### The EVERY_WRITE latency decision

The matrix first had four `EVERY_WRITE` latency cells (payloads 128 and 1024, offered rates 200 and 1000 messages/s). In the
sizing pilots every send was late for all four. They were to be replaced by two cells at the highest of 50, 20 and 10
messages/s for which both payloads stayed within 1% late sends in a pilot (one run, warmup 2 s, measure 5 s). At each of
the three rates, more than 1% of the sends were late for both payloads, so no rate qualified and the `EVERY_WRITE` latency
cells were dropped. The pilot figures are in the header of `scripts/headline-matrix.txt`, labelled as pilots and not results.
The harness documentation above states that in this mode every publish and ACK is forced to disk under the per-topic lock,
and the latency scenario sends an ACK for each message. Why sends were still late at the lowest rates is possible
explanation, not tested: wake-up lateness at low rates (see the next section).
The tables therefore contain no latency figure for `EVERY_WRITE`.

### SATURATED and INCOMPLETE flags

`INCOMPLETE` marks a cell with fewer valid runs than requested; no cell in the tables has it, and the invalid-runs section
of the generated output reads "none". `SATURATED` is set by a fixed rule: in at least one valid run of the cell, more than
1% of the messages in the window were sent more than 1 ms after their intended time.

The latency rows with an offered rate of 200 messages/s and server mode memory or NONE (payloads 128 and 1024, including
the rerun and control rows described below) carry the flag; the rows at 1000 messages/s do not. In the table the `p50` cells
of the 200 messages/s rows are higher than the `p50` cells of the 1000 messages/s rows with the same payload and server
mode. Every valid run has zero lost and zero duplicate messages (a valid run requires it). The 1%-late rule flags the 200
messages/s rows, and their percentiles include whatever delayed those sends. Why sends are late at 200 messages/s and not
at 1000 messages/s is possible explanation, not tested: timer wake-up jitter when the harness thread sleeps longer between
sends, or CPU power-state behaviour when the machine is less busy. No experiment here separates these from other causes.
The flagged rows should not be read as the latency of the broker at that offered rate.

### Reruns and drift

- **Rerun.** The matrix row for latency, payload 1024, 200 messages/s, memory (three runs) had a p99 spread (max minus min,
  divided by the median) above the 20% rerun threshold. It was rerun once with identical parameters except `--runs 4`;
  the summarizer groups by the full parameter set, so it appears as its own row (`valid/requested` 4/4), next to the
  original row (3/3). Both rows are kept. No other cell exceeded the threshold in its headline metric (messages/s for
  publish, p99 for latency).
- **Control runs (drift check).** At the end, the first publish cell (payload 128, 1 connection, memory) and the first
  latency cell (payload 128, 200 messages/s, memory) were run again with `--runs 2`; they are the rows with
  `valid/requested` 2/2. Control median compared with the original 3/3 cell median, computed as
  (control median minus original median) divided by original median: messages/s +5.0%, p50 -0.1%, p99 +4.5%.
  These are differences between two cells of the tables above, computed from the committed data file.
- **Power state of the extra runs.** The machine was unplugged at 13:27:57, after the matrix run had finished (13:24:13)
  and before the rerun and control runs started (13:28:39). The 63 matrix runs were on AC Power; the 8 rerun and control
  runs were on Battery Power at full charge. Whether the power source affects these figures was not tested, so the drift
  above mixes a time difference and a power-source difference.

### Not claimed

- No durability guarantee beyond what the `NONE` and `EVERY_WRITE` fsync modes of the broker do; what the operating
  system does on `force()` (for example whether it reaches the storage medium) was not examined.
- No comparison with any other system.
- No network, multi-node, replicated or partitioned figures: one node, loopback TCP only.
- No claim about other hardware, other operating systems or other JDKs.
- No latency figure for `EVERY_WRITE`, and no figure for the skipped cells.
- Three runs per cell (two for the control rows) show the spread of those runs only; they are not a confidence interval.
- The single-run pilots that sized the matrix are not results.
