# Out-of-scope ideas

- A repair tool for inspecting and repairing MiniQ segment files after checksum failures.
- deliveryCounts and ackedOffsets grow without bound; consider compaction after v0.2 persistence is complete.
- BATCH fsync mode with a configurable interval; v0.2 implements only NONE and EVERY_WRITE.
- Consider a low-frequency `requeueExpired()` backstop sweep for missed deadline notifications; not built because periodic full scans conflict with the DelayQueue design.
- Optional per-subscriber delivery executor so a slow sink can never stall the timeout thread.
- Idle connection timeout for silent clients.
- Client write timeout (a blocked socket write holds the write lock).
- Outbound queue is bounded by line count (1,024), not bytes: a stalled connection can hold up to ~64 MiB. Bound by bytes.
- Cross-process lock for --data-dir (FileChannel.tryLock on a LOCK file, released by the OS on kill -9); today only one writer per directory per JVM is enforced.
- Release ACKed payloads from memory / compaction (the 256 MiB cap counts every payload ever published).
- Log a warning with the discarded byte count whenever recovery truncates a torn tail.
- Remove or test the redundant non-final torn-tail check in StorageRecovery.
- Actuator health indicator.
- JSON payload conversion.
- Opt-in retry policy with an idempotency warning.
- Metrics.
- Concurrency greater than 1 per listener.
- Error handler or dead-letter policy for listeners.
- Listener health indicator.

## Known issues and follow-ups after v0.3

- MSG frame overflow: a near-max PUBLISH payload produces a MSG line over 65,536 bytes once offset or deliveryCount has 2+ digits (ResponseFormatter.java lines 30-31 add the header without an outbound length check; MiniQClient.readFrame line 270 then closes the connection and the message is redelivered in a loop); candidate fix: raise the client inbound line bound to 65,536 + 40 bytes (two 19-digit numbers with their spaces), publish limits and protocol unchanged; add a test that sends a maximum payload at offset >= 10. Fixed after v0.3: client inbound line bound raised to 65,536 + 40 bytes; v0.3 itself is affected.
- The 256 MiB per-data-directory payload budget is never released on ACK and is recounted on recovery, so a long-lived Docker volume eventually refuses publishes.
- Benchmark harness: low-rate latency pacing shows late sends on macOS at 10 to 200 messages/s (possible explanation, not tested: timer wake-up jitter), so EVERY_WRITE latency has no figure; a hybrid spin-wait pacer could be tried.
- ResultsSummarizer: row tie-break compares parameter text, so runs=10 sorts before runs=2; ns to us rounding uses String.format %.1f instead of exact decimals; MiniJson accepts numbers JSON forbids.
- Docker: base images are not pinned by digest; the module list is hard-coded in both Dockerfiles; dependency:go-offline downloads more than packaging needs (cold-build fragility); no CI job builds or smoke-tests the images; amd64 untested; health check ports are fixed.
- Cleanup: malformed-payload WARN logs the raw payload; DemoEndToEndTest @AfterEach does not close the remaining apps if one close throws; E2eBroker.start failure in @BeforeEach causes an NPE in @AfterEach; the broker-outage test restarts on the same port (flaky risk); redundant junit-jupiter and assertj entries in the demo poms; assertj-bom import order (3.27.3 vs the Boot-managed 3.27.7); placeholder modules demo-producer and demo-consumer; stale Javadoc citing a junit 5.12.2 workaround; use Spring test slices in demo tests; no automated tests for SIGINT handling or scripts/bench.sh; docs/DEMO.md Linux JAVA_HOME path is untested and its nc note needs a check.
- Project docs: design decisions for the benchmark harness live in docs/BENCHMARKS.md and AGENTS.md wants them in docs/DESIGN.md.
