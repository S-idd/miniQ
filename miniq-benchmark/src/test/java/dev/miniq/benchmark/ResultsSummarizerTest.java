package dev.miniq.benchmark;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fixture records use hand-chosen numbers; every expected cell below was worked out by hand (see the comments).
 * All fixtures use warmup 1000 ms, measure 3000 ms, heap 1g and max-in-flight 16, so a row starts with
 * {@code | payload | connections-or-rate | mode | 1000 | 3000 | 1g | 16 | valid/requested |}.
 */
class ResultsSummarizerTest {

    // ---------- fixture builders ----------

    private static JsonLine params(String scenario, int payload, long connectionsOrRate, String mode, int runs) {
        JsonLine p = new JsonLine().put("scenario", scenario).put("payload_bytes", payload)
                .put("warmup_ms", 1000L).put("measure_ms", 3000L);
        if (scenario.equals("latency")) p.put("rate_per_s", connectionsOrRate);
        else p.put("connections", connectionsOrRate);
        return p.put("server_mode", mode).put("runs", runs).put("max_in_flight", 16).put("server_heap", "1g").put("drain_ms", 10_000L);
    }

    private static String publish(String id, boolean valid, String error, int payload, int conns, String mode, int runs,
                                  double msgsPerS, double mibPerS) {
        return new JsonLine().put("run_id", id).put("run", 1).put("git_commit", "abc")
                .put("params", params("publish", payload, conns, mode, runs))
                .put("valid", valid).put("error", error)
                .put("metrics", new JsonLine().put("messages_per_s", msgsPerS).put("mib_per_s", mibPerS)).toString();
    }

    private static String latency(String id, boolean valid, int payload, int rate, String mode, int runs,
                                  long p50, long p95, long p99, long p999, long max, long late, long sent) {
        return new JsonLine().put("run_id", id).put("run", 1).put("git_commit", "abc")
                .put("params", params("latency", payload, rate, mode, runs))
                .put("valid", valid).putNull("error")
                .put("metrics", new JsonLine().put("sent_in_window", sent).put("late_sends", late)
                        .put("p50_ns", p50).put("p95_ns", p95).put("p99_ns", p99).put("p999_ns", p999).put("max_ns", max)).toString();
    }

    private static String md(String... lines) {
        return ResultsSummarizer.summarize("results.jsonl", List.of(lines)).markdown();
    }

    /** The text of one section, from its heading to the next heading. */
    private static String section(String markdown, String headingStart) {
        int from = markdown.indexOf("## " + headingStart);
        assertThat(from).as("section " + headingStart).isGreaterThanOrEqualTo(0);
        int to = markdown.indexOf("\n## ", from + 1);
        return to < 0 ? markdown.substring(from) : markdown.substring(from, to);
    }

    private static String row(String section, String prefix) {
        List<String> hits = section.lines().filter(l -> l.startsWith(prefix)).toList();
        assertThat(hits).as("rows starting with " + prefix + " in\n" + section).hasSize(1);
        return hits.get(0);
    }

    // ---------- tests ----------

    @Test
    void oddRunCountUsesTheMiddleValueNotTheMean() {
        // msgs 1000, 9000, 2000 -> sorted 1000, 2000, 9000: median 2000 (the mean would be 4000), min 1000, max 9000.
        // MiB 1.5, 9.5, 2.5 -> median 2.5, min 1.5, max 9.5.
        String out = md(
                publish("a1", true, null, 1024, 1, "memory", 3, 1000, 1.5),
                publish("a2", true, null, 1024, 1, "memory", 3, 9000, 9.5),
                publish("a3", true, null, 1024, 1, "memory", 3, 2000, 2.5));
        assertThat(row(section(out, "Publish"), "| 1024 | 1 | memory"))
                .isEqualTo("| 1024 | 1 | memory | 1000 | 3000 | 1g | 16 | 3/3 | 2000.0 [1000.0, 9000.0] | 2.500 [1.500, 9.500] |  |");
    }

    @Test
    void evenRunCountUsesTheMeanOfTheMiddleTwo() {
        // msgs 100, 200, 300, 1000: median (200 + 300) / 2 = 250 (the mean would be 400), min 100, max 1000.
        // MiB 0.5, 1, 1.5, 5: median (1 + 1.5) / 2 = 1.25.
        String out = md(
                publish("b1", true, null, 128, 4, "NONE", 4, 300, 1.5),
                publish("b2", true, null, 128, 4, "NONE", 4, 1000, 5),
                publish("b3", true, null, 128, 4, "NONE", 4, 100, 0.5),
                publish("b4", true, null, 128, 4, "NONE", 4, 200, 1));
        assertThat(row(section(out, "Publish"), "| 128 | 4 | NONE"))
                .isEqualTo("| 128 | 4 | NONE | 1000 | 3000 | 1g | 16 | 4/4 | 250.0 [100.0, 1000.0] | 1.250 [0.500, 5.000] |  |");
    }

    @Test
    void invalidRunIsExcludedFromTheTableAndListedSeparately() {
        // The invalid run (100000 msg/s) must not move the cell: valid runs 1000 and 3000 -> median 2000, min 1000, max 3000.
        String out = md(
                publish("ok1", true, null, 1024, 1, "memory", 3, 1000, 1),
                publish("bad", false, "server process died | oops", 1024, 1, "memory", 3, 100_000, 100),
                publish("ok2", true, null, 1024, 1, "memory", 3, 3000, 3));
        String table = section(out, "Publish");
        assertThat(row(table, "| 1024 | 1 | memory"))
                .isEqualTo("| 1024 | 1 | memory | 1000 | 3000 | 1g | 16 | 2/3 | 2000.0 [1000.0, 3000.0] | 2.000 [1.000, 3.000] | INCOMPLETE |");
        assertThat(table).doesNotContain("100000").doesNotContain("bad");
        String invalid = section(out, "Invalid runs");
        assertThat(row(invalid, "| bad |"))
                .isEqualTo("| bad | publish | 1024 | 1 | memory | server process died \\| oops |");
        assertThat(out).contains("Records: 3 read, 2 valid, 1 invalid, 0 unreadable.");
    }

    @Test
    void cellMissingARunIsFlaggedIncompleteWithTheCount() {
        String out = md(
                publish("c1", true, null, 8192, 1, "EVERY_WRITE", 3, 500, 4),
                publish("c2", true, null, 8192, 1, "EVERY_WRITE", 3, 700, 6));
        // two valid runs of three requested: median (500 + 700) / 2 = 600
        assertThat(row(section(out, "Publish"), "| 8192 | 1 | EVERY_WRITE"))
                .isEqualTo("| 8192 | 1 | EVERY_WRITE | 1000 | 3000 | 1g | 16 | 2/3 | 600.0 [500.0, 700.0] | 5.000 [4.000, 6.000] | INCOMPLETE |");
    }

    @Test
    void cellWithOnlyInvalidRunsIsNotInTheTablesButIsNamed() {
        String out = md(publish("only", false, "boom", 128, 1, "memory", 3, 5, 5));
        assertThat(section(out, "Publish")).contains("none");
        assertThat(section(out, "Invalid runs")).contains("| only | publish | 128 | 1 | memory | boom |")
                .contains("Cells with no valid run (absent from the tables): publish payload=128 connections=1 mode=memory");
    }

    @Test
    void latencyPercentilesAreAggregatedAndConvertedToMicroseconds() {
        // p50 ns 100000, 300000, 200000 -> median 200000 ns = 200.0 us [100.0, 300.0]
        // p95 ns 400000, 500000, 450000 -> 450.0 us [400.0, 500.0]
        // p99 ns 1000000, 3000000, 2000000 -> 2000.0 us [1000.0, 3000.0]
        // p99.9 ns 5000000, 7000000, 6000000 -> 6000.0 us [5000.0, 7000.0]
        // max ns 9000000, 11000000, 30000000 -> median 11000000 ns = 11000.0 us (the mean would be 16666.7) [9000.0, 30000.0]
        // late sends 0 of 1000, three runs -> "0 / 3000"
        String out = md(
                latency("l1", true, 1024, 1000, "memory", 3, 100_000, 400_000, 1_000_000, 5_000_000, 9_000_000, 0, 1000),
                latency("l2", true, 1024, 1000, "memory", 3, 300_000, 500_000, 3_000_000, 7_000_000, 11_000_000, 0, 1000),
                latency("l3", true, 1024, 1000, "memory", 3, 200_000, 450_000, 2_000_000, 6_000_000, 30_000_000, 0, 1000));
        assertThat(row(section(out, "Latency"), "| 1024 | 1000 | memory"))
                .isEqualTo("| 1024 | 1000 | memory | 1000 | 3000 | 1g | 16 | 3/3 | 0 / 3000 | 200.0 [100.0, 300.0] | 450.0 [400.0, 500.0]"
                        + " | 2000.0 [1000.0, 3000.0] | 6000.0 [5000.0, 7000.0] | 11000.0 [9000.0, 30000.0] |  |");
    }

    @Test
    void unitConversionDividesByOneThousandAndRoundsHalfUpToOneDecimal() {
        // p50 ns 1234 and 1266 (two runs): min 1.234 -> 1.2, max 1.266 -> 1.3, median (1234 + 1266) / 2 = 1250 ns = 1.25 us -> 1.3 (half up).
        // Other metrics are 2000, 3000, 4000, 5000 ns = 2.0, 3.0, 4.0, 5.0 us in both runs.
        String out = md(
                latency("u1", true, 128, 200, "NONE", 2, 1234, 2000, 3000, 4000, 5000, 0, 600),
                latency("u2", true, 128, 200, "NONE", 2, 1266, 2000, 3000, 4000, 5000, 0, 600));
        assertThat(row(section(out, "Latency"), "| 128 | 200 | NONE"))
                .isEqualTo("| 128 | 200 | NONE | 1000 | 3000 | 1g | 16 | 2/2 | 0 / 1200 | 1.3 [1.2, 1.3] | 2.0 [2.0, 2.0]"
                        + " | 3.0 [3.0, 3.0] | 4.0 [4.0, 4.0] | 5.0 [5.0, 5.0] |  |");
    }

    @Test
    void lateSendsAboveOnePercentFlagTheCellSaturated() {
        // 11 late of 1000 sent = 1.1% > 1%
        String out = md(latency("s1", true, 128, 5000, "EVERY_WRITE", 1, 1000, 2000, 3000, 4000, 5000, 11, 1000));
        assertThat(row(section(out, "Latency"), "| 128 | 5000 | EVERY_WRITE")).endsWith("| 5.0 [5.0, 5.0] | SATURATED |")
                .contains("| 11 / 1000 |");
    }

    @Test
    void exactlyOnePercentLateIsNotSaturated() {
        String out = md(latency("s2", true, 128, 1000, "memory", 1, 1000, 2000, 3000, 4000, 5000, 10, 1000));
        assertThat(row(section(out, "Latency"), "| 128 | 1000 | memory")).endsWith("| 5.0 [5.0, 5.0] |  |");
        assertThat(ResultsSummarizer.isSaturated(10, 1000)).isFalse();
        assertThat(ResultsSummarizer.isSaturated(11, 1000)).isTrue();
        assertThat(ResultsSummarizer.isSaturated(0, 1000)).isFalse();
        assertThat(ResultsSummarizer.isSaturated(1, 99)).isTrue();
    }

    @Test
    void oneSaturatedRunSaturatesTheCellAndIncompleteIsReportedToo() {
        // run 1 is fine (0 of 1000), run 2 is saturated (50 of 1000); only 2 of 3 requested runs are valid.
        String out = md(
                latency("m1", true, 1024, 200, "NONE", 3, 1000, 2000, 3000, 4000, 5000, 0, 1000),
                latency("m2", true, 1024, 200, "NONE", 3, 1000, 2000, 3000, 4000, 5000, 50, 1000));
        assertThat(row(section(out, "Latency"), "| 1024 | 200 | NONE"))
                .contains("| 2/3 | 50 / 2000 |").endsWith("| SATURATED INCOMPLETE |");
    }

    @Test
    void invalidLatencyRunNeverEntersTheLatencyTable() {
        String out = md(
                latency("v1", true, 128, 200, "memory", 2, 1000, 2000, 3000, 4000, 5000, 0, 600),
                latency("v2", false, 128, 200, "memory", 2, 999_000_000, 999_000_000, 999_000_000, 999_000_000, 999_000_000, 600, 600));
        String table = section(out, "Latency");
        assertThat(row(table, "| 128 | 200 | memory")).contains("| 1/2 | 0 / 600 |").endsWith("| INCOMPLETE |");
        assertThat(table).doesNotContain("999000.0");
        assertThat(section(out, "Invalid runs")).contains("| v2 | latency | 128 | 200 | memory |");
    }

    @Test
    void runsAreGroupedByTheFullParameterSet() {
        // Same payload, connections and mode, but a different measure window: two separate cells.
        String shortWindow = publish("g1", true, null, 1024, 1, "memory", 1, 1000, 1);
        String longWindow = publish("g2", true, null, 1024, 1, "memory", 1, 5000, 5).replace("\"measure_ms\":3000", "\"measure_ms\":9000");
        String out = md(shortWindow, longWindow);
        List<String> rows = section(out, "Publish").lines().filter(l -> l.startsWith("| 1024 | 1 | memory")).toList();
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0)).contains("| 1000 | 3000 |").contains("1000.0 [1000.0, 1000.0]");
        assertThat(rows.get(1)).contains("| 1000 | 9000 |").contains("5000.0 [5000.0, 5000.0]");
    }

    @Test
    void runsRequestedIsPartOfTheCellKey() {
        // Same payload, connections, mode, warmup, measure, heap and max-in-flight; only the requested runs differ.
        // Group A, runs=3: msgs 4000, 6000, 5000 -> sorted 4000, 5000, 6000: median 5000, min 4000, max 6000.
        //                  MiB 4, 6, 5 -> median 5, min 4, max 6. Valid/requested 3/3.
        // Group B, runs=2: msgs 100, 300 -> median (100 + 300) / 2 = 200, min 100, max 300.
        //                  MiB 1, 3 -> median 2, min 1, max 3. Valid/requested 2/2.
        // If the requested runs were ignored the five records would pool into one cell (5/3 or 5/2, median 4000.0).
        // Row order: payload, connections and mode are equal, so the tie-break is the canonical params text,
        // where "runs=2.0" sorts before "runs=3.0": group B first, then group A.
        String out = md(
                publish("k1", true, null, 2048, 2, "memory", 3, 4000, 4),
                publish("k2", true, null, 2048, 2, "memory", 2, 100, 1),
                publish("k3", true, null, 2048, 2, "memory", 3, 6000, 6),
                publish("k4", true, null, 2048, 2, "memory", 2, 300, 3),
                publish("k5", true, null, 2048, 2, "memory", 3, 5000, 5));
        String table = section(out, "Publish");
        List<String> rows = table.lines().filter(l -> l.matches("\\| \\d+ \\|.*")).toList();
        assertThat(rows).containsExactly(
                "| 2048 | 2 | memory | 1000 | 3000 | 1g | 16 | 2/2 | 200.0 [100.0, 300.0] | 2.000 [1.000, 3.000] |  |",
                "| 2048 | 2 | memory | 1000 | 3000 | 1g | 16 | 3/3 | 5000.0 [4000.0, 6000.0] | 5.000 [4.000, 6.000] |  |");
        assertThat(table).doesNotContain("5/3").doesNotContain("5/5").doesNotContain("5/2");
    }

    @Test
    void rowsAreSortedByPayloadThenConnectionsThenMode() {
        String out = md(
                publish("o1", true, null, 8192, 1, "memory", 1, 1, 1),
                publish("o2", true, null, 128, 4, "NONE", 1, 1, 1),
                publish("o3", true, null, 128, 4, "memory", 1, 1, 1),
                publish("o4", true, null, 128, 1, "EVERY_WRITE", 1, 1, 1));
        List<String> prefixes = section(out, "Publish").lines().filter(l -> l.matches("\\| \\d+ \\|.*"))
                .map(l -> l.substring(0, l.indexOf(" | 1000 |"))).toList();
        assertThat(prefixes).containsExactly("| 128 | 1 | EVERY_WRITE", "| 128 | 4 | memory", "| 128 | 4 | NONE", "| 8192 | 1 | memory");
    }

    @Test
    void unreadableLinesAreReportedAndCounted() {
        List<String> lines = new ArrayList<>();
        lines.add(publish("r1", true, null, 128, 1, "memory", 1, 10, 1));
        lines.add("");
        lines.add("not json");
        lines.add("{\"params\":{\"scenario\":\"publish\"},\"valid\":true}");
        ResultsSummarizer.Result result = ResultsSummarizer.summarize("x.jsonl", lines);
        assertThat(result.unreadableLines()).isEqualTo(2);
        assertThat(result.markdown()).contains("## Unreadable lines").contains("line 3:").contains("line 4:")
                .contains("Records: 1 read, 1 valid, 0 invalid, 2 unreadable.");
    }

    @Test
    void validRecordWithoutItsMetricsIsUnreadableNotAZero() {
        String noMetrics = "{\"run_id\":\"z\",\"params\":" + params("publish", 128, 1, "memory", 1) + ",\"valid\":true,\"error\":null,\"metrics\":{}}";
        ResultsSummarizer.Result result = ResultsSummarizer.summarize("x.jsonl", List.of(noMetrics));
        assertThat(result.unreadableLines()).isEqualTo(1);
        assertThat(section(result.markdown(), "Publish")).contains("none");
    }

    @Test
    void emptyInputPrintsNoneForEverySection() {
        String out = ResultsSummarizer.summarize("e.jsonl", List.of()).markdown();
        assertThat(out).contains("Records: 0 read, 0 valid, 0 invalid, 0 unreadable.");
        assertThat(section(out, "Publish")).contains("none");
        assertThat(section(out, "Latency")).contains("none");
        assertThat(section(out, "Invalid runs")).contains("none");
    }

    // ---------- command line ----------

    private record Run(int exit, String stdout, String stderr) { }

    private static Run runMain(Path dir, String... args) throws Exception {
        List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), ResultsSummarizer.class.getName()));
        command.addAll(List.of(args));
        Path out = dir.resolve("stdout.txt"), err = dir.resolve("stderr.txt");
        Process process = new ProcessBuilder(command).redirectOutput(out.toFile()).redirectError(err.toFile()).start();
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("summarizer did not exit within 60 s");
        }
        return new Run(process.exitValue(), Files.readString(out), Files.readString(err));
    }

    @Test
    void commandLineSummarizesAFile(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("results.jsonl");
        Files.write(file, List.of(
                publish("cl1", true, null, 1024, 1, "memory", 1, 1234.5, 1.25),
                publish("cl2", false, "failed", 1024, 4, "memory", 1, 1, 1)), StandardCharsets.UTF_8);
        Run run = runMain(dir, "--summarize", file.toString());
        assertThat(run.exit()).as(run.stderr()).isZero();
        assertThat(run.stdout()).contains("| 1024 | 1 | memory | 1000 | 3000 | 1g | 16 | 1/1 | 1234.5 [1234.5, 1234.5] | 1.250 [1.250, 1.250] |  |")
                .contains("| cl2 | publish | 1024 | 4 | memory | failed |");
    }

    @Test
    void commandLineExitsWithOneWhenALineIsUnreadable(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("results.jsonl");
        Files.write(file, List.of("garbage"), StandardCharsets.UTF_8);
        Run run = runMain(dir, "--summarize", file.toString());
        assertThat(run.exit()).isEqualTo(1);
        assertThat(run.stdout()).contains("## Unreadable lines");
    }

    @Test
    void commandLineRejectsBadUsageAndMissingFile(@TempDir Path dir) throws Exception {
        Run none = runMain(dir);
        assertThat(none.exit()).isEqualTo(2);
        assertThat(none.stderr()).contains("Usage:");
        Run missing = runMain(dir, "--summarize", dir.resolve("nope.jsonl").toString());
        assertThat(missing.exit()).isEqualTo(2);
        assertThat(missing.stderr()).contains("not found");
    }

    @Test
    void summarizesRecordsInTheExactFormatTheHarnessWrites() throws IOException {
        // A line produced the way BenchmarkMain does it, with a realistic double in exponent form and escaped text.
        String line = "{\"run_id\":\"2026-12-06T12-00-00Z-publish-r1\",\"run\":1,\"timestamp\":\"2026-12-06T12:00:03Z\",\"git_commit\":\"abc\","
                + "\"params\":{\"scenario\":\"publish\",\"payload_bytes\":128,\"warmup_ms\":2000,\"measure_ms\":5000,\"connections\":1,"
                + "\"server_mode\":\"memory\",\"runs\":1,\"max_in_flight\":16,\"server_heap\":\"1g\",\"drain_ms\":10000},"
                + "\"environment\":{\"os\":\"Mac \\\"OS\\\"\"},\"server_command\":[\"java\",\"-Xmx1g\"],\"generator_jvm\":\"java\","
                + "\"valid\":true,\"error\":null,\"metrics\":{\"measured_messages\":60000,\"measured_bytes\":7680000,"
                + "\"messages_per_s\":1.2E4,\"mib_per_s\":1.464843750E0}}";
        String out = md(line);
        assertThat(row(section(out, "Publish"), "| 128 | 1 | memory"))
                .isEqualTo("| 128 | 1 | memory | 2000 | 5000 | 1g | 16 | 1/1 | 12000.0 [12000.0, 12000.0] | 1.465 [1.465, 1.465] |  |");
    }
}
