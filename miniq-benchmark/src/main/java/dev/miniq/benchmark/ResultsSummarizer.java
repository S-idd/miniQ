package dev.miniq.benchmark;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Turns {@code results.jsonl} (one record per run, written by {@link BenchmarkMain}) into Markdown tables.
 *
 * <p>Rules, all fixed:
 * <ul>
 *   <li>Only records with {@code "valid": true} enter the tables. Records with {@code valid: false} are listed in
 *       a separate section. A line that cannot be read is listed too, and the command exits with status 1.</li>
 *   <li>Runs are grouped by their <b>full parameter set</b> (the whole {@code params} object, including the requested
 *       {@code runs}). A group is called a cell.</li>
 *   <li>Each metric is aggregated across the valid runs of a cell with {@link Aggregate}: median, min, max
 *       (median of an even count is the mean of the two middle values). Cells show {@code median [min, max]}.</li>
 *   <li><b>Unit rule:</b> latencies are recorded in nanoseconds. They are shown in microseconds as
 *       {@code ns / 1000} (exactly {@link #NS_PER_US}), rounded half-up to one decimal place. Throughput is
 *       shown in messages/s with one decimal and MiB/s (2^20 bytes) with three.</li>
 *   <li>A cell with fewer valid runs than the requested {@code runs} is flagged INCOMPLETE.</li>
 *   <li>A latency cell is flagged SATURATED when, in any valid run of the cell, {@code late_sends} exceeds
 *       {@value #SATURATION_PERCENT}% of {@code sent_in_window} (exactly 1% is not saturated). Percentiles of a
 *       SATURATED cell include producer-side queueing and are not latency figures for that offered rate.</li>
 * </ul>
 */
public final class ResultsSummarizer {
    /** Nanoseconds per microsecond; the one conversion applied to latencies. */
    public static final double NS_PER_US = 1_000.0;
    /** A run is saturated when late_sends * 100 > sent_in_window * SATURATION_PERCENT. */
    public static final long SATURATION_PERCENT = 1;

    private static final String[] LATENCY_METRICS = {"p50_ns", "p95_ns", "p99_ns", "p999_ns", "max_ns"};
    private static final String[] LATENCY_HEADERS = {"p50 µs", "p95 µs", "p99 µs", "p99.9 µs", "max µs"};

    private ResultsSummarizer() { }

    /** Markdown output and the number of lines that could not be read. */
    public record Result(String markdown, int unreadableLines) { }

    private record Run(String runId, String scenario, Map<String, Object> params, boolean valid, String error,
                       Map<String, Object> metrics) { }

    public static void main(String[] args) throws IOException {
        if (args.length != 2 || !args[0].equals("--summarize")) {
            System.err.println("Usage: java -cp miniq-benchmark.jar " + ResultsSummarizer.class.getName()
                    + " --summarize <results.jsonl>");
            System.exit(2);
            return;
        }
        Path file = Path.of(args[1]);
        if (!Files.isRegularFile(file)) {
            System.err.println("results file not found: " + file);
            System.exit(2);
            return;
        }
        Result result = summarize(file.getFileName().toString(), Files.readAllLines(file, StandardCharsets.UTF_8));
        System.out.print(result.markdown());
        System.exit(result.unreadableLines() == 0 ? 0 : 1);
    }

    public static Result summarize(String sourceName, List<String> lines) {
        List<Run> runs = new ArrayList<>();
        List<String> unreadable = new ArrayList<>();
        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);
            if (line.isBlank()) continue;
            try {
                runs.add(readRun(line));
            } catch (RuntimeException bad) {
                unreadable.add("line " + (i + 1) + ": " + bad.getMessage());
            }
        }
        // Group by the full parameter set (canonical text, keys sorted).
        Map<String, List<Run>> validCells = new TreeMap<>();
        Map<String, Run> firstOfCell = new TreeMap<>();
        List<Run> invalid = new ArrayList<>();
        for (Run run : runs) {
            String key = canonical(run.params());
            firstOfCell.putIfAbsent(key, run);
            if (run.valid()) validCells.computeIfAbsent(key, k -> new ArrayList<>()).add(run);
            else invalid.add(run);
        }
        List<List<Run>> publish = new ArrayList<>();
        List<List<Run>> latency = new ArrayList<>();
        for (List<Run> cell : validCells.values()) {
            (cell.get(0).scenario().equals("publish") ? publish : latency).add(cell);
        }
        Comparator<List<Run>> order = Comparator
                .comparingLong((List<Run> c) -> num(c.get(0).params(), "payload_bytes"))
                .thenComparingLong(c -> num(c.get(0).params(), c.get(0).scenario().equals("publish") ? "connections" : "rate_per_s"))
                .thenComparingInt(c -> modeRank(str(c.get(0).params(), "server_mode")))
                .thenComparing(c -> canonical(c.get(0).params()));
        publish.sort(order);
        latency.sort(order);

        StringBuilder md = new StringBuilder();
        md.append("# MiniQ benchmark summary\n\n");
        md.append("Source: `").append(sourceName).append("`\n\n");
        md.append(String.format(Locale.ROOT, "Records: %d read, %d valid, %d invalid, %d unreadable.%n%n",
                runs.size(), runs.size() - invalid.size(), invalid.size(), unreadable.size()));
        md.append("Cell values are `median [min, max]` over the valid runs of the cell (median of an even count is the mean of\n")
                .append("the two middle values). Latency percentiles are nearest-rank. Latency unit rule: microseconds = nanoseconds / 1000,\n")
                .append("rounded half-up to one decimal. Throughput: messages/s one decimal, MiB/s (2^20 bytes) three decimals.\n")
                .append("INCOMPLETE = fewer valid runs than requested. SATURATED = in at least one valid run `late_sends` exceeded 1% of\n")
                .append("`sent_in_window` (the offered rate was not sustained; the percentiles then include producer-side queueing).\n\n");

        md.append("## Publish throughput (closed loop)\n\n");
        if (publish.isEmpty()) {
            md.append("none\n\n");
        } else {
            md.append("| payload B | connections | server mode | warmup ms | measure ms | heap | max-in-flight | valid/requested | messages/s | MiB/s | flags |\n");
            md.append("|---:|---:|---|---:|---:|---|---:|---:|---|---|---|\n");
            for (List<Run> cell : publish) {
                Map<String, Object> p = cell.get(0).params();
                Aggregate msgs = aggregate(cell, "messages_per_s");
                Aggregate mib = aggregate(cell, "mib_per_s");
                md.append("| ").append(num(p, "payload_bytes"))
                        .append(" | ").append(num(p, "connections"))
                        .append(" | ").append(str(p, "server_mode"))
                        .append(" | ").append(num(p, "warmup_ms"))
                        .append(" | ").append(num(p, "measure_ms"))
                        .append(" | ").append(str(p, "server_heap"))
                        .append(" | ").append(num(p, "max_in_flight"))
                        .append(" | ").append(cell.size()).append('/').append(num(p, "runs"))
                        .append(" | ").append(cellText(msgs, 1, 1.0))
                        .append(" | ").append(cellText(mib, 3, 1.0))
                        .append(" | ").append(incompleteFlag(cell)).append(" |\n");
            }
            md.append('\n');
        }

        md.append("## Latency (open loop, receive time minus intended send time)\n\n");
        if (latency.isEmpty()) {
            md.append("none\n\n");
        } else {
            md.append("| payload B | rate/s | server mode | warmup ms | measure ms | heap | max-in-flight | valid/requested | late sends / sent in window |");
            for (String h : LATENCY_HEADERS) md.append(' ').append(h).append(" |");
            md.append(" flags |\n");
            md.append("|---:|---:|---|---:|---:|---|---:|---:|---:|---|---|---|---|---|---|\n");
            for (List<Run> cell : latency) {
                Map<String, Object> p = cell.get(0).params();
                long late = 0, sent = 0;
                boolean saturated = false;
                for (Run run : cell) {
                    long l = num(run.metrics(), "late_sends"), s = num(run.metrics(), "sent_in_window");
                    late += l;
                    sent += s;
                    saturated |= isSaturated(l, s);
                }
                md.append("| ").append(num(p, "payload_bytes"))
                        .append(" | ").append(num(p, "rate_per_s"))
                        .append(" | ").append(str(p, "server_mode"))
                        .append(" | ").append(num(p, "warmup_ms"))
                        .append(" | ").append(num(p, "measure_ms"))
                        .append(" | ").append(str(p, "server_heap"))
                        .append(" | ").append(num(p, "max_in_flight"))
                        .append(" | ").append(cell.size()).append('/').append(num(p, "runs"))
                        .append(" | ").append(late).append(" / ").append(sent);
                for (String metric : LATENCY_METRICS) {
                    md.append(" | ").append(cellText(aggregate(cell, metric), 1, NS_PER_US));
                }
                String flags = (saturated ? "SATURATED" : "") + (saturated && cell.size() < num(p, "runs") ? " " : "")
                        + incompleteFlag(cell);
                md.append(" | ").append(flags).append(" |\n");
            }
            md.append('\n');
        }

        md.append("## Invalid runs (excluded from the tables above)\n\n");
        if (invalid.isEmpty()) {
            md.append("none\n\n");
        } else {
            md.append("| run id | scenario | payload B | connections or rate/s | server mode | error |\n|---|---|---:|---:|---|---|\n");
            for (Run run : invalid) {
                Map<String, Object> p = run.params();
                md.append("| ").append(cellEscape(run.runId()))
                        .append(" | ").append(run.scenario())
                        .append(" | ").append(num(p, "payload_bytes"))
                        .append(" | ").append(num(p, run.scenario().equals("publish") ? "connections" : "rate_per_s"))
                        .append(" | ").append(str(p, "server_mode"))
                        .append(" | ").append(cellEscape(run.error() == null ? "(no error text)" : run.error())).append(" |\n");
            }
            md.append('\n');
            List<String> withoutValid = new ArrayList<>();
            for (Map.Entry<String, Run> e : firstOfCell.entrySet()) {
                if (!validCells.containsKey(e.getKey())) withoutValid.add(describe(e.getValue()));
            }
            if (!withoutValid.isEmpty()) {
                md.append("Cells with no valid run (absent from the tables): ").append(String.join("; ", withoutValid)).append("\n\n");
            }
        }

        if (!unreadable.isEmpty()) {
            md.append("## Unreadable lines\n\n");
            for (String u : unreadable) md.append("- ").append(cellEscape(u)).append('\n');
            md.append('\n');
        }
        return new Result(md.toString(), unreadable.size());
    }

    /** True when more than {@value #SATURATION_PERCENT}% of the sends in the window were late. */
    static boolean isSaturated(long lateSends, long sentInWindow) {
        return lateSends * 100 > sentInWindow * SATURATION_PERCENT;
    }

    private static String incompleteFlag(List<Run> cell) {
        long requested = num(cell.get(0).params(), "runs");
        return cell.size() < requested ? "INCOMPLETE" : "";
    }

    /** {@code median [min, max]}, every value divided by {@code divisor}, with {@code decimals} decimal places. */
    private static String cellText(Aggregate a, int decimals, double divisor) {
        String f = "%." + decimals + "f";
        return String.format(Locale.ROOT, f + " [" + f + ", " + f + "]", a.median() / divisor, a.min() / divisor, a.max() / divisor);
    }

    private static Aggregate aggregate(List<Run> cell, String metric) {
        double[] values = new double[cell.size()];
        for (int i = 0; i < values.length; i++) values[i] = dbl(cell.get(i).metrics(), metric);
        return Aggregate.of(values);
    }

    private static Run readRun(String line) {
        Map<String, Object> record = asObject(MiniJson.parse(line), "record");
        Map<String, Object> params = asObject(record.get("params"), "params");
        String scenario = str(params, "scenario");
        if (!scenario.equals("publish") && !scenario.equals("latency")) throw new IllegalArgumentException("unknown scenario " + scenario);
        num(params, "payload_bytes");
        num(params, scenario.equals("publish") ? "connections" : "rate_per_s");
        num(params, "runs");
        num(params, "warmup_ms");
        num(params, "measure_ms");
        num(params, "max_in_flight");
        str(params, "server_mode");
        str(params, "server_heap");
        if (!(record.get("valid") instanceof Boolean valid)) throw new IllegalArgumentException("missing boolean valid");
        Object error = record.get("error");
        Object runId = record.get("run_id");
        Map<String, Object> metrics = record.get("metrics") == null ? Map.of() : asObject(record.get("metrics"), "metrics");
        if (valid) {
            if (scenario.equals("publish")) {
                dbl(metrics, "messages_per_s");
                dbl(metrics, "mib_per_s");
            } else {
                for (String m : LATENCY_METRICS) dbl(metrics, m);
                num(metrics, "late_sends");
                num(metrics, "sent_in_window");
            }
        }
        return new Run(runId == null ? "(no run_id)" : runId.toString(), scenario, params, valid,
                error == null ? null : error.toString(), metrics);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asObject(Object value, String what) {
        if (value instanceof Map<?, ?> map) return (Map<String, Object>) map;
        throw new IllegalArgumentException(what + " is not a JSON object");
    }

    private static double dbl(Map<String, Object> map, String key) {
        if (map.get(key) instanceof Double d) return d;
        throw new IllegalArgumentException("missing number " + key);
    }

    private static long num(Map<String, Object> map, String key) {
        double d = dbl(map, key);
        if (d != Math.rint(d)) throw new IllegalArgumentException(key + " is not an integer");
        return (long) d;
    }

    private static String str(Map<String, Object> map, String key) {
        if (map.get(key) instanceof String s) return s;
        throw new IllegalArgumentException("missing string " + key);
    }

    private static int modeRank(String mode) {
        return switch (mode) {
            case "memory" -> 0;
            case "NONE" -> 1;
            case "EVERY_WRITE" -> 2;
            default -> 3;
        };
    }

    private static String canonical(Map<String, Object> params) {
        return new TreeMap<>(params).toString();
    }

    private static String describe(Run run) {
        Map<String, Object> p = run.params();
        return run.scenario() + " payload=" + num(p, "payload_bytes") + " "
                + (run.scenario().equals("publish") ? "connections=" + num(p, "connections") : "rate=" + num(p, "rate_per_s"))
                + " mode=" + str(p, "server_mode");
    }

    private static String cellEscape(String s) {
        return s.replace("|", "\\|").replace("\r", " ").replace("\n", " ");
    }
}
