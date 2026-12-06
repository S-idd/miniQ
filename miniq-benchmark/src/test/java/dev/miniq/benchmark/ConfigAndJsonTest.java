package dev.miniq.benchmark;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfigAndJsonTest {

    @Test
    void defaults() {
        BenchmarkConfig c = BenchmarkConfig.parse(new String[] {"--scenario", "publish"});
        assertThat(c.scenario()).isEqualTo(BenchmarkConfig.Scenario.PUBLISH);
        assertThat(c.payloadBytes()).isEqualTo(1024);
        assertThat(c.connections()).isEqualTo(1);
        assertThat(c.serverMode()).isEqualTo(BenchmarkConfig.ServerMode.MEMORY);
        assertThat(c.runs()).isEqualTo(1);
        assertThat(c.maxInFlight()).isEqualTo(16);
        assertThat(c.outDir()).isEqualTo(Path.of("bench-results"));
    }

    @Test
    void parsesEveryOption() {
        BenchmarkConfig c = BenchmarkConfig.parse(new String[] {"--scenario", "latency", "--payload-bytes", "8192",
                "--warmup-ms", "0", "--measure-ms", "100", "--rate", "5000", "--connections", "4",
                "--server-mode", "EVERY_WRITE", "--runs", "3", "--max-in-flight", "64", "--server-heap", "512m",
                "--drain-ms", "7", "--ready-timeout-ms", "9", "--out", "o", "--server-jar", "s.jar", "--git-commit", "abc"});
        assertThat(c).isEqualTo(new BenchmarkConfig(BenchmarkConfig.Scenario.LATENCY, 8192, 0, 100, 5000, 4,
                BenchmarkConfig.ServerMode.EVERY_WRITE, 3, 64, "512m", 7, 9, Path.of("o"), Path.of("s.jar"), "abc"));
    }

    @Test
    void payloadLimitsFollowTheLineLimit() {
        assertThat(BenchmarkConfig.MAX_PAYLOAD_BYTES).isEqualTo(65_536 - "PUBLISH bench \n".length());
        BenchmarkConfig.parse(new String[] {"--scenario", "publish", "--payload-bytes", Integer.toString(BenchmarkConfig.MAX_PAYLOAD_BYTES)});
        assertThatThrownBy(() -> BenchmarkConfig.parse(new String[] {"--scenario", "publish", "--payload-bytes",
                Integer.toString(BenchmarkConfig.MAX_PAYLOAD_BYTES + 1)})).hasMessageContaining("--payload-bytes");
        assertThatThrownBy(() -> BenchmarkConfig.parse(new String[] {"--scenario", "publish", "--payload-bytes", "63"}))
                .hasMessageContaining("--payload-bytes");
    }

    @Test
    void rejectsInvalidInput() {
        String[][] bad = {
                {},
                {"--scenario", "throughput"},
                {"--scenario", "publish", "--rate", "0"},
                {"--scenario", "publish", "--rate", "abc"},
                {"--scenario", "publish", "--connections", "0"},
                {"--scenario", "publish", "--measure-ms", "99"},
                {"--scenario", "publish", "--warmup-ms", "-1"},
                {"--scenario", "publish", "--server-mode", "none"},
                {"--scenario", "publish", "--server-heap", "2gb"},
                {"--scenario", "publish", "--runs", "0"},
                {"--scenario", "publish", "--bogus", "1"},
                {"--scenario"},
                {"--scenario", "publish", "--git-commit", " "},
        };
        for (String[] args : bad) {
            assertThatThrownBy(() -> BenchmarkConfig.parse(args)).as(String.join(" ", args))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void serverCommandLine() {
        BenchmarkConfig mem = BenchmarkConfig.parse(new String[] {"--scenario", "publish", "--server-heap", "1g"});
        assertThat(ServerProcess.command(Path.of("java"), mem, null)).containsExactly(
                "java", "-Xmx1g", "-jar", "miniq-server/target/miniq-server.jar", "--port", "0", "--max-in-flight", "16");
        BenchmarkConfig disk = BenchmarkConfig.parse(new String[] {"--scenario", "publish", "--server-mode", "NONE"});
        assertThat(ServerProcess.command(Path.of("java"), disk, Path.of("d"))).endsWith("--data-dir", "d", "--fsync", "NONE");
        assertThatThrownBy(() -> ServerProcess.command(Path.of("java"), disk, null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void jsonEscapingAndTypes() {
        String json = new JsonLine()
                .put("s", "a\"b\\c\nd\te\u0001")
                .put("l", 42L)
                .put("d", 1.5)
                .put("nan", Double.NaN)
                .put("b", true)
                .put("s_null", (String) null)
                .putNull("n")
                .put("list", List.of("x", "y\""))
                .put("obj", new JsonLine().put("k", 1L))
                .toString();
        assertThat(json).isEqualTo("{\"s\":\"a\\\"b\\\\c\\nd\\te\\u0001\",\"l\":42,\"d\":1.5,\"nan\":null,\"b\":true,"
                + "\"s_null\":null,\"n\":null,\"list\":[\"x\",\"y\\\"\"],\"obj\":{\"k\":1}}");
        assertThat(json).doesNotContain("\n");
    }

    @Test
    void configJsonRecordsTheParameterSet() {
        String pub = BenchmarkConfig.parse(new String[] {"--scenario", "publish", "--connections", "4"}).toJson().toString();
        assertThat(pub).startsWith("{\"scenario\":\"publish\",\"payload_bytes\":1024,").contains("\"connections\":4")
                .doesNotContain("rate_per_s").contains("\"server_mode\":\"memory\"");
        String lat = BenchmarkConfig.parse(new String[] {"--scenario", "latency", "--rate", "250", "--server-mode", "NONE"})
                .toJson().toString();
        assertThat(lat).contains("\"rate_per_s\":250").contains("\"server_mode\":\"NONE\"").doesNotContain("connections");
    }

    @Test
    void environmentIsDetectedWithoutGuessing() {
        EnvironmentInfo env = EnvironmentInfo.detect();
        assertThat(env.cores()).isPositive();
        assertThat(env.jdk()).isNotBlank();
        assertThat(env.toJson().toString()).contains("\"cpu_model\":").contains("\"ram_bytes\":");
    }
}
