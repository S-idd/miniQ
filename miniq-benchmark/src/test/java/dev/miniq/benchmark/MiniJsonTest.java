package dev.miniq.benchmark;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MiniJsonTest {

    @Test
    void parsesWhatJsonLineWrites() {
        String line = new JsonLine().put("s", "a\"b\\c\nd\u0001").put("n", 42L).put("d", 1.5e7).put("t", true).putNull("z")
                .put("o", new JsonLine().put("k", "v")).put("a", List.of("x", "y")).toString();
        Object parsed = MiniJson.parse(line);
        assertThat(parsed).isInstanceOf(Map.class);
        Map<?, ?> map = (Map<?, ?>) parsed;
        assertThat(map.get("s")).isEqualTo("a\"b\\c\nd\u0001");
        assertThat(map.get("n")).isEqualTo(42.0);
        assertThat(map.get("d")).isEqualTo(1.5e7);
        assertThat(map.get("t")).isEqualTo(true);
        assertThat(map.containsKey("z")).isTrue();
        assertThat(map.get("z")).isNull();
        assertThat(map.get("o")).isEqualTo(Map.of("k", "v"));
        assertThat(map.get("a")).isEqualTo(List.of("x", "y"));
    }

    @Test
    void parsesNumbersWithExponentAndSign() {
        assertThat(MiniJson.parse("[1.2E4, -3, 0.5e-1, 7]")).isEqualTo(List.of(12000.0, -3.0, 0.05, 7.0));
    }

    @Test
    void parsesUnicodeEscapeAndWhitespace() {
        assertThat(MiniJson.parse(" { \"k\" : \"\\u00e9\\t\" } ")).isEqualTo(Map.of("k", "é\t"));
    }

    @Test
    void rejectsMalformedInput() {
        for (String bad : List.of("", "{", "{\"a\":}", "{\"a\":1,}", "[1,]", "{\"a\":1} x", "{'a':1}", "{\"a\":\"b}",
                "{\"a\":1,\"a\":2}", "tru", "{\"a\":\"\\q\"}", "-", "{\"a\":\"\\u12\"}")) {
            assertThatThrownBy(() -> MiniJson.parse(bad)).as(bad).isInstanceOf(IllegalArgumentException.class);
        }
    }
}
