package dev.miniq.benchmark;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Minimal ordered JSON object writer producing one line (no dependency on a JSON library). */
public final class JsonLine {
    private final Map<String, String> fields = new LinkedHashMap<>();

    public JsonLine put(String key, String value) { fields.put(key, value == null ? "null" : quote(value)); return this; }

    public JsonLine put(String key, long value) { fields.put(key, Long.toString(value)); return this; }

    /** NaN and infinities are written as null, which JSON requires. */
    public JsonLine put(String key, double value) {
        fields.put(key, Double.isFinite(value) ? Double.toString(value) : "null");
        return this;
    }

    public JsonLine put(String key, boolean value) { fields.put(key, Boolean.toString(value)); return this; }

    public JsonLine putNull(String key) { fields.put(key, "null"); return this; }

    public JsonLine put(String key, JsonLine nested) { fields.put(key, nested.toString()); return this; }

    public JsonLine put(String key, List<String> values) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) sb.append(',');
            sb.append(quote(values.get(i)));
        }
        fields.put(key, sb.append(']').toString());
        return this;
    }

    @Override public String toString() {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, String> e : fields.entrySet()) {
            if (!first) sb.append(',');
            first = false;
            sb.append(quote(e.getKey())).append(':').append(e.getValue());
        }
        return sb.append('}').toString();
    }

    static String quote(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 2).append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                    else sb.append(c);
                }
            }
        }
        return sb.append('"').toString();
    }
}
