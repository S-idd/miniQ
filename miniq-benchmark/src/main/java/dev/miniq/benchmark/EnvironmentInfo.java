package dev.miniq.benchmark;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Best-effort description of the machine; unknown values are reported as "unknown", never guessed. */
public record EnvironmentInfo(String os, String cpuModel, int cores, long ramBytes, String jdk) {

    public static EnvironmentInfo detect() {
        String osName = System.getProperty("os.name", "unknown");
        String os = osName + " " + System.getProperty("os.version", "?") + " " + System.getProperty("os.arch", "?");
        String cpu = "unknown";
        long ram = -1;
        if (osName.startsWith("Mac")) {
            cpu = command("sysctl", "-n", "machdep.cpu.brand_string");
            ram = parseLong(command("sysctl", "-n", "hw.memsize"));
        } else if (osName.startsWith("Linux")) {
            cpu = procField("/proc/cpuinfo", "model name");
            String mem = procField("/proc/meminfo", "MemTotal");
            if (mem.endsWith(" kB")) ram = parseLong(mem.substring(0, mem.length() - 3).trim()) * 1024;
        }
        String jdk = System.getProperty("java.vm.vendor", "?") + " " + System.getProperty("java.runtime.version", "?");
        return new EnvironmentInfo(os, cpu, Runtime.getRuntime().availableProcessors(), ram, jdk);
    }

    public JsonLine toJson() {
        JsonLine json = new JsonLine().put("os", os).put("cpu_model", cpuModel).put("cores", cores);
        if (ramBytes > 0) json.put("ram_bytes", ramBytes); else json.putNull("ram_bytes");
        return json.put("jdk", jdk);
    }

    private static long parseLong(String s) {
        try { return Long.parseLong(s.trim()); } catch (NumberFormatException e) { return -1; }
    }

    private static String procField(String file, String key) {
        try {
            List<String> lines = Files.readAllLines(Path.of(file));
            for (String line : lines) {
                int colon = line.indexOf(':');
                if (colon > 0 && line.substring(0, colon).trim().equals(key)) return line.substring(colon + 1).trim();
            }
        } catch (IOException ignored) { }
        return "unknown";
    }

    private static String command(String... cmd) {
        try {
            Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            try (InputStream in = p.getInputStream()) {
                if (!p.waitFor(5, TimeUnit.SECONDS)) { p.destroyForcibly(); return "unknown"; }
                String out = new String(in.readAllBytes(), StandardCharsets.UTF_8).trim();
                return p.exitValue() == 0 && !out.isEmpty() ? out : "unknown";
            }
        } catch (IOException e) {
            return "unknown";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "unknown";
        }
    }
}
