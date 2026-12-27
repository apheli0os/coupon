import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingFile;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class CheckoutProfile {
    private static final List<String> PACKAGES = List.of("com.mall.", "org.apache.kafka.", "org.springframework.",
            "io.netty.", "io.lettuce.", "org.redisson.", "com.mysql.", "org.apache.ibatis.", "com.baomidou.",
            "com.fasterxml.", "io.jsonwebtoken.", "com.alibaba.", "io.micrometer.", "org.apache.catalina.",
            "org.apache.coyote.", "reactor.", "org.apache.tomcat.", "java.", "jdk.", "sun.", "other.");

    private final Map<String, Map<String, Long>> samples = new HashMap<>();

    private static String method(RecordedFrame frame) {
        if (frame.getMethod() == null) return "other";
        String name = frame.getMethod().getType().getName();
        int generated = name.indexOf("$$");
        if (generated >= 0) name = name.substring(0, generated);
        if (PACKAGES.stream().noneMatch(name::startsWith)) return "other";
        return (name + "." + frame.getMethod().getName()).replaceAll("[^a-zA-Z0-9.$_<>]", "_");
    }

    private void count(String category, String label, long weight) {
        samples.computeIfAbsent(category, ignored -> new HashMap<>()).merge(label, weight, Long::sum);
    }

    private void record(RecordedEvent event, long relativeMs) {
        if (event.getEventType().getName().equals("jdk.GCPhasePause")) {
            count("gc_pause_us", Long.toString(relativeMs / 1000), event.getDuration().toNanos() / 1000);
            return;
        }
        var stack = event.getStackTrace();
        if (stack == null || stack.getFrames().isEmpty()) return;
        String kind = event.getEventType().getName();
        boolean allocations = kind.equals("jdk.ObjectAllocationSample");
        if (!allocations && !kind.equals("jdk.ExecutionSample")) return;
        String measurement = allocations ? "allocated" : "java";
        long weight = allocations ? event.getLong("weight") : 1;
        String leaf = method(stack.getFrames().get(0));
        String first = null;
        String business = null;
        boolean queryInfo = false;
        boolean inspector = false;
        for (var frame : stack.getFrames()) {
            if (frame.getMethod() == null) continue;
            String cls = frame.getMethod().getType().getName();
            if (first == null && !cls.startsWith("java.") && !cls.startsWith("jdk.") && !cls.startsWith("sun.")) {
                first = method(frame);
            }
            queryInfo |= cls.equals("com.mysql.cj.QueryInfo");
            inspector |= cls.equals("com.mysql.cj.util.StringInspector");
            if (cls.startsWith("com.mall.")) {
                business = method(frame);
                break;
            }
        }
        count(measurement + "_total", "all", weight);
        count(measurement + "_jdbc", queryInfo ? "query_info" : inspector ? "other_inspector" : "remaining", weight);
        count(measurement + "_leaf", leaf, weight);
        count(measurement + "_caller", first == null ? "platform" : first, weight);
        count(measurement + "_application", business == null ? "framework" : business, weight);
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length % 2 != 1) throw new IllegalArgumentException("Recording and time boundaries required");
        var windows = new CheckoutProfile[args.length / 2];
        long[] starts = new long[windows.length];
        long[] ends = new long[windows.length];
        for (int i = 0; i < windows.length; i++) {
            starts[i] = Long.parseLong(args[1 + 2 * i]);
            ends[i] = Long.parseLong(args[2 + 2 * i]);
            windows[i] = new CheckoutProfile();
        }
        try (var file = new RecordingFile(Path.of(args[0]))) {
            while (file.hasMoreEvents()) {
                var event = file.readEvent();
                long time = event.getStartTime().toEpochMilli();
                for (int i = 0; i < windows.length; i++) {
                    if (time >= starts[i] && time < ends[i]) windows[i].record(event, time - starts[i]);
                }
            }
        }
        for (int i = 0; i < windows.length; i++) {
            String prefix = i + "\t";
            windows[i].samples.forEach((category, counters) -> counters.entrySet().stream()
                    .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                    .limit(category.equals("gc_pause_us") ? 120 : 16)
                    .forEach(entry -> System.out.println(prefix + category + "\t" + entry.getKey() + "\t" + entry.getValue())));
        }
    }
}
