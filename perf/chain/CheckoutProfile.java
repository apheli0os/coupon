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

    static final class LuaStack {
        private static final String SCRIPT_SOURCE = "org.springframework.scripting.support.ResourceScriptSource";
        private boolean filling;
        private String source;
        private String label = "remaining";

        boolean visit(String type, String method) {
            if (type.equals("com.mall.common.util.LuaScriptExecutor") && method.equals("executeRaw")) {
                label = source != null ? source : filling ? "execute_fill" : "execute";
                return true;
            }
            if (type.equals("java.lang.Throwable") && method.equals("fillInStackTrace")) {
                filling = true;
            } else if (type.equals(SCRIPT_SOURCE)
                    && (method.equals("isModified") || method.equals("retrieveLastModifiedTime"))) {
                source = filling ? "modified_fill" : "modified";
            } else if (source == null && resourceRead(type, method)) {
                source = filling ? "resource_fill" : "resource";
            }
            return false;
        }

        private static boolean resourceRead(String type, String method) {
            return switch (type) {
                case SCRIPT_SOURCE -> method.equals("getScriptAsString");
                case "org.springframework.core.io.ClassPathResource" ->
                        method.equals("getInputStream") || method.equals("getURL");
                case "org.springframework.core.io.support.EncodedResource" ->
                        method.equals("getReader") || method.equals("getInputStream") || method.equals("getContentAsString");
                case "org.springframework.core.io.AbstractResource",
                        "org.springframework.core.io.AbstractFileResolvingResource" -> method.equals("lastModified");
                default -> false;
            };
        }

        String label() {
            return label;
        }
    }

    private static String method(RecordedFrame frame) {
        if (frame.getMethod() == null) return "other";
        String name = frame.getMethod().getType().getName();
        int generated = name.indexOf("$$");
        if (generated >= 0) name = name.substring(0, generated);
        if (PACKAGES.stream().noneMatch(name::startsWith)) return "other";
        return (name + "." + frame.getMethod().getName()).replaceAll("[^a-zA-Z0-9.$_<>]", "_");
    }

    private static String area(String caller) {
        if (caller == null) return "platform";
        if (caller.startsWith("com.mall.")) return "application";
        if (caller.startsWith("org.apache.kafka.") || caller.startsWith("org.springframework.kafka.")) return "kafka";
        if (caller.startsWith("org.apache.ibatis.") || caller.startsWith("com.baomidou.")) return "mybatis";
        if (caller.startsWith("com.mysql.") || caller.startsWith("org.springframework.jdbc.")) return "jdbc";
        if (caller.startsWith("io.lettuce.") || caller.startsWith("org.redisson.")
                || caller.startsWith("org.springframework.data.redis.")) return "redis";
        if (caller.startsWith("io.netty.") || caller.startsWith("reactor.")) return "reactive";
        if (caller.startsWith("org.apache.catalina.") || caller.startsWith("org.apache.coyote.")
                || caller.startsWith("org.apache.tomcat.")) return "tomcat";
        if (caller.startsWith("com.fasterxml.")) return "jackson";
        if (caller.startsWith("io.micrometer.")) return "metrics";
        if (caller.startsWith("org.springframework.")) return "spring";
        return "other";
    }

    private void count(String category, String label, long weight) {
        samples.computeIfAbsent(category, ignored -> new HashMap<>()).merge(label, weight, Long::sum);
    }

    private void peak(String category, String label, long value) {
        samples.computeIfAbsent(category, ignored -> new HashMap<>()).merge(label, value, Math::max);
    }

    private void record(RecordedEvent event, long relativeMs) {
        String kind = event.getEventType().getName();
        if (kind.equals("jdk.GCHeapSummary") || kind.equals("jdk.G1HeapSummary")) {
            if ("After GC".equals(event.getString("when"))) {
                String second = Long.toString(relativeMs / 1000);
                if (kind.equals("jdk.GCHeapSummary")) {
                    count("gc_collections", second, 1);
                    peak("gc_after_bytes", second, event.getLong("heapUsed"));
                    peak("gc_committed_bytes", second, event.getLong("heapSpace.committedSize"));
                } else {
                    peak("gc_eden_bytes", second, event.getLong("edenTotalSize"));
                    peak("gc_survivor_bytes", second, event.getLong("survivorUsedSize"));
                }
            }
            return;
        }
        if (kind.equals("jdk.GCPhasePause")) {
            String second = Long.toString(relativeMs / 1000);
            count("gc_pause_us", second, event.getDuration().toNanos() / 1000);
            peak("gc_longest_us", second, event.getDuration().toNanos() / 1000);
            return;
        }
        var stack = event.getStackTrace();
        if (stack == null || stack.getFrames().isEmpty()) return;
        boolean allocations = kind.equals("jdk.ObjectAllocationSample");
        if (!allocations && !kind.equals("jdk.ExecutionSample")) return;
        String measurement = allocations ? "allocated" : "java";
        long weight = allocations ? event.getLong("weight") : 1;
        String leaf = method(stack.getFrames().get(0));
        String first = null;
        String business = null;
        boolean queryInfo = false;
        boolean inspector = false;
        var lua = new LuaStack();
        for (var frame : stack.getFrames()) {
            var member = frame.getMethod();
            if (member == null) continue;
            String cls = member.getType().getName();
            if (business == null) {
                if (first == null && !cls.startsWith("java.") && !cls.startsWith("jdk.") && !cls.startsWith("sun.")) {
                    first = method(frame);
                }
                queryInfo |= cls.equals("com.mysql.cj.QueryInfo");
                inspector |= cls.equals("com.mysql.cj.util.StringInspector");
                if (cls.startsWith("com.mall.")) business = method(frame);
            }
            if (lua.visit(cls, member.getName())) break;
        }
        count(measurement + "_total", "all", weight);
        count(measurement + "_area", area(first), weight);
        count(measurement + "_jdbc", queryInfo ? "query_info" : inspector ? "other_inspector" : "remaining", weight);
        count(measurement + "_lua", lua.label(), weight);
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
                    .limit(category.startsWith("gc_") ? 120 : 16)
                    .forEach(entry -> System.out.println(prefix + category + "\t" + entry.getKey() + "\t" + entry.getValue())));
        }
    }
}
