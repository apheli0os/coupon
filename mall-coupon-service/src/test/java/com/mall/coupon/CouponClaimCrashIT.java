package com.mall.coupon;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("container-integration")
class CouponClaimCrashIT {
    @TempDir Path scratch;
    private enum Phase { RESERVED, CLAIMED, COMMITTED }
    private record Evidence(String phase, long killedPid, long restartedPid, long template, long user, String couponId,
                            CouponClaimCrashEnvironment.Snapshot afterKill, CouponClaimCrashEnvironment.Snapshot afterRecovery,
                            CouponClaimCrashEnvironment.Snapshot afterReplay) { }

    @Test
    void hardKillAndRestartPreserveClaimIdentityStockAndKafkaOffsets() throws Exception {
        var evidence = new ArrayList<Evidence>();
        try (var env = new CouponClaimCrashEnvironment()) {
            for (Phase phase : Phase.values()) {
                Evidence result = exercise(env, phase);
                evidence.add(result);
                System.out.println("Coupon claim JVM crash evidence " + env.json.writeValueAsString(result));
            }
            Path target = Path.of(CouponClaimCrashIT.class.getProtectionDomain().getCodeSource().getLocation().toURI()).getParent();
            Path reports = Files.createDirectories(target.resolve("failsafe-reports"));
            env.json.writerWithDefaultPrettyPrinter().writeValue(reports.resolve("coupon-claim-crashes.json").toFile(), evidence);
        }
    }

    private Evidence exercise(CouponClaimCrashEnvironment env, Phase phase) throws Exception {
        String topic = "coupon-crash-" + UUID.randomUUID();
        String group = topic + "-reader";
        long template = ThreadLocalRandom.current().nextLong(900_000_000_000_000L, 910_000_000_000_000L);
        long user = template + 1;
        boolean accepted = phase != Phase.RESERVED;
        long id = 0;
        Path run = Files.createDirectory(scratch.resolve(phase.name()));
        try {
            env.prepare(template, topic);
            Process victim = launch(env, phase.name(), template, user, run, topic, group, 0);
            try {
                id = awaitMarker(victim, run, phase);
                assertTrue(id > 9_007_199_254_740_991L);
                assertTrue(victim.isAlive(), "The worker must be suspended at its checkpoint");
            } finally {
                kill(victim);
            }
            assertNotEquals(0, victim.exitValue());
            var stopped = env.snapshot(template, user, id, topic, group);
            assertEquals((accepted ? "PROCESSING:" : "RESERVED:") + id, stopped.token());
            assertFalse(stopped.rollback());
            assertTrue(stopped.pending());
            assertTrue(stopped.payloadPresent());
            assertEquals(accepted ? 1 : 0, stopped.logEnd());
            assertTrue(stopped.committed() <= 0);
            assertCounts(stopped, phase == Phase.COMMITTED ? id : 0, 0, 1);

            String decimal = Long.toString(id);
            String payload = env.payload(template, decimal);
            var original = env.json.readTree(payload);
            assertEquals(decimal, original.path("id").asText());
            assertEquals(Long.toString(template), original.path("templateId").asText());
            assertEquals(Long.toString(user), original.path("userId").asText());
            assertEquals(stopped.logEnd(), env.publishDuplicate(topic, decimal, payload));
            env.expireLease(template, decimal);
            Process restarted = launch(env, "RECOVER", template, user, run, topic, group, (int) stopped.logEnd() + 1);
            CouponClaimCrashEnvironment.Snapshot recovered;
            try {
                awaitFile(restarted, run.resolve("recovered.ready"), run.resolve("RECOVER.log"));
                recovered = env.snapshot(template, user, id, topic, group);
                assertTerminalBusinessState(recovered, id, accepted);
                assertEquals(stopped.logEnd() + 1, recovered.logEnd());
                assertEquals(stopped.committed(), recovered.committed());
                Files.createFile(run.resolve("replay.go"));
                assertTrue(restarted.waitFor(90, TimeUnit.SECONDS), "Restart did not finish");
                assertEquals(0, restarted.exitValue(), () -> tail(run.resolve("RECOVER.log")));
            } finally {
                kill(restarted);
            }
            var completed = env.snapshot(template, user, id, topic, group);
            assertTerminalBusinessState(completed, id, accepted);
            assertEquals(stopped.logEnd() + 1, completed.logEnd());
            assertEquals(completed.logEnd(), completed.committed());
            return new Evidence(phase.name(), victim.pid(), restarted.pid(), template, user, decimal, stopped, recovered, completed);
        } finally {
            env.cleanup(template, user, id, topic, group);
        }
    }

    private static void assertTerminalBusinessState(CouponClaimCrashEnvironment.Snapshot state, long id, boolean accepted) {
        assertFalse(state.pending());
        assertFalse(state.payloadPresent());
        assertEquals(accepted ? "CONSUMED:" + id : null, state.token());
        assertEquals(!accepted, state.rollback());
        assertCounts(state, accepted ? id : 0, accepted ? 0 : 1, accepted ? 1 : 0);
    }

    private static void assertCounts(CouponClaimCrashEnvironment.Snapshot state, long id, int stock, int claims) {
        assertEquals(id == 0 ? 0 : 1, state.rows());
        assertEquals(id, state.issuedId());
        assertEquals(state.rows(), state.received());
        assertEquals(Integer.toString(stock), state.stock());
        assertEquals(claims, state.userClaims());
    }

    private Process launch(CouponClaimCrashEnvironment env, String phase, long template, long user, Path run,
                           String topic, String group, int records) throws Exception {
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")).replace('\\', '/');
        Path args = run.resolve(phase + ".args");
        Files.writeString(args, "-cp\n\"" + cp + "\"\n");
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        var pb = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", executable).toString(),
                "-Xms32m", "-Xmx224m", "-XX:MaxDirectMemorySize=80m", "-XX:+UseSerialGC", "-XX:ActiveProcessorCount=2",
                "@" + args, CouponClaimCrashWorker.class.getName(), phase, Long.toString(template), Long.toString(user), run.toString());
        var child = pb.environment();
        child.put("SPRING_APPLICATION_JSON", env.json.writeValueAsString(env.properties));
        child.put("SPRING_PROFILES_ACTIVE", "local");
        child.put("COUPON_CRASH_TOPIC", topic);
        child.put("COUPON_CRASH_GROUP", group);
        child.put("COUPON_CRASH_RECORDS", Integer.toString(records));
        return pb.redirectErrorStream(true).redirectOutput(run.resolve(phase + ".log").toFile()).start();
    }

    private static long awaitMarker(Process victim, Path run, Phase phase) throws Exception {
        Path marker = run.resolve(phase + ".properties");
        awaitFile(victim, marker, run.resolve(phase + ".log"));
        var values = new Properties();
        try (var reader = Files.newBufferedReader(marker)) { values.load(reader); }
        assertEquals(phase.name(), values.getProperty("phase"));
        return Long.parseLong(values.getProperty("couponId"));
    }

    private static void awaitFile(Process process, Path marker, Path log) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (process.isAlive() && !Files.isRegularFile(marker) && System.nanoTime() < deadline) {
            process.waitFor(100, TimeUnit.MILLISECONDS);
        }
        assertTrue(Files.isRegularFile(marker), () -> tail(log));
    }

    private static void kill(Process process) throws InterruptedException {
        if (process.isAlive()) {
            process.destroyForcibly();
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), "Owned JVM failed to terminate");
        }
    }

    private static String tail(Path log) {
        try (var lines = Files.lines(log)) {
            List<String> all = lines.toList();
            return String.join("\n", all.subList(Math.max(0, all.size() - 36), all.size()));
        } catch (java.io.IOException e) {
            return e.toString();
        }
    }
}
