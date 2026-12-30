package com.mall.common.util;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.io.UncheckedIOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static com.mall.common.util.IssuerScriptJar.HOLD;
import static com.mall.common.util.IssuerScriptJar.REVOCATION;
import static com.mall.common.util.IssuerScriptJar.SINGLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class IssuerScriptSourceTest {
    @TempDir
    Path directory;
    private final StringRedisTemplate redis = mock();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    @AfterEach
    void close() {
        meters.close();
    }

    @ParameterizedTest
    @CsvSource({REVOCATION + ",revocation", HOLD + ",hold"})
    void concurrentFirstUseReadsJarOnceAndKeepsIdenticalScriptAndDigest(String path, String tag) throws Exception {
        var original = new LuaScriptExecutor(redis).getOrLoadScript(path);
        var workers = Executors.newFixedThreadPool(8);
        var ready = new CountDownLatch(8);
        var start = new CountDownLatch(1);
        try (var jar = new IssuerScriptJar(directory)) {
            var executor = jar.executor(redis, meters);
            var results = new ArrayList<Future<String>>();
            for (int i = 0; i < 8; i++) {
                results.add(workers.submit(() -> {
                    ready.countDown();
                    start.await();
                    executor.executeStrings(path, List.of("a", "b"));
                    return executor.getOrLoadScript(path).getSha1();
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (var result : results) {
                assertEquals(original.getSha1(), result.get(5, TimeUnit.SECONDS));
            }
            var pinned = executor.getOrLoadScript(path);
            assertEquals(original.getScriptAsString(), pinned.getScriptAsString());
            assertEquals(List.class, pinned.getResultType());
            assertEquals(1, jar.reads(path));
            assertMeters(tag, 1, 8);
        } finally {
            start.countDown();
            workers.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void springDefaultIsOffAndUnlistedScriptsAlwaysUseTheOriginalSource(boolean enabled) throws Exception {
        try (var jar = new IssuerScriptJar(directory)) {
            var runner = new ApplicationContextRunner().withClassLoader(jar)
                    .withBean(StringRedisTemplate.class, () -> redis)
                    .withBean(SimpleMeterRegistry.class, () -> meters)
                    .withUserConfiguration(LuaScriptExecutor.class);
            if (enabled) {
                runner = runner.withPropertyValues("mall.redis.pin-issuer-scripts=true");
            }
            runner.run(context -> {
                var executor = context.getBean(LuaScriptExecutor.class);
                assertEquals(enabled ? 1 : 0, meters.get("mall.redis.issuer.pin.enabled").gauge().value());
                for (var path : List.of(REVOCATION, HOLD, SINGLE)) {
                    var script = executor.getOrLoadScript(path);
                    assertEquals(enabled && !SINGLE.equals(path) ? 1 : 0, jar.reads(path));
                    script.getSha1();
                    assertTrue(jar.reads(path) > 0);
                    executor.executeStrings(path, List.of("key"));
                }
                int expected = enabled ? 1 : 0;
                assertMeters("revocation", expected, expected);
                assertMeters("hold", expected, expected);
                assertEquals(2, meters.find("mall.redis.issuer.pinned.calls").counters().size());
            });
        }
    }

    @Test
    void explodedIssuerResourceRetainsLiveModificationChecks() throws Exception {
        var path = directory.resolve(REVOCATION);
        Files.createDirectories(path.getParent());
        Files.writeString(path, "return {0}");
        try (var loader = new URLClassLoader(new URL[]{directory.toUri().toURL()}, null)) {
            var executor = new LuaScriptExecutor(redis, true, meters, new DefaultResourceLoader(loader));
            var script = executor.getOrLoadScript(REVOCATION);
            String before = script.getSha1();
            long modified = Files.getLastModifiedTime(path).toMillis();
            Files.writeString(path, "return {1}");
            Files.setLastModifiedTime(path, FileTime.fromMillis(modified + 5000));
            assertSame(script, executor.getOrLoadScript(REVOCATION));
            assertNotEquals(before, script.getSha1());
            assertEquals("return {1}", script.getScriptAsString());
            executor.executeStrings(REVOCATION, List.of("key"));
            assertMeters("revocation", 0, 0);
        }
    }

    @Test
    void unreadableJarResourceNeverExecutesAndCanBeRetried() throws Exception {
        try (var jar = new IssuerScriptJar(directory)) {
            var executor = jar.executor(redis, meters);
            jar.unavailable(REVOCATION, true);
            assertThrows(UncheckedIOException.class, () -> executor.executeStrings(REVOCATION, List.of("a", "b")));
            verifyNoInteractions(redis);
            assertMeters("revocation", 0, 0);
            jar.unavailable(REVOCATION, false);
            executor.executeStrings(REVOCATION, List.of("a", "b"));
            executor.executeStrings(REVOCATION, List.of("b", "a"));
            assertEquals(2, jar.reads(REVOCATION));
            assertMeters("revocation", 1, 2);
        }
    }

    @Test
    void counterFailureCannotBlockRedisOrHideRedisErrors() throws Exception {
        MeterRegistry registry = mock();
        Counter broken = mock();
        when(registry.counter("mall.redis.issuer.pinned.loads", "script", "revocation")).thenReturn(broken);
        when(registry.counter("mall.redis.issuer.pinned.calls", "script", "revocation")).thenReturn(broken);
        doThrow(new IllegalStateException("unavailable meter")).when(broken).increment();
        try (var jar = new IssuerScriptJar(directory)) {
            var executor = jar.executor(redis, registry);
            var script = executor.getOrLoadScript(REVOCATION);
            var keys = List.of("a", "b");
            var unavailable = new IllegalStateException("unavailable Redis");
            when(redis.execute(same(script), eq(keys), any(Object[].class))).thenReturn(List.of(1L, 0L)).thenThrow(unavailable);
            assertEquals(List.of(1L, 0L), executor.execute(REVOCATION, keys));
            assertSame(unavailable, assertThrows(IllegalStateException.class, () -> executor.execute(REVOCATION, keys)));
            assertEquals(1, jar.reads(REVOCATION));
        }
    }

    private void assertMeters(String script, int loads, int calls) {
        assertEquals(loads, meters.get("mall.redis.issuer.pinned.loads").tag("script", script).counter().count());
        assertEquals(calls, meters.get("mall.redis.issuer.pinned.calls").tag("script", script).counter().count());
    }
}
