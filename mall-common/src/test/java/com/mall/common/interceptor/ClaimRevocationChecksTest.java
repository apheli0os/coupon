package com.mall.common.interceptor;

import com.mall.common.util.LuaScriptExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ClaimRevocationChecksTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final StringRedisTemplate redis = mock();
    private final LuaScriptExecutor lua = mock();

    @AfterEach
    void close() {
        registry.close();
    }

    @Test
    void noCachingAcrossCallsAndNoMixingAcrossRedisClients() {
        var checks = new ClaimRevocationChecks(redis, lua, registry, 1000);
        when(redis.hasKey("a")).thenReturn(false, true);
        var different = mock(StringRedisTemplate.class);
        when(different.hasKey("a")).thenReturn(true);
        assertFalse(checks.revoked(redis, "a"));
        assertTrue(checks.revoked(redis, "a"));
        assertTrue(checks.revoked(different, "a"));
        verifyNoInteractions(lua);
        assertEquals(3, registry.get("mall.auth.claim.revocation").timer().count());
    }

    @Test
    void validatesTheEntireVectorBeforeReleasingAnyCaller() {
        var checks = new ClaimRevocationChecks(redis, lua, registry, 1000);
        var keys = List.of("a", "b", "a");
        when(lua.executeStrings(ClaimRevocationChecks.SCRIPT, keys))
                .thenReturn(List.of("0", "1", "0")).thenReturn(List.of("0", "1"))
                .thenReturn(List.of("0", "1", "0", "0")).thenReturn(List.of("0", "0", "-1"))
                .thenThrow(new IllegalStateException("lookup failed"));
        assertEquals(List.of(false, true, false), checks.lookup(keys));
        for (int attempt = 0; attempt < 4; attempt++) {
            assertThrows(IllegalStateException.class, () -> checks.lookup(keys));
        }
    }

    @Test
    void concurrentCallersReceiveOnlyTheirOwnVerdict() throws Exception {
        var checks = new ClaimRevocationChecks(redis, lua, registry, 1000);
        when(redis.hasKey(anyString())).thenAnswer(call -> "revoked".equals(call.getArgument(0)));
        when(lua.executeStrings(eq(ClaimRevocationChecks.SCRIPT), anyList())).thenAnswer(call -> {
            List<String> keys = call.getArgument(1);
            assertTrue(keys.size() > 1 && keys.size() <= 16);
            return keys.stream().map(k -> "revoked".equals(k) ? "1" : "0").toList();
        });
        var launch = new CountDownLatch(1);
        var workers = Executors.newFixedThreadPool(6);
        try {
            var replies = new ArrayList<Future<Boolean>>();
            for (int i = 0; i < 36; i++) {
                String key = i % 3 == 0 ? "revoked" : "allowed";
                replies.add(workers.submit(() -> {
                    launch.await();
                    return checks.revoked(redis, key);
                }));
            }
            launch.countDown();
            for (int i = 0; i < replies.size(); i++) {
                assertEquals(i % 3 == 0, replies.get(i).get(5, TimeUnit.SECONDS));
            }
            assertEquals(36.0, registry.get("mall.auth.claim.lookup.size").summary().totalAmount());
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void nullRepliesAndInvalidWaitsAreRejected() {
        when(redis.hasKey("a")).thenReturn(null);
        var checks = new ClaimRevocationChecks(redis, lua, registry, 0);
        assertThrows(IllegalStateException.class, () -> checks.revoked(redis, "a"));
        assertThrows(IllegalArgumentException.class, () -> new ClaimRevocationChecks(redis, lua, registry, 1001));
        verifyNoInteractions(lua);
    }
}
