package com.mall.common.interceptor;

import com.mall.common.util.LuaScriptExecutor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

final class ClaimRevocationChecks {
    static final String SCRIPT = "lua/jwt_revocation_batch.lua";
    private static final int LIMIT = 16;
    private final StringRedisTemplate source;
    private final LuaScriptExecutor lua;
    private final long waitNanos;
    private final DistributionSummary calls;
    private final Timer tokens;
    private final Counter redispatches;
    private final Timer checks;
    private Group collecting;

    ClaimRevocationChecks(StringRedisTemplate source, LuaScriptExecutor lua, MeterRegistry registry, long waitMicros) {
        if (waitMicros < 0 || waitMicros > 1000) {
            throw new IllegalArgumentException("Unsupported revocation wait");
        }
        this.source = source;
        this.lua = lua;
        waitNanos = TimeUnit.MICROSECONDS.toNanos(waitMicros);
        registry.gauge("mall.auth.claim.wait.us", this, x -> x.waitNanos / 1000.0);
        calls = registry.summary("mall.auth.claim.lookup.size");
        tokens = registry.timer("mall.auth.claim.verify");
        redispatches = registry.counter("mall.auth.claim.async.redispatch");
        checks = registry.timer("mall.auth.claim.revocation");
    }

    void verified(long started, boolean redispatch) {
        tokens.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        if (redispatch) {
            redispatches.increment();
        }
    }

    boolean revoked(StringRedisTemplate redis, String key) {
        long start = System.nanoTime();
        try {
            if (waitNanos == 0 || redis != source) {
                return single(redis, key);
            }
            Group group;
            int position;
            synchronized (this) {
                if (collecting == null) {
                    collecting = new Group(start + waitNanos);
                }
                group = collecting;
                position = group.keys.size();
                group.keys.add(key);
                if (group.keys.size() == LIMIT) {
                    collecting = null;
                    group.full.countDown();
                }
            }
            if (position == 0) {
                resolve(group);
            }
            return group.results.join().get(position);
        } finally {
            checks.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    private boolean single(StringRedisTemplate redis, String key) {
        calls.record(1);
        Boolean result = redis.hasKey(key);
        if (result == null) {
            throw new IllegalStateException("Missing revocation result");
        }
        return result;
    }

    private void resolve(Group group) {
        try {
            try {
                group.full.await(group.deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            } finally {
                synchronized (this) {
                    if (collecting == group) {
                        collecting = null;
                    }
                }
            }
            group.results.complete(lookup(List.copyOf(group.keys)));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            group.results.completeExceptionally(interrupted);
        } catch (RuntimeException | Error failure) {
            group.results.completeExceptionally(failure);
            throw failure;
        }
    }

    List<Boolean> lookup(List<String> keys) {
        if (keys.size() == 1) {
            return List.of(single(source, keys.get(0)));
        }
        calls.record(keys.size());
        var answers = lua.executeStrings(SCRIPT, keys);
        if (answers.size() != keys.size()) {
            throw new IllegalStateException("Incomplete revocation results");
        }
        var denied = new ArrayList<Boolean>(keys.size());
        for (String answer : answers) {
            denied.add(switch (answer) {
                case "1" -> true;
                case "0" -> false;
                default -> throw new IllegalStateException("Invalid revocation result");
            });
        }
        return denied;
    }

    private static final class Group {
        private final long deadline;
        private final List<String> keys = new ArrayList<>(LIMIT);
        private final CountDownLatch full = new CountDownLatch(1);
        private final CompletableFuture<List<Boolean>> results = new CompletableFuture<>();

        private Group(long deadline) {
            this.deadline = deadline;
        }
    }
}
