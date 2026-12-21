package com.mall.common.util;

import cn.hutool.core.lang.Snowflake;
import cn.hutool.core.util.IdUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.LongSupplier;
import java.util.zip.CRC32;

@Slf4j
@Component
public final class IdGenerator {

    private static final int MAX_SLOT = 1024;
    private static final int BIT_RANGE = 32;

    private static final Duration LEASE_TTL = Duration.ofSeconds(60);
    private static final long RENEW_NANOS = Duration.ofSeconds(20).toNanos();
    private static final DefaultRedisScript<Long> RENEW = new DefaultRedisScript<>(
            "if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('pexpire',KEYS[1],ARGV[2]) end return 0",
            Long.class);
    private final String owner = UUID.randomUUID().toString();
    private final StringRedisTemplate redis;
    private final String application;
    private final LongSupplier nanoTime;
    private volatile Node node;

    private record Node(long worker, long dataCenter, Snowflake generator, String lease, long acquired) {
        static Node fixed(long worker, long dataCenter) {
            return new Node(worker, dataCenter, IdUtil.getSnowflake(worker, dataCenter), null, 0);
        }
    }

    public IdGenerator(long workerId, long datacenterId) {
        this(Long.toString(workerId), Long.toString(datacenterId), "mall", null, System::nanoTime);
    }

    @Autowired
    public IdGenerator(@Value("${mall.worker-id:1}") String rawWorkerId,
                       @Value("${mall.datacenter-id:1}") String rawDatacenterId,
                       @Value("${spring.application.name:mall}") String appName,
                       ObjectProvider<StringRedisTemplate> redisTemplateProvider) {
        this(rawWorkerId, rawDatacenterId, appName,
                redisTemplateProvider == null ? null : redisTemplateProvider.getIfAvailable(), System::nanoTime);
    }

    IdGenerator(String worker, String dataCenter, String app, StringRedisTemplate redis, LongSupplier nanoTime) {
        this.application = app;
        this.nanoTime = nanoTime;
        this.redis = redis;
        if (isNumeric(worker)) {
            var ids = resolveIds(worker, dataCenter, app, null);
            node = Node.fixed(ids[0], ids[1]);
        } else {
            Objects.requireNonNull(redis, "Automatic worker IDs require Redis");
            node = acquire(worker);
        }
    }

    private Node acquire(String worker) {
        var seed = resolveIds(worker, null, application, redis);
        long first = seed[0] + seed[1] * BIT_RANGE;
        for (int i = 0; i < MAX_SLOT; i++) {
            long slot = (first + i) % MAX_SLOT;
            String key = "mall:snowflake:lease:" + application + ":" + slot;
            long started = nanoTime.getAsLong();
            if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(key, owner, LEASE_TTL))) {
                long w = slot % BIT_RANGE;
                long d = slot / BIT_RANGE;
                log.info("Acquired worker lease app={} worker={} dataCenter={}", application, w, d);
                return new Node(w, d, IdUtil.getSnowflake(w, d), key, started);
            }
        }
        throw new IllegalStateException("No free Snowflake worker slots for " + application);
    }

    private synchronized Node refresh(Node observed) {
        if (observed != node) {
            return node;
        }
        long started = nanoTime.getAsLong();
        Long renewed = redis.execute(RENEW, List.of(observed.lease()), owner, Long.toString(LEASE_TTL.toMillis()));
        if (Long.valueOf(1).equals(renewed)) {
            node = new Node(observed.worker(), observed.dataCenter(), observed.generator(), observed.lease(), started);
        } else {
            node = acquire("auto");
        }
        return node;
    }

    static long[] resolveIds(String rawWorkerId, String rawDatacenterId,
                             String appName, StringRedisTemplate redisTemplate) {
        if (isNumeric(rawWorkerId)) {
            long w = Math.floorMod(Long.parseLong(rawWorkerId.trim()), BIT_RANGE);
            long d = isNumeric(rawDatacenterId)
                    ? Math.floorMod(Long.parseLong(rawDatacenterId.trim()), BIT_RANGE) : 1L;
            return new long[]{w, d};
        }
        if (redisTemplate != null) {
            Long seq = redisTemplate.opsForValue().increment("mall:snowflake:worker:" + appName);
            if (seq == null) {
                throw new IllegalStateException("Missing Redis worker sequence");
            }
            int slot = Math.floorMod(seq, MAX_SLOT);
            return new long[]{slot % BIT_RANGE, slot / BIT_RANGE};
        }
        String seed = appName + ":" + (StringUtils.hasText(rawWorkerId) && !"auto".equalsIgnoreCase(rawWorkerId.trim())
                ? rawWorkerId.trim() : UUID.randomUUID());
        CRC32 crc32 = new CRC32();
        crc32.update(seed.getBytes(StandardCharsets.UTF_8));
        int slot = Math.floorMod(crc32.getValue(), MAX_SLOT);
        return new long[]{slot % BIT_RANGE, (slot / BIT_RANGE) % BIT_RANGE};
    }

    private static boolean isNumeric(String value) {
        if (!StringUtils.hasText(value)) {
            return false;
        }
        String trimmed = value.trim();
        int start = trimmed.charAt(0) == '-' ? 1 : 0;
        if (start == trimmed.length()) {
            return false;
        }
        for (int i = start; i < trimmed.length(); i++) {
            if (!Character.isDigit(trimmed.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    public long getWorkerId() {
        return node.worker();
    }

    public long getDatacenterId() {
        return node.dataCenter();
    }

    public long nextId() {
        Node current = node;
        if (current.lease() == null) {
            return current.generator().nextId();
        }
        if (nanoTime.getAsLong() - current.acquired() >= RENEW_NANOS) {
            current = refresh(current);
        }
        long value = current.generator().nextId();
        if (nanoTime.getAsLong() - current.acquired() >= LEASE_TTL.toNanos() / 2) {
            throw new IllegalStateException("Worker lease cannot be confirmed for " + application);
        }
        return value;
    }

    public String nextIdStr() {
        return String.valueOf(nextId());
    }
}
