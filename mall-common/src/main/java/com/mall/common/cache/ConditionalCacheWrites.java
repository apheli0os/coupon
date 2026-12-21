package com.mall.common.cache;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Component
@RequiredArgsConstructor
public class ConditionalCacheWrites {
    private static final DefaultRedisScript<String> START = new DefaultRedisScript<>(
            "local ticket = redis.call('GET', KEYS[1]) "
                    + "if ticket then return ticket end "
                    + "redis.call('SET', KEYS[1], ARGV[1], 'EX', 30) return ARGV[1]", String.class);
    private static final DefaultRedisScript<Long> STORE = new DefaultRedisScript<>(
            "if redis.call('GET', KEYS[2]) ~= ARGV[1] or redis.call('EXISTS', KEYS[1]) == 1 then return 0 end "
                    + "redis.call('PSETEX', KEYS[1], ARGV[2], ARGV[3]) redis.call('DEL', KEYS[2]) return 1", Long.class);
    private static final DefaultRedisScript<Long> REMOVE = new DefaultRedisScript<>(
            "return redis.call('DEL', KEYS[1], KEYS[2])", Long.class);

    private final RedisTemplate<String, Object> values;
    private final StringRedisTemplate redis;

    static String ticketKey(String key) {
        int start = key.indexOf('{');
        if (start >= 0 && key.indexOf('}', start) > start + 1) {
            return key + ":cache-fill";
        }
        return "{" + key + "}:cache-fill";
    }

    public String begin(String key) {
        return Objects.requireNonNull(redis.execute(START, List.of(ticketKey(key)), UUID.randomUUID().toString()));
    }

    public boolean fill(String key, String ticket, Object value, Duration ttl) {
        if (!(values.getValueSerializer() instanceof GenericJackson2JsonRedisSerializer serializer)) {
            throw new IllegalStateException("Conditional cache writes require the configured JSON serializer");
        }
        var encoded = Objects.requireNonNull(serializer.serialize(value));
        return Long.valueOf(1).equals(redis.execute(STORE, List.of(key, ticketKey(key)), ticket,
                Long.toString(ttl.toMillis()), new String(encoded, StandardCharsets.UTF_8)));
    }

    public void remove(String key) {
        Objects.requireNonNull(redis.execute(REMOVE, List.of(key, ticketKey(key))));
    }
}
