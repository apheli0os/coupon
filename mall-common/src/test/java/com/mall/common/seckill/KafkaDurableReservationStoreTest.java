package com.mall.common.seckill;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.util.LuaScriptExecutor;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisHashCommands;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaDurableReservationStoreTest {
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final RedisConnection connection = mock(RedisConnection.class);
    private final RedisHashCommands hashes = mock(RedisHashCommands.class);
    private final KafkaDurableReservationStore store = new KafkaDurableReservationStore(mock(LuaScriptExecutor.class), redis, new ObjectMapper());
    private final Map<String, String> meta = Map.of("epoch", "7", "mode", "redis-kafka-durable", "totalStock", "9", "runId", "run-a");
    private final Map<String, String> row = Map.of("orderId", "a", "state", "KAFKA_ACKED", "userId", "23");

    @SuppressWarnings("unchecked")
    private void reply(Object... items) {
        when(connection.hashCommands()).thenReturn(hashes);
        doAnswer(invocation -> {
            RedisCallback<?> callback = invocation.getArgument(0);
            assertNull(callback.doInRedis(connection));
            return List.of(items);
        }).when(redis).executePipelined(any(RedisCallback.class));
    }

    @Test
    void singletonPreservesReservationBeforeMetadataAndBatchPreservesItsOrder() {
        reply(row, meta);
        var single = store.readBatch(42, List.of("a"));
        assertEquals(7, single.meta().epoch());
        assertEquals(23, single.snapshots().get(0).userId());
        var ordered = inOrder(hashes);
        var keyA = RedisKey.seckillKafkaDurableReservation(42L, "a").getBytes(StandardCharsets.UTF_8);
        var keyB = RedisKey.seckillKafkaDurableReservation(42L, "b").getBytes(StandardCharsets.UTF_8);
        var header = RedisKey.seckillKafkaDurableMeta(42L).getBytes(StandardCharsets.UTF_8);
        ordered.verify(hashes).hGetAll(keyA);
        ordered.verify(hashes).hGetAll(header);
        reply(meta, row, Map.of("orderId", "b", "state", "RELEASED", "userId", "24"));
        var batch = store.readBatch(42, List.of("a", "b"));
        assertEquals(24, batch.snapshots().get(1).userId());
        ordered.verify(hashes).hGetAll(header);
        ordered.verify(hashes).hGetAll(keyA);
        ordered.verify(hashes).hGetAll(keyB);
        ordered.verifyNoMoreInteractions();
    }

    @Test
    void incompleteOrMisorderedRepliesRequireAnAuthoritativeRecheck() {
        assertThrows(IllegalArgumentException.class, () -> store.readBatch(42, List.of()));
        assertThrows(IllegalArgumentException.class, () -> store.readBatch(42, java.util.Collections.nCopies(33, "a")));
        reply(row);
        assertNull(store.readBatch(42, List.of("a")));
        reply(meta, row);
        assertNull(store.readBatch(42, List.of("a")));
        reply(row, meta);
        assertNull(store.readBatch(42, List.of("b")));
        reply(Map.of(), meta);
        assertNull(store.readBatch(42, List.of("a")));
        reply(row, Map.of());
        assertNull(store.readBatch(42, List.of("a")));
    }
}
