package com.mall.order.job;

import com.mall.common.seckill.SeckillReservationStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RFuture;
import org.redisson.client.RedisClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.client.protocol.RedisCommands;
import org.redisson.client.protocol.decoder.ListScanResult;
import org.redisson.command.CommandAsyncExecutor;
import org.redisson.connection.ConnectionManager;
import org.redisson.connection.MasterSlaveEntry;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class SeckillRecoveryDiscoveryTest {

    private final SeckillReservationStore reservations = mock(SeckillReservationStore.class);
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final SeckillRecoveryDiscovery discovery = new SeckillRecoveryDiscovery(reservations, redis, registry);

    @AfterEach
    void stopWorker() {
        discovery.stopLegacyScan();
    }

    @Test
    void skipsMalformedMembersInTheMiddleOfAFullPageAndContinuesAfterItsLastMember() {
        Instant today = Instant.now().truncatedTo(ChronoUnit.DAYS);
        Set<String> catalogPage = IntStream.rangeClosed(1, 31).mapToObj(Integer::toString).collect(Collectors.toSet());
        catalogPage.add("zzz");
        when(reservations.recoveryActivityIds(eq(today), anyInt(), isNull(), eq(32))).thenReturn(catalogPage);
        when(reservations.recoveryActivityIds(eq(today), anyInt(), eq("zzz"), eq(32))).thenReturn(Set.of("32"));

        assertEquals(IntStream.rangeClosed(1, 31).mapToObj(i -> (long) i).collect(Collectors.toSet()),
                new HashSet<>(discovery.nextPage()));
        for (int shard = 1; shard < 16; shard++) {
            assertEquals(31, discovery.nextPage().size());
        }
        for (int page = 0; page < 8; page++) {
            assertTrue(discovery.nextPage().isEmpty());
        }
        assertEquals(List.of(32L), discovery.nextPage());
        assertEquals(16, registry.get("mall.order.seckill.recovery.discovery.malformed").counter().count());
    }

    @Test
    void rotatesAcrossAllShardsAndThreeDaysEvenWhenTheCatalogIsEmpty() {
        Set<String> visited = new HashSet<>();
        when(reservations.recoveryActivityIds(any(), anyInt(), isNull(), eq(32))).thenAnswer(invocation -> {
            visited.add(invocation.getArgument(0) + "/" + invocation.getArgument(1));
            return Set.of();
        });
        for (int page = 0; page < 12; page++) {
            assertTrue(discovery.nextPage().isEmpty());
        }
        assertEquals(48, visited.size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void legacyScanLimitsServerStepsEvenWhenTheFirstResponseHasNoMatchingKeys() {
        Redisson nativeRedis = mock(Redisson.class);
        RedisConnection connection = mock(RedisConnection.class);
        CommandAsyncExecutor executor = mock(CommandAsyncExecutor.class);
        ConnectionManager manager = mock(ConnectionManager.class);
        MasterSlaveEntry entry = mock(MasterSlaveEntry.class);
        RedisClient client = mock(RedisClient.class);
        when(connection.getNativeConnection()).thenReturn(nativeRedis);
        when(nativeRedis.getCommandExecutor()).thenReturn(executor);
        when(executor.getConnectionManager()).thenReturn(manager);
        when(manager.getEntrySet()).thenReturn(List.of(entry));
        when(entry.getClient()).thenReturn(client);
        when(redis.execute(any(RedisCallback.class))).thenAnswer(invocation ->
                invocation.<RedisCallback<List<Long>>>getArgument(0).doInRedis(connection));

        mockScan(executor, entry, client, "0", "20", List.of());
        mockScan(executor, entry, client, "20", "40", List.of());
        mockScan(executor, entry, client, "40", "0", List.of("seckill:{289}:reservations:due", "seckill:{1}:status"));

        discovery.scanLegacyPage();
        verify(executor).getConnectionManager();
        verify(executor).readAsync(client, entry, StringCodec.INSTANCE, RedisCommands.SCAN,
                "0", "MATCH", "seckill:{*}:reservations:due", "COUNT", 256L);
        verify(executor).readAsync(client, entry, StringCodec.INSTANCE, RedisCommands.SCAN,
                "20", "MATCH", "seckill:{*}:reservations:due", "COUNT", 256L);
        verify(executor, org.mockito.Mockito.times(2)).get(any(RFuture.class));
        verifyNoMoreInteractions(executor);

        discovery.scanLegacyPage();
        assertEquals(List.of(289L), discovery.nextPage());
    }

    @SuppressWarnings("unchecked")
    private static void mockScan(CommandAsyncExecutor executor, MasterSlaveEntry entry, RedisClient client,
                                 String from, String to, List<String> keys) {
        RFuture<ListScanResult<String>> response = mock(RFuture.class);
        when(executor.<ListScanResult<String>, ListScanResult<String>>readAsync(client, entry, StringCodec.INSTANCE,
                RedisCommands.SCAN, from, "MATCH", "seckill:{*}:reservations:due", "COUNT", 256L)).thenReturn(response);
        when(executor.get(response)).thenReturn(new ListScanResult<>(to, keys));
    }
}
