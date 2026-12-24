package com.mall.seckill.job;

import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;

import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.RedisKey;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.SeckillActivityMapper.ExpiryCandidate;
import com.mall.seckill.service.SeckillActivityService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static com.mall.seckill.job.SeckillActivityActivationJob.PAGE_SIZE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillActivityActivationJobTest {
    private final SeckillActivityMapper mapper = mock(SeckillActivityMapper.class);
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    private final ValueOperations<String, String> values = mock(ValueOperations.class);
    private final MultiLevelCache cache = mock(MultiLevelCache.class);
    private final RedissonClient redisson = mock(RedissonClient.class);
    private final RLock lock = mock(RLock.class);
    private final SeckillActivityService service = mock(SeckillActivityService.class);
    private final SeckillActivityActivationJob job = new SeckillActivityActivationJob(mapper, redis, cache, redisson, service,
            new SeckillAdmissionProperties(Mode.SQL_DURABLE));
    private final LocalDateTime ended = LocalDateTime.now().minusHours(1);

    @BeforeEach
    void acquireSchedulerLock() throws Exception {
        when(redisson.getLock(RedisKey.seckillActivateJobLock())).thenReturn(lock);
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        when(redis.opsForValue()).thenReturn(values);
    }

    @Test
    void durableExpiryLeavesTheClosedEpochOwnedByLuaIncludingExpiredPreheat() {
        var durable = new SeckillActivityActivationJob(mapper, redis, cache, redisson, service,
                new SeckillAdmissionProperties(Mode.REDIS_KAFKA_DURABLE));
        when(mapper.dueShardedPreheats(any())).thenReturn(List.of(250L));
        when(mapper.highestActivityId()).thenReturn(250L);
        when(mapper.dueExpiries(any(), eq(0L), eq(250L), eq(PAGE_SIZE)))
                .thenReturn(List.of(new ExpiryCandidate(200, ended, false), new ExpiryCandidate(201, ended, true)));
        when(values.get(RedisKey.seckillStatus(200L))).thenReturn("K:0:9");
        when(service.end(200L)).thenReturn(true);
        when(service.end(201L)).thenReturn(true);
        durable.syncActivityStatus();
        verify(service).activatePreheated(250L);
        verify(service).end(200L);
        verify(service).end(201L);
        verify(service, never()).reclaimExpiredDraft(200L);
        verify(values, never()).set(any(), any(), any(java.time.Duration.class));
        verify(cache).invalidate(RedisKey.seckillActivityCache(201L));
    }

    @Test
    void shardedSchedulerInspectsNativeDraftsForRedisPreheat() {
        var sharded = new SeckillActivityActivationJob(mapper, redis, cache, redisson, service,
                new SeckillAdmissionProperties(Mode.REDIS_SHARDED));
        when(mapper.dueShardedPreheats(any())).thenReturn(List.of(250L));
        when(mapper.highestActivityId()).thenReturn(250L);
        when(mapper.dueExpiries(any(), eq(0L), eq(250L), eq(PAGE_SIZE)))
                .thenReturn(List.of(new ExpiryCandidate(200, ended, false), new ExpiryCandidate(201, ended, false)));
        when(values.get(RedisKey.seckillStatus(200L))).thenReturn(RedisKey.STATUS_ACTIVE);
        when(values.get(RedisKey.seckillStatus(201L))).thenReturn(RedisKey.STATUS_CLOSING);
        sharded.syncActivityStatus();
        verify(service).activatePreheated(250L);
        verify(service).end(200L);
        verify(service).end(201L);
        verify(mapper, never()).duePreheats(any());
    }

    @Test
    void durableAdmissionsExpireWithoutRedisAndOnlyProvenLegacyDraftsChangeState() {
        when(mapper.highestActivityId()).thenReturn(250L);
        when(mapper.duePreheats(any())).thenReturn(List.of(250L));
        when(mapper.dueExpiries(any(), eq(0L), eq(250L), eq(PAGE_SIZE))).thenReturn(List.of(
                new ExpiryCandidate(200, ended, true), new ExpiryCandidate(201, ended, false)));
        when(mapper.legacyExpiryProbes(any(), eq(0L), eq(250L), eq(PAGE_SIZE))).thenReturn(List.of(
                new ExpiryCandidate(202, ended, false), new ExpiryCandidate(203, ended, false),
                new ExpiryCandidate(204, ended, false)));
        when(values.get(RedisKey.seckillStatus(202L))).thenReturn(RedisKey.STATUS_PREHEATED);
        when(values.get(RedisKey.seckillStatus(203L))).thenReturn(RedisKey.STATUS_RECONCILE);
        when(service.end(200L)).thenReturn(true);
        when(service.end(202L)).thenReturn(true);
        when(service.end(203L)).thenReturn(true);

        job.syncActivityStatus();

        verify(service).activatePreheated(250L);
        verify(values, never()).get(RedisKey.seckillStatus(200L));
        verify(service).reclaimExpiredDraft(201L);
        verify(values, never()).set(eq(RedisKey.seckillStatus(201L)), any(), any(Duration.class));
        verify(service, never()).end(204L);
        verify(service, never()).reclaimExpiredDraft(204L);
        for (long id : List.of(200L, 202L, 203L)) {
            verify(values).set(eq(RedisKey.seckillStatus(id)), eq(RedisKey.STATUS_ENDED), any(Duration.class));
            verify(cache).invalidate(RedisKey.seckillActivityCache(id));
        }
    }

    @Test
    void fullLegacyPageAndFailingPublishedRowCannotStarveLaterWorkAsNewIdsArrive() {
        long boundary = PAGE_SIZE + 2;
        when(mapper.highestActivityId()).thenReturn(boundary, boundary + 1, boundary + 2);
        when(mapper.dueExpiries(any(), eq(0L), eq(boundary), eq(PAGE_SIZE))).thenReturn(List.of(
                new ExpiryCandidate(1, ended, true), new ExpiryCandidate(2, ended, true)));
        doThrow(new IllegalStateException("retry")).when(service).end(1L);
        var historical = LongStream.rangeClosed(1, PAGE_SIZE)
                .mapToObj(id -> new ExpiryCandidate(id, ended, false)).toList();
        when(mapper.legacyExpiryProbes(any(), eq(0L), eq(boundary), eq(PAGE_SIZE))).thenReturn(historical);
        when(mapper.legacyExpiryProbes(any(), eq((long) PAGE_SIZE), eq(boundary), eq(PAGE_SIZE)))
                .thenReturn(List.of(new ExpiryCandidate(boundary, ended, false)));
        when(values.get(RedisKey.seckillStatus(boundary))).thenReturn(RedisKey.STATUS_PREHEATED);
        when(mapper.dueExpiries(any(), eq(0L), eq(boundary + 1), eq(PAGE_SIZE)))
                .thenReturn(List.of(new ExpiryCandidate(1, ended, true)));

        job.syncActivityStatus();
        job.syncActivityStatus();
        job.syncActivityStatus();

        verify(service, times(2)).end(1L);
        verify(service).end(2L);
        verify(service).end(boundary);
        verify(service, never()).reclaimExpiredDraft(3L);
        verify(mapper).legacyExpiryProbes(any(), eq(0L), eq(boundary + 2), eq(PAGE_SIZE));
    }
}
