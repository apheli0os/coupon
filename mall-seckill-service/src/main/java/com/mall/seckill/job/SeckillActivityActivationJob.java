package com.mall.seckill.job;

import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.RedisKey;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.SeckillActivityMapper.ExpiryCandidate;
import com.mall.seckill.service.SeckillActivityService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@ConditionalOnProperty(name = "mall.kafka.hot-peer", havingValue = "false", matchIfMissing = true)
@RequiredArgsConstructor
public class SeckillActivityActivationJob {

    static final int PAGE_SIZE = 64;
    private final SeckillActivityMapper activityMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final MultiLevelCache multiLevelCache;
    private final RedissonClient redissonClient;
    private final SeckillActivityService activityService;
    private final SeckillAdmissionProperties admissionMode;
    private final ScanWindow due = new ScanWindow();
    private final ScanWindow legacy = new ScanWindow();

    private static class ScanWindow {
        private long after;
        private long through;

        void advance(List<ExpiryCandidate> rows) {
            if (rows.size() < PAGE_SIZE || rows.get(rows.size() - 1).id() == through) {
                after = 0;
                through = 0;
            } else {
                after = rows.get(rows.size() - 1).id();
            }
        }
    }

    @Scheduled(fixedDelayString = "${mall.seckill.activate-scan-ms:10000}", initialDelay = 10000)
    public void syncActivityStatus() {
        RLock lock = redissonClient.getLock(RedisKey.seckillActivateJobLock());
        boolean locked = false;
        try {
            locked = lock.tryLock(0, TimeUnit.SECONDS);
            if (!locked) {
                return;
            }
            LocalDateTime now = LocalDateTime.now();
            activatePreheated(now);
            endExpired(now);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private void activatePreheated(LocalDateTime now) {
        List<Long> candidates = admissionMode.redisSharded() || admissionMode.redisKafkaDurable()
                ? activityMapper.dueShardedPreheats(now) : activityMapper.duePreheats(now);
        for (long id : candidates) {
            try {
                activityService.activatePreheated(id);
            } catch (RuntimeException e) {
                log.warn("秒杀活动激活未完成 activityId={}", id, e);
            }
        }
    }

    private void endExpired(LocalDateTime now) {
        long latest = activityMapper.highestActivityId();
        if (latest == 0) {
            return;
        }
        if (due.through == 0) {
            due.through = latest;
        }
        finishPage(now, activityMapper.dueExpiries(now, due.after, due.through, PAGE_SIZE), due, false);
        if (legacy.through == 0) {
            legacy.through = latest;
        }
        finishPage(now, activityMapper.legacyExpiryProbes(now, legacy.after, legacy.through, PAGE_SIZE), legacy, true);
    }

    private void finishPage(LocalDateTime now, List<ExpiryCandidate> rows, ScanWindow window, boolean probeOnly) {
        for (var row : rows) {
            try {
                endCandidate(now, row, probeOnly);
            } catch (RuntimeException e) {
                log.warn("秒杀活动到期处理失败 activityId={}", row.id(), e);
            }
        }
        window.advance(rows);
    }

    private void endCandidate(LocalDateTime now, ExpiryCandidate row, boolean probeOnly) {
        String statusKey = RedisKey.seckillStatus(row.id());
        String state = row.published() ? null : stringRedisTemplate.opsForValue().get(statusKey);
        boolean published = row.published() || RedisKey.STATUS_PREHEATED.equals(state) || RedisKey.STATUS_RECONCILE.equals(state)
                || admissionMode.redisKafkaDurable() && state != null && state.startsWith("K:")
                || admissionMode.redisSharded() && (RedisKey.STATUS_ACTIVE.equals(state) || RedisKey.STATUS_CLOSING.equals(state));
        boolean ended = published ? activityService.end(row.id()) : !probeOnly && activityService.reclaimExpiredDraft(row.id());
        if (!ended) {
            return;
        }
        if (!admissionMode.redisKafkaDurable()) {
            Duration ttl = RedisKey.activityKeyTtl(now, row.endTime());
            stringRedisTemplate.opsForValue().set(statusKey, RedisKey.STATUS_ENDED, ttl);
        }
        multiLevelCache.invalidate(RedisKey.seckillActivityCache(row.id()));
        log.info("秒杀活动到期自动结束 activityId={}", row.id());
    }
}
