package com.mall.coupon.cache;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.mapper.CouponTemplateMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Executor;

@Slf4j
@Component
@RequiredArgsConstructor
public class CouponTemplateBloomFilter {

    private static final long EXPECTED_INSERTIONS = 100_000L;
    private static final double FALSE_PROBABILITY = 0.001D;
    static final int WARMUP_BATCH_SIZE = 128;

    private final RedissonClient redissonClient;
    private final CouponTemplateMapper templateMapper;
    private final BusinessMetrics businessMetrics;
    private volatile long[] knownIds;
    private volatile boolean serving;
    private volatile Executor deferred;
    private volatile boolean eager;
    private boolean warming;
    private boolean invalidated;

    @Autowired
    void configure(@Qualifier("applicationTaskExecutor") ObjectProvider<Executor> workers,
                   @Value("${mall.coupon.template-bloom.eager:false}") boolean eager) {
        this.eager = eager;
        if (!eager) {
            deferred = task -> workers.ifAvailable(worker -> worker.execute(task));
        }
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        serving = true;
        if (eager) {
            warmup();
        }
    }

    private void requestWarmup() {
        if (!serving || deferred == null) {
            return;
        }
        Executor worker;
        synchronized (this) {
            worker = deferred;
            deferred = null;
        }
        if (worker != null) {
            try {
                worker.execute(this::warmup);
            } catch (RuntimeException error) {
                log.warn("Cannot schedule template filter warmup, using normal lookup", error);
            }
        }
    }

    public void warmup() {
        if (!beginWarmup()) {
            return;
        }
        long[] verified = null;
        try {
            RBloomFilter<Long> bloom = redissonClient.getBloomFilter(RedisKey.couponTemplateBloomFilter());
            boolean fresh = bloom.tryInit(EXPECTED_INSERTIONS, FALSE_PROBABILITY);
            List<CouponTemplate> rows = templateMapper.selectList(
                    new LambdaQueryWrapper<CouponTemplate>()
                            .select(CouponTemplate::getId)
                            .orderByAsc(CouponTemplate::getId)
                            .last("LIMIT " + (EXPECTED_INSERTIONS + 1)));
            if (rows == null || rows.size() > EXPECTED_INSERTIONS) {
                log.warn("Template snapshot missing or exceeds filter capacity {}", EXPECTED_INSERTIONS);
                return;
            }
            var ids = rows.stream().map(CouponTemplate::getId).toList();
            long[] snapshot = ids.stream().mapToLong(Long::longValue).toArray();
            Arrays.sort(snapshot);
            for (int start = 0; start < ids.size(); start += WARMUP_BATCH_SIZE) {
                var chunk = ids.subList(start, Math.min(start + WARMUP_BATCH_SIZE, ids.size()));
                if (!fresh && bloom.contains(chunk) == chunk.size()) {
                    businessMetrics.recordBloomWarmup(false, chunk.size());
                } else {
                    bloom.add(chunk);
                    businessMetrics.recordBloomWarmup(true, chunk.size());
                }
            }
            verified = snapshot;
        } catch (Exception e) {
            log.warn("初始化券模板布隆过滤器失败，降级直通回源", e);
        } finally {
            finishWarmup(verified);
        }
    }

    private synchronized boolean beginWarmup() {
        if (warming) {
            return false;
        }
        knownIds = null;
        deferred = null;
        warming = true;
        invalidated = false;
        return true;
    }

    private synchronized void finishWarmup(long[] snapshot) {
        knownIds = invalidated ? null : snapshot;
        warming = false;
    }

    private synchronized boolean canUpdate() {
        return serving || warming || knownIds != null;
    }

    private synchronized void disable() {
        knownIds = null;
        invalidated = true;
    }

    public void add(Long templateId) {
        if (templateId == null || !canUpdate()) {
            return;
        }
        try {
            RBloomFilter<Long> bloom = redissonClient.getBloomFilter(RedisKey.couponTemplateBloomFilter());
            if (!bloom.isExists()) {
                disable();
                return;
            }
            bloom.add(templateId);
        } catch (Exception e) {
            disable();
            log.warn("写入券模板布隆过滤器失败，降级直通回源 templateId={}", templateId, e);
        }
    }

    public boolean mightContain(Long templateId) {
        if (templateId == null) {
            return false;
        }
        long[] snapshot = knownIds;
        if (snapshot == null) {
            requestWarmup();
            return true;
        }
        if (Arrays.binarySearch(snapshot, templateId) >= 0) {
            return true;
        }
        try {
            RBloomFilter<Long> bloom = redissonClient.getBloomFilter(RedisKey.couponTemplateBloomFilter());
            if (!bloom.isExists()) {
                disable();
                return true;
            }
            boolean present = bloom.contains(templateId);
            if (!present) {
                businessMetrics.recordCouponBloomRejected();
            }
            return present;
        } catch (Exception e) {
            disable();
            log.warn("查询券模板布隆过滤器失败，降级放行 templateId={}", templateId, e);
            return true;
        }
    }
}
