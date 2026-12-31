package com.mall.coupon.job;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.RedisKey;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.CouponTemplateService;
import com.mall.coupon.service.impl.RedisCouponWallet;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class CouponTemplateActivationJob {

    private final CouponTemplateMapper templateMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final MultiLevelCache multiLevelCache;
    private final RedissonClient redissonClient;
    private final CouponTemplateService templateService;
    private RedisCouponWallet redisWallet;

    @Autowired(required = false)
    void configureRedisWallet(RedisCouponWallet wallet) {
        redisWallet = wallet;
    }

    @Scheduled(fixedDelayString = "${mall.coupon.activate-scan-ms:10000}", initialDelay = 10000)
    public void syncTemplateStatus() {
        RLock lock = redissonClient.getLock(RedisKey.couponActivateJobLock());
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
        List<CouponTemplate> candidates = templateMapper.selectList(new LambdaQueryWrapper<CouponTemplate>()
                .in(CouponTemplate::getStatus, List.of(CouponEnums.TEMPLATE_DRAFT, CouponEnums.TEMPLATE_ACTIVE))
                .le(CouponTemplate::getStartTime, now)
                .gt(CouponTemplate::getEndTime, now));
        for (CouponTemplate template : candidates) {
            var selected = redisWallet == null ? null : redisWallet.selected(template.getId());
            if (selected != null) {
                try {
                    if (selected.getStatus() == CouponEnums.TEMPLATE_DRAFT && redisWallet.published(selected)) {
                        templateMapper.updateStatusIfMatch(
                                selected.getId(), CouponEnums.TEMPLATE_DRAFT, CouponEnums.TEMPLATE_ACTIVE, now);
                        multiLevelCache.invalidate(RedisKey.couponTemplateCache(selected.getId()));
                    }
                } catch (RuntimeException failure) {
                    log.warn("Redis 优惠券模板激活未完成 templateId={}", selected.getId(), failure);
                }
            } else if (RedisKey.STATUS_PREHEATED.equals(stringRedisTemplate.opsForValue()
                    .get(RedisKey.couponStatus(template.getId())))) {
                try {
                    templateService.publish(template.getId());
                } catch (RuntimeException e) {
                    log.warn("优惠券模板激活未完成 templateId={}", template.getId(), e);
                }
            }
        }
    }

    private void endExpired(LocalDateTime now) {
        List<CouponTemplate> expired = templateMapper.selectList(new LambdaQueryWrapper<CouponTemplate>()
                .in(CouponTemplate::getStatus, List.of(CouponEnums.TEMPLATE_DRAFT, CouponEnums.TEMPLATE_ACTIVE))
                .le(CouponTemplate::getEndTime, now));
        for (CouponTemplate candidate : expired) {
            if (!endTemplate(candidate.getId(), now)) {
                return;
            }
        }
    }

    private boolean endTemplate(Long templateId, LocalDateTime now) {
        RLock templateLock = redissonClient.getLock(RedisKey.couponTemplateLock(templateId));
        boolean locked = false;
        try {
            locked = templateLock.tryLock(0, TimeUnit.SECONDS);
            if (!locked) {
                return true;
            }
            CouponTemplate latest = templateMapper.selectById(templateId);
            if (latest == null || latest.getStatus() == null) {
                return true;
            }
            int currentStatus = latest.getStatus();
            if (currentStatus == CouponEnums.TEMPLATE_ENDED || latest.getEndTime().isAfter(now)) {
                return true;
            }
            var selected = redisWallet == null ? null : redisWallet.selected(templateId);
            if (selected != null) {
                try {
                    redisWallet.close(selected);
                    templateMapper.updateStatusIfMatch(templateId, currentStatus, CouponEnums.TEMPLATE_ENDED, now);
                    multiLevelCache.invalidate(RedisKey.couponTemplateCache(templateId));
                } catch (RuntimeException failure) {
                    log.warn("Redis 优惠券模板结束未确认 templateId={}", templateId, failure);
                }
                return true;
            }
            String statusKey = RedisKey.couponStatus(latest.getId());
            if (currentStatus == CouponEnums.TEMPLATE_DRAFT) {
                String status = stringRedisTemplate.opsForValue().get(statusKey);
                if (!RedisKey.STATUS_PREHEATED.equals(status) && !RedisKey.STATUS_RECONCILE.equals(status)) {
                    return true;
                }
            }
            int targetStatus = CouponEnums.TEMPLATE_ENDED;
            if (templateMapper.updateStatusIfMatch(latest.getId(), currentStatus, targetStatus, now) > 0) {
                Duration ttl = RedisKey.activityKeyTtl(now, latest.getEndTime());
                stringRedisTemplate.opsForValue().set(statusKey, RedisKey.STATUS_ENDED, ttl);
                multiLevelCache.invalidate(RedisKey.couponTemplateCache(latest.getId()));
                log.info("优惠券模板到期自动结束 templateId={}", latest.getId());
            }
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            if (locked && templateLock.isHeldByCurrentThread()) {
                templateLock.unlock();
            }
        }
    }
}
