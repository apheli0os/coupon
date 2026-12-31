package com.mall.coupon.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.mall.common.PageResult;
import com.mall.common.ResultCode;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.idempotent.NoDuplicateSubmit;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.CouponTemplateBloomFilter;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.dto.CouponTemplatePageQueryDTO;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.CouponTemplateAuditLog;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.vo.CouponStockReceipt;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.CouponStockOperations;
import com.mall.coupon.service.CouponTemplateAuditService;
import com.mall.coupon.service.CouponMerchantAccess;
import com.mall.coupon.service.CouponTemplateService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class CouponTemplateServiceImpl implements CouponTemplateService {

    private final CouponTemplateMapper templateMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final RedissonClient redissonClient;
    private final IdGenerator idGenerator;
    private final MultiLevelCache multiLevelCache;
    private final TransactionTemplate transactionTemplate;
    private final LuaScriptExecutor luaExecutor;
    private final CouponTemplateBloomFilter bloomFilter;
    private final CouponTemplateAuditService auditService;
    private final CouponMerchantAccess access;
    private final CouponStockOperations stockOperations;
    private RedisCouponWallet redisWallet;

    @Autowired(required = false)
    void configureRedisWallet(RedisCouponWallet wallet) {
        redisWallet = wallet;
    }

    @Override
    public Long create(CouponTemplateCreateDTO dto, Long merchantId) {
        validateCreateDto(dto);
        int target = dto.getTarget() == null ? CouponEnums.TARGET_ALL : dto.getTarget();
        CouponTemplate t = new CouponTemplate();
        t.setId(idGenerator.nextId());
        t.setMerchantId(merchantId);
        t.setName(dto.getName());
        t.setType(dto.getType());
        t.setDiscountValue(dto.getDiscountValue());
        t.setMaxDiscountAmount(dto.getMaxDiscountAmount());
        t.setThreshold(dto.getThreshold() == null ? BigDecimal.ZERO : dto.getThreshold());
        t.setTarget(target);
        t.setProductCode(target == CouponEnums.TARGET_PRODUCT ? dto.getProductCode().trim() : null);
        t.setTotal(dto.getTotal());
        t.setReceived(0);
        t.setPerUserLimit(dto.getPerUserLimit());
        t.setValidDays(dto.getValidDays());
        t.setStartTime(dto.getStartTime());
        t.setEndTime(dto.getEndTime());
        t.setStatus(CouponEnums.TEMPLATE_DRAFT);
        t.setCreateTime(LocalDateTime.now());
        t.setUpdateTime(t.getCreateTime());
        if (dto.isRedisIssuance()) {
            t.setStartTime(t.getStartTime().withNano(0));
            t.setEndTime(t.getEndTime().withNano(0));
            if (!t.getEndTime().isAfter(t.getStartTime())) {
                throw new BizException(ResultCode.PARAM_ERROR, "活动有效期不足一秒");
            }
            requireRedisWallet().seed(t);
        }
        transactionTemplate.executeWithoutResult(tx -> {
            templateMapper.insert(t);
            scheduleBloomAdd(t.getId());
            auditService.record(t.getId(), "CREATE", "total=" + t.getTotal() + ",type=" + t.getType());
        });
        return t.getId();
    }

    private void scheduleBloomAdd(Long templateId) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    bloomFilter.add(templateId);
                }
            });
            return;
        }
        bloomFilter.add(templateId);
    }

    private void validateCreateDto(CouponTemplateCreateDTO dto) {
        if (!dto.getEndTime().isAfter(dto.getStartTime())) {
            throw new BizException(ResultCode.PARAM_ERROR, "结束时间必须晚于开始时间");
        }
        if (dto.getType() != CouponEnums.TYPE_FIXED && dto.getType() != CouponEnums.TYPE_DISCOUNT) {
            throw new BizException(ResultCode.PARAM_ERROR, "券类型必须为 1(满减) 或 2(折扣)");
        }
        if (dto.getDiscountValue() == null || dto.getDiscountValue().compareTo(BigDecimal.ZERO) <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR, "优惠值必须大于 0");
        }
        if (dto.getType() == CouponEnums.TYPE_DISCOUNT) {
            if (dto.getDiscountValue().compareTo(BigDecimal.ONE) >= 0) {
                throw new BizException(ResultCode.PARAM_ERROR, "折扣券折扣率必须在 (0, 1) 之间");
            }
            if (dto.getMaxDiscountAmount() == null
                    || dto.getMaxDiscountAmount().compareTo(BigDecimal.ZERO) <= 0) {
                throw new BizException(ResultCode.PARAM_ERROR, "折扣券必须设置大于 0 的封顶优惠金额");
            }
        } else if (dto.getMaxDiscountAmount() != null
                && dto.getMaxDiscountAmount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR, "封顶优惠金额必须大于 0");
        }
        if (dto.getThreshold() != null && dto.getThreshold().compareTo(BigDecimal.ZERO) < 0) {
            throw new BizException(ResultCode.PARAM_ERROR, "使用门槛不能为负");
        }
        int target = dto.getTarget() == null ? CouponEnums.TARGET_ALL : dto.getTarget();
        if (target != CouponEnums.TARGET_ALL && target != CouponEnums.TARGET_PRODUCT) {
            throw new BizException(ResultCode.PARAM_ERROR, "适用范围必须为 0(全场) 或 1(指定商品)");
        }
        if (target == CouponEnums.TARGET_PRODUCT && !StringUtils.hasText(dto.getProductCode())) {
            throw new BizException(ResultCode.PARAM_ERROR, "指定商品券必须填写商品编码");
        }
    }

    @Override
    public void publish(Long templateId) {
        RLock lock = redissonClient.getLock(RedisKey.couponTemplateLock(templateId));
        boolean locked = false;
        try {
            locked = lock.tryLock(3, TimeUnit.SECONDS);
            if (!locked) {
                throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
            }
            LocalDateTime now = LocalDateTime.now();
            var selected = redisWallet == null ? null : redisWallet.selected(templateId);
            if (selected != null) {
                publishRedis(selected, now);
                return;
            }
            PublishContext ctx = transactionTemplate.execute(txStatus -> {
                CouponTemplate t = templateMapper.findForPublish(templateId);
                if (t == null) {
                    throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
                }
                if (t.getRedisIssueEpoch() != null) {
                    throw new BizException(ResultCode.PARAM_ERROR, "此活动使用 Redis 裁决库存");
                }
                if (Integer.valueOf(CouponEnums.TEMPLATE_ENDED).equals(t.getStatus())) {
                    throw new BizException(ResultCode.COUPON_ENDED, "活动已终止，无法重新发布");
                }
                if (!now.isBefore(t.getEndTime())) {
                    throw new BizException(ResultCode.PARAM_ERROR, "活动已结束，无法发布");
                }
                int prevStatus = t.getStatus() == null ? CouponEnums.TEMPLATE_DRAFT : t.getStatus();
                int targetStatus = now.isBefore(t.getStartTime())
                        ? CouponEnums.TEMPLATE_DRAFT : CouponEnums.TEMPLATE_ACTIVE;
                long ttl = Math.max(1L, RedisKey.activityKeyTtl(now, t.getEndTime()).toSeconds());
                boolean fresh = prevStatus == CouponEnums.TEMPLATE_DRAFT && Integer.valueOf(0).equals(t.getReceived());
                long stock = publishInventory(templateId, "prepare", fresh, t.getTotal(), ttl);
                if (prevStatus != targetStatus && templateMapper.updateStatusIfMatch(
                        templateId, prevStatus, targetStatus, now) != 1) {
                    throw new BizException(ResultCode.SYSTEM_ERROR, "优惠券模板状态已变更，请重试");
                }
                return new PublishContext(ttl, targetStatus, stock);
            });
            if (ctx == null) {
                return;
            }
            if (ctx.targetStatus() == CouponEnums.TEMPLATE_ACTIVE) {
                publishInventory(templateId, "activate", false, 0, ctx.ttl());
            }
            multiLevelCache.invalidate(RedisKey.couponTemplateCache(templateId));
            bloomFilter.add(templateId);
            auditService.record(templateId, "PUBLISH", "status=" + ctx.targetStatus() + ",remain=" + ctx.stock());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private RedisCouponWallet requireRedisWallet() {
        if (redisWallet == null) {
            throw new BizException(ResultCode.PARAM_ERROR, "当前部署未启用 Redis 裁决库存");
        }
        return redisWallet;
    }

    private void publishRedis(CouponTemplate template, LocalDateTime now) {
        if (template.getStatus() == CouponEnums.TEMPLATE_ENDED || !now.isBefore(template.getEndTime())) {
            throw new BizException(ResultCode.COUPON_ENDED);
        }
        redisWallet.open(template);
        if (!now.isBefore(template.getStartTime()) && template.getStatus() == CouponEnums.TEMPLATE_DRAFT
                && templateMapper.updateStatusIfMatch(template.getId(), CouponEnums.TEMPLATE_DRAFT, CouponEnums.TEMPLATE_ACTIVE, now) != 1) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "优惠券模板状态已变更，请重试");
        }
        multiLevelCache.invalidate(RedisKey.couponTemplateCache(template.getId()));
        bloomFilter.add(template.getId());
        auditService.record(template.getId(), "PUBLISH", "authority=REDIS");
    }

    @Override
    public CouponTemplate getDetail(Long templateId) {
        if (!bloomFilter.mightContain(templateId)) {
            return null;
        }
        return multiLevelCache.get(RedisKey.couponTemplateCache(templateId), CouponTemplate.class,
                () -> templateMapper.selectById(templateId),
                Duration.ofSeconds(RedisKey.TEMPLATE_CACHE_TTL_SECONDS));
    }

    @Override
    public List<CouponTemplate> listAll() {
        return templateMapper.selectList(access.visibleTemplates()
                .orderByDesc(CouponTemplate::getCreateTime));
    }

    @Override
    @NoDuplicateSubmit(unlockOnFinish = true)
    public void increaseStock(Long templateId, int delta) {
        stockOperations.increase(templateId, delta, null);
    }

    @Override
    public CouponStockReceipt increaseStock(Long templateId, int delta, String requestKey) {
        if (requestKey == null) {
            throw new BizException(ResultCode.PARAM_ERROR, "须提供 Idempotency-Key");
        }
        return stockOperations.increase(templateId, delta, requestKey);
    }

    @Override
    public void terminate(Long templateId) {
        RLock lock = redissonClient.getLock(RedisKey.couponTemplateLock(templateId));
        boolean locked = false;
        try {
            locked = lock.tryLock(3, 10, TimeUnit.SECONDS);
            if (!locked) {
                throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
            }
            LocalDateTime now = LocalDateTime.now();
            var selected = redisWallet == null ? null : redisWallet.selected(templateId);
            if (selected != null) {
                redisWallet.close(selected);
                templateMapper.terminate(templateId);
                multiLevelCache.invalidate(RedisKey.couponTemplateCache(templateId));
                auditService.record(templateId, "TERMINATE", "authority=REDIS");
                return;
            }
            CouponTemplate template = transactionTemplate.execute(txStatus -> {
                CouponTemplate t = templateMapper.selectById(templateId);
                if (t == null) {
                    throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
                }
                if (!Integer.valueOf(CouponEnums.TEMPLATE_ENDED).equals(t.getStatus())) {
                    templateMapper.terminate(templateId);
                }
                return t;
            });
            if (template != null) {
                Duration ttl = RedisKey.activityKeyTtl(now, template.getEndTime());
                stringRedisTemplate.opsForValue().set(
                        RedisKey.couponStatus(templateId), RedisKey.STATUS_ENDED, ttl);
                multiLevelCache.invalidate(RedisKey.couponTemplateCache(templateId));
                auditService.record(templateId, "TERMINATE", "terminated");
                log.info("优惠券模板已提前终止 templateId={}", templateId);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    @Override
    public PageResult<CouponTemplate> pageQuery(CouponTemplatePageQueryDTO query) {
        CouponTemplatePageQueryDTO effective = query == null ? new CouponTemplatePageQueryDTO() : query;
        long pageNum = Math.max(1L, effective.getPageNum());
        long pageSize = Math.min(100L, Math.max(1L, effective.getPageSize()));
        LambdaQueryWrapper<CouponTemplate> wrapper = access.visibleTemplates()
                .like(StringUtils.hasText(effective.getName()), CouponTemplate::getName,
                        effective.getName() == null ? null : effective.getName().trim())
                .eq(effective.getType() != null, CouponTemplate::getType, effective.getType())
                .eq(effective.getStatus() != null, CouponTemplate::getStatus, effective.getStatus())
                .eq(effective.getTarget() != null, CouponTemplate::getTarget, effective.getTarget())
                .eq(StringUtils.hasText(effective.getProductCode()), CouponTemplate::getProductCode,
                        effective.getProductCode() == null ? null : effective.getProductCode().trim())
                .orderByDesc(CouponTemplate::getCreateTime);
        Page<CouponTemplate> page = templateMapper.selectPage(new Page<>(pageNum, pageSize), wrapper);
        if (page == null) {
            return PageResult.of(pageNum, pageSize, 0L, List.of());
        }
        return PageResult.of(page.getCurrent(), page.getSize(), page.getTotal(), page.getRecords());
    }

    @Override
    public List<CouponTemplateAuditLog> listAudits(Long templateId) {
        return auditService.listByTemplate(templateId);
    }

    private long publishInventory(long template, String phase, boolean fresh, int total, long ttl) {
        List<String> keys = List.of(RedisKey.couponStock(template), RedisKey.couponStatus(template),
                RedisKey.couponClaimHash(template), RedisKey.couponClaimPayloads(template),
                RedisKey.couponClaimsDue(template), RedisKey.couponClaimRevision(template), RedisKey.couponStockTotal(template));
        long[] result = luaExecutor.parse(luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH,
                keys, phase, fresh ? 1 : 0, total, ttl));
        if (result[0] != 1) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "模板库存待核对，暂缓开放领取");
        }
        return result[1];
    }

    private record PublishContext(long ttl, int targetStatus, long stock) {
    }
}
