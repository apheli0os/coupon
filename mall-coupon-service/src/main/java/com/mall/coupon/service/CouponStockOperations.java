package com.mall.coupon.service;

import com.mall.common.ResultCode;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.CouponTemplateAuditLog;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.vo.CouponStockReceipt;
import com.mall.coupon.domain.vo.CouponStockReceipt.State;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper.Operation;
import com.mall.coupon.mapper.CouponStockOperationMapper.Work;
import com.mall.coupon.mapper.CouponTemplateAuditLogMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.impl.CouponTemplateBuckets;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

@Slf4j
@Service
@RequiredArgsConstructor
public final class CouponStockOperations {
    private static final Pattern REQUEST_KEY = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final int CONFLICT = 409;
    private final CouponStockOperationMapper operations;
    private final CouponIssueMapper issuance;
    private final CouponTemplateMapper templates;
    private final CouponTemplateAuditLogMapper audits;
    private final CouponMerchantAccess access;
    private final IdGenerator ids;
    private final RedissonClient redisson;
    private final TransactionTemplate transactions;
    private final LuaScriptExecutor scripts;
    private final MultiLevelCache cache;
    private final MeterRegistry metrics;
    private volatile CouponTemplateBuckets templateBuckets;

    @Autowired(required = false)
    void attachTemplateBuckets(CouponTemplateBuckets buckets) {
        templateBuckets = buckets;
    }

    private record Actor(long userId, String role, Long merchantId) { }

    public CouponStockReceipt increase(long templateId, int delta, String requestKey) {
        Long merchant = access.issuerForManagement();
        if (merchant != null) {
            access.requireManagement(templateId);
        }
        var actor = new Actor(UserContext.getRequired(), merchant == null ? CommonConstant.ROLE_ADMIN : CommonConstant.ROLE_MERCHANT, merchant);
        if (delta <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR, "增发数量必须大于 0");
        }
        if (requestKey != null) {
            requireRequestKey(requestKey);
            var prior = operations.byRequest(templateId, requestKey);
            if (prior != null) {
                return replay(prior, actor, delta);
            }
        }
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Stock operation needs an independent commit before projection");
        }
        String operationId = UUID.randomUUID().toString();
        String key = requestKey == null ? "!" + operationId : requestKey;
        RLock lock = redisson.getLock(RedisKey.couponTemplateLock(templateId));
        boolean locked = false;
        try {
            locked = lock.tryLock(3, TimeUnit.SECONDS);
            if (!locked) {
                var prior = operations.byRequest(templateId, key);
                if (prior != null) {
                    return replay(prior, actor, delta);
                }
                throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
            }
            var operation = register(templateId, actor, delta, key, operationId);
            if (!operationId.equals(operation.operationId())) {
                return replay(operation, actor, delta);
            }
            return deliver(operation);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
        } finally {
            if (locked) {
                unlock(lock, templateId);
            }
        }
    }

    public static void requireRequestKey(String key) {
        if (key == null || !REQUEST_KEY.matcher(key).matches()) {
            throw new BizException(ResultCode.PARAM_ERROR, "须提供有效的 Idempotency-Key");
        }
    }

    private CouponStockReceipt replay(Operation prior, Actor actor, int delta) {
        if (prior.operatorId() != actor.userId() || !prior.operatorRole().equals(actor.role())
                || !Objects.equals(prior.merchantId(), actor.merchantId()) || prior.delta() != delta) {
            count("conflict");
            throw new BizException(CONFLICT, "该 Idempotency-Key 已用于不同的增发操作，请核对原操作身份与数量");
        }
        count("replay");
        return prior.receipt();
    }

    private Operation register(long id, Actor actor, int delta, String key, String operationId) {
        try {
            return Objects.requireNonNull(transactions.execute(tx -> registerLocked(id, actor, delta, key, operationId)));
        } catch (TransactionException | DataAccessException failure) {
            var prior = operations.byRequest(id, key);
            if (prior == null) {
                throw failure;
            }
            return prior;
        }
    }

    private Operation registerLocked(long id, Actor actor, int delta, String key, String operationId) {
        CouponTemplate template = templates.findForPublish(id);
        if (template == null || actor.merchantId() != null && !actor.merchantId().equals(template.getMerchantId())) {
            throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
        }
        if (template.getRedisIssueEpoch() != null) {
            throw new BizException(ResultCode.PARAM_ERROR, "Redis 裁决活动的库存总额已固定");
        }
        var existing = operations.byRequest(id, key);
        if (existing != null) {
            return existing;
        }
        if (ended(template)) {
            throw new BizException(ResultCode.COUPON_ENDED, "活动已结束，无法增发库存");
        }
        int before = template.getTotal();
        if (before < 0 || delta > Integer.MAX_VALUE - before) {
            throw new BizException(ResultCode.PARAM_ERROR, "增发后总额超出库存范围");
        }
        var operation = new Operation(operationId, id, actor.userId(), actor.role(), actor.merchantId(),
                delta, before, before + delta, State.PENDING);
        Integer previous = operations.lastTotal(id);
        if (previous == null) {
            project("bind", template, operation, occupied(template));
        } else if (previous > before) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "发行总量低于历史记录，请先核账");
        }
        if (templates.increaseTotal(id, delta) != 1) {
            throw new BizException(ResultCode.COUPON_ENDED, "活动已结束，无法增发库存");
        }
        CouponTemplateBuckets buckets = templateBuckets;
        if (buckets != null && buckets.enabled()) {
            buckets.distributeIncrease(id, delta);
        }
        if (operations.insert(operation, key) != 1) {
            throw new IllegalStateException("Stock operation not persisted");
        }
        audit(operation);
        return operation;
    }

    private void audit(Operation operation) {
        var entry = new CouponTemplateAuditLog();
        entry.setId(ids.nextId());
        entry.setTemplateId(operation.templateId());
        entry.setOperatorId(operation.operatorId());
        entry.setAction("INCREASE_STOCK");
        entry.setDetail("delta=" + operation.delta() + ",total=" + operation.afterTotal() + ",operationId=" + operation.operationId());
        entry.setTraceId(MDC.get(CommonConstant.MDC_TRACE_ID));
        entry.setCreateTime(LocalDateTime.now());
        if (audits.insert(entry) != 1) {
            throw new IllegalStateException("Stock audit not persisted");
        }
    }

    public void recover(Work item) {
        RLock lock = redisson.getLock(RedisKey.couponTemplateLock(item.templateId()));
        boolean locked = false;
        try {
            locked = lock.tryLock(0, TimeUnit.SECONDS);
            if (!locked) {
                count("deferred");
                return;
            }
            var operation = operations.byId(item.operationId());
            if (operation != null && operation.templateId() == item.templateId() && operation.state() == State.PENDING) {
                deliver(operation);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            count("deferred");
        } finally {
            if (locked) {
                unlock(lock, item.templateId());
            }
        }
    }

    private CouponStockReceipt deliver(Operation operation) {
        try {
            boolean confirmed = Boolean.TRUE.equals(transactions.execute(tx -> projectLocked(operation)));
            cache.invalidate(RedisKey.couponTemplateCache(operation.templateId()));
            if (confirmed && operations.applied(operation.operationId()) == 1) {
                count("applied");
                return new CouponStockReceipt(operation.operationId(), operation.afterTotal(), State.APPLIED);
            }
            count("deferred");
        } catch (RuntimeException failure) {
            count("error");
            log.warn("Stock operation awaiting recovery template={} operation={}", operation.templateId(), operation.operationId(), failure);
        }
        return operation.receipt();
    }

    private boolean projectLocked(Operation operation) {
        var template = templates.findForPublish(operation.templateId());
        if (template == null || template.getRedisIssueEpoch() != null || template.getTotal() < operation.afterTotal()) {
            return false;
        }
        if (ended(template)) {
            return true;
        }
        int occupied = occupied(template);
        long outcome = project("apply", template, operation, occupied);
        if (outcome == -2 && operations.pendingAt(operation.templateId(), operation.beforeTotal()) == 0) {
            outcome = project("verify", template, operation, occupied);
        }
        return outcome == 1;
    }

    private int occupied(CouponTemplate template) {
        long occupied = template.getReceived().longValue() + issuance.pending(template.getId());
        if (occupied < 0 || occupied > template.getTotal()) {
            throw new IllegalStateException("Coupon issuance exceeds available stock for template " + template.getId());
        }
        return Math.toIntExact(occupied);
    }

    private long project(String phase, CouponTemplate template, Operation operation, int occupied) {
        long id = operation.templateId();
        long ttl = RedisKey.activityKeyTtl(LocalDateTime.now(), template.getEndTime()).toSeconds();
        var keys = List.of(RedisKey.couponStock(id), RedisKey.couponStatus(id), RedisKey.couponClaimHash(id),
                RedisKey.couponClaimPayloads(id), RedisKey.couponClaimsDue(id), RedisKey.couponClaimRevision(id),
                RedisKey.couponStockTotal(id));
        var result = scripts.execute(LuaScriptExecutor.SCRIPT_COUPON_STOCK_INCR_IF_PRESENT, keys, phase,
                operation.beforeTotal(), operation.afterTotal(), template.getTotal(), occupied, template.getStatus(), ttl);
        if (result.size() != 2) {
            throw new IllegalStateException("Missing stock projection outcome");
        }
        return result.get(0);
    }

    private static boolean ended(CouponTemplate template) {
        return Integer.valueOf(CouponEnums.TEMPLATE_ENDED).equals(template.getStatus()) || !template.getEndTime().isAfter(LocalDateTime.now());
    }

    private void unlock(RLock lock, long templateId) {
        try {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        } catch (RuntimeException failure) {
            log.warn("Stock lock release unconfirmed for template {}", templateId, failure);
        }
    }

    private void count(String outcome) {
        metrics.counter("mall.coupon.stock.increase.attempts", "outcome", outcome).increment();
    }
}
