package com.mall.seckill.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

@Service
@Slf4j
@RequiredArgsConstructor
public class AdmissionInventory {
    private final AdmissionMapper admissions;
    private final SeckillActivityMapper activities;
    private final LuaScriptExecutor lua;
    private final ObjectMapper json;
    private final TransactionTemplate transactions;
    private final SkuSales skus;
    private final AdmissionBacklog backlog;
    private final AdmissionPathMetrics metrics;
    private final ActivityAdmissionGate activityGate;

    public String receipt(long id, long user, String key) {
        return key == null ? null : admissions.receipt(id, user, key);
    }

    public String accept(SeckillOrderMessage message, String key) {
        if (backlog.closed()) {
            return replayOrReject(message, key);
        }
        return activityGate.execute(message.getActivityId(), () -> acceptTransaction(message, key));
    }

    private String replayOrReject(SeckillOrderMessage message, String key) {
        String previous = receipt(message.getActivityId(), message.getUserId(), key);
        if (previous != null) {
            return previous;
        }
        throw backlog.rejection();
    }

    private String acceptTransaction(SeckillOrderMessage message, String key) {
        String payload = encode(message);
        var timing = metrics.start();
        String result;
        try {
            result = transactions.execute(tx -> stagePurchase(message, key, payload, timing, tx));
        } catch (ProjectionChanged changed) {
            admissions.freezeAt(message.getActivityId(), changed.revision);
            throw busy();
        }
        if (result == null) {
            throw busy();
        }
        timing.recordCommit();
        return result;
    }

    private String stagePurchase(SeckillOrderMessage message, String key, String payload, AdmissionPathMetrics.Sample timing, TransactionStatus tx) {
        timing.transactionBegun();
        long id = message.getActivityId();
        if (backlog.closed()) {
            return replayOrReject(message, key);
        }
        var purchase = admissions.stage(id, message.getUserId(), key, message.getOrderId(), message.getProductCode(), payload);
        timing.ledgerReturned();
        if (purchase == null) {
            throw busy();
        }
        if (purchase.previousOrder() != null) {
            if (purchase.reserved()) {
                tx.setRollbackOnly();
            }
            return purchase.previousOrder();
        }
        backlog.requireCapacity();
        if (purchase.frozen()) {
            throw busy();
        }
        LocalDateTime now = LocalDateTime.now();
        if (purchase.status() != 1 || now.isBefore(purchase.startTime()) || !now.isBefore(purchase.endTime())) {
            throw new BizException(ResultCode.SECKILL_NOT_STARTED);
        }
        if (purchase.activeOrder() != null) {
            throw new BizException(ResultCode.SECKILL_DUPLICATE);
        }
        if (!purchase.reserved() && purchase.remaining() == 0) {
            throw new BizException(ResultCode.SECKILL_SOLD_OUT);
        }
        if (!purchase.staged()) {
            throw busy();
        }
        var previous = new AdmissionMapper.Inventory(id, purchase.remaining() + 1, purchase.revision() - 1, false);
        timing.projecting();
        if (!project(purchase.endTime(), previous, "change", purchase.revision(), purchase.remaining())) {
            throw new ProjectionChanged(previous.revision());
        }
        timing.readyToCommit();
        return message.getOrderId();
    }

    private static final class ProjectionChanged extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final long revision;

        private ProjectionChanged(long revision) {
            this.revision = revision;
        }
    }

    public boolean release(long id, long user, String order) {
        if (id == 0) {
            return skus.releasePurchase(user, order);
        }
        return Boolean.TRUE.equals(transactions.execute(tx -> releaseLocked(admissions.lock(id), id, user, order)));
    }

    public boolean releaseLegacy(long id, long user, String order, int bucket) {
        if (id <= 0 || bucket < 0 || bucket >= RedisKey.SECKILL_STOCK_BUCKETS) {
            return false;
        }
        return Boolean.TRUE.equals(transactions.execute(tx -> {
            if (activities.findForPublish(id) == null) {
                return false;
            }
            AdmissionMapper.Inventory inventory = admissions.lock(id);
            if (inventory != null) {
                return releaseLocked(inventory, id, user, order);
            }
            List<String> keys = List.of(RedisKey.seckillStockBucket(id, bucket), RedisKey.seckillUsers(id),
                    RedisKey.seckillOrderRollbackGuard(id, order), RedisKey.seckillOrderToken(id, order),
                    RedisKey.seckillReservationOwners(id), RedisKey.seckillReservationsDue(id),
                    RedisKey.seckillReservation(id, order), RedisKey.seckillStatus(id));
            long[] result = lua.parse(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK, keys,
                    Long.toString(user), order, RedisKey.ROLLBACK_GUARD_TTL_SECONDS));
            return result[0] == 0 || result[0] == 1;
        }));
    }

    private boolean releaseLocked(AdmissionMapper.Inventory inventory, long id, long user, String order) {
        if (inventory == null) {
            return false;
        }
        Boolean active = admissions.owns(id, user, order);
        if (active == null) {
            return false;
        }
        if (active) {
            int next = inventory.remaining() + 1;
            SeckillActivity activity = activities.selectById(id);
            admissions.release(order);
            admissions.advance(id, next, inventory.frozen());
            skus.returnAfterClose(id);
            if (!inventory.frozen() && !project(activity.getEndTime(), inventory, "change", inventory.revision() + 1, next)) {
                admissions.freeze(id);
            }
        }
        return true;
    }

    public void recover(long id) {
        transactions.executeWithoutResult(tx -> {
            SeckillActivity activity = activities.findForPublish(id);
            if (activity == null) {
                throw new BizException(ResultCode.SECKILL_ACTIVITY_NOT_FOUND);
            }
            AdmissionMapper.Inventory inventory = admissions.lock(id);
            if (inventory == null || !Integer.valueOf(1).equals(activity.getStatus())
                    || !LocalDateTime.now().isBefore(activity.getEndTime())
                    || inventory.remaining() + (long) admissions.activeCount(id) != activity.getTotalStock()) {
                throw busy();
            }
            admissions.reopen(id);
            if (!project(activity.getEndTime(), inventory, "restore", inventory.revision() + 1, inventory.remaining())) {
                throw busy();
            }
        });
    }

    public void open(SeckillActivity activity, AdmissionMapper.Inventory inventory) {
        if (inventory.frozen() || !project(activity.getEndTime(), inventory, "open", inventory.revision(), inventory.remaining())) {
            throw busy();
        }
    }

    public void activatePreheated(SeckillActivity activity, AdmissionMapper.Inventory current) {
        if (!project(activity.getEndTime(), current, "activate", current.revision(), current.remaining())) {
            throw busy();
        }
    }

    private boolean project(LocalDateTime end, AdmissionMapper.Inventory current, String op, long revision, int remaining) {
        long ttl = RedisKey.activityKeyTtl(LocalDateTime.now(), end).toSeconds();
        List<String> keys = new ArrayList<>(RedisKey.SECKILL_STOCK_BUCKETS + 1);
        for (int i = 0; i < RedisKey.SECKILL_STOCK_BUCKETS; i++) {
            keys.add(RedisKey.seckillStockBucket(current.activityId(), i));
        }
        keys.add(RedisKey.seckillStatus(current.activityId()));
        if ("activate".equals(op)) {
            keys.add(RedisKey.seckillUsers(current.activityId()));
            keys.add(RedisKey.seckillReservationOwners(current.activityId()));
            keys.add(RedisKey.seckillReservationsDue(current.activityId()));
        }
        try {
            long[] reply = lua.parse(lua.execute("lua/seckill_admission_projection.lua", keys, op, current.revision(),
                    current.remaining(), revision, remaining, ttl));
            if (reply[0] != 1) {
                log.warn("Admission projection mismatch activity={} revision={} remaining={} operation={} bucketOrStatus={}",
                        current.activityId(), current.revision(), current.remaining(), op, reply[1]);
            }
            return reply[0] == 1;
        } catch (RuntimeException error) {
            log.warn("Admission projection unavailable for activity {}", current.activityId(), error);
            return false;
        }
    }

    private String encode(SeckillOrderMessage message) {
        try {
            return json.writeValueAsString(message);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot encode admission " + message.getOrderId(), error);
        }
    }

    static BizException busy() {
        return new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "暂停新增受理，请使用相同的请求标识重试");
    }
}
