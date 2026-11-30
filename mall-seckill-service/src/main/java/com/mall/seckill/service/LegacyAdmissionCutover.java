package com.mall.seckill.service;

import com.mall.common.constants.RedisKey;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

@Service
@RequiredArgsConstructor
public class LegacyAdmissionCutover {
    private final AdmissionMapper admissions;
    private final SeckillActivityMapper activities;
    private final AdmissionInventory inventory;
    private final OrderFeignClient orders;
    private final LuaScriptExecutor lua;
    private final StringRedisTemplate redis;
    private final SkuSales skus;
    private final TransactionTemplate transactions;

    @Transactional(propagation = Propagation.NEVER)
    public void migrate(long id) {
        if (Boolean.TRUE.equals(transactions.execute(tx -> prepare(id)))) {
            transactions.executeWithoutResult(tx -> finish(id));
        }
    }

    private boolean prepare(long id) {
        SeckillActivity activity = activities.findForPublish(id);
        if (activity == null || activity.getStatus() == 0) {
            throw AdmissionInventory.busy();
        }
        if (admissions.lock(id) != null) {
            return admissions.cutoverPending(id);
        }
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < RedisKey.SECKILL_STOCK_BUCKETS; i++) {
            keys.add(RedisKey.seckillStockBucket(id, i));
        }
        keys.addAll(List.of(RedisKey.seckillStatus(id), RedisKey.seckillUsers(id),
                RedisKey.seckillReservationOwners(id), RedisKey.seckillReservationsDue(id)));
        long ttl = RedisKey.activityKeyTtl(LocalDateTime.now(), activity.getEndTime()).toSeconds();
        long[] census = census(keys, activity.getTotalStock(), ttl);
        if (census[0] < 0 || census[0] != activity.getSoldCount()) {
            throw AdmissionInventory.busy();
        }
        try (var cursor = redis.<String, String>opsForHash().scan(RedisKey.seckillReservationOwners(id),
                ScanOptions.scanOptions().count(128).build())) {
            cursor.forEachRemaining(entry -> importOwner(id, Long.parseLong(entry.getKey()), entry.getValue()));
        }
        var count = orders.outstandingStockCountForCutover(id);
        if (count == null || !count.isSuccess() || !Long.valueOf(census[0]).equals(count.getData())
                || admissions.activeCount(id) != census[0] || !Arrays.equals(census, census(keys, activity.getTotalStock(), ttl))) {
            throw AdmissionInventory.busy();
        }
        admissions.initializeCutover(id, Math.toIntExact(census[1]));
        skus.importLegacyAllocation(activity);
        return true;
    }

    private void finish(long id) {
        SeckillActivity activity = activities.findForPublish(id);
        AdmissionMapper.Inventory staged = admissions.lock(id);
        if (activity == null || staged == null) {
            throw AdmissionInventory.busy();
        }
        if (!admissions.cutoverPending(id)) {
            return;
        }
        if (activity.getStatus() == 2 || !LocalDateTime.now().isBefore(activity.getEndTime())) {
            admissions.freeze(id);
            skus.close(id, staged.remaining());
            admissions.finishCutover(id);
        } else {
            inventory.recover(id);
        }
    }

    private long[] census(List<String> keys, int total, long ttl) {
        return lua.parse(lua.execute("lua/seckill_admission_cutover.lua", keys, total, ttl));
    }

    private void importOwner(long id, long user, String order) {
        var reply = orders.findByActivity(id, user, order);
        OrderQueryResult data = reply != null && reply.isSuccess() ? reply.getData() : null;
        if (data == null || !order.equals(data.getOrderId()) || !Long.valueOf(user).equals(data.getUserId())
                || data.getStatus() == null || data.getStatus() < 0 || data.getStatus() > 1
                || !Boolean.TRUE.equals(redis.opsForSet().isMember(RedisKey.seckillUsers(id), Long.toString(user)))) {
            throw AdmissionInventory.busy();
        }
        admissions.importOwner(order, id, user);
        if (!order.equals(admissions.active(id, user))) {
            throw AdmissionInventory.busy();
        }
    }
}
