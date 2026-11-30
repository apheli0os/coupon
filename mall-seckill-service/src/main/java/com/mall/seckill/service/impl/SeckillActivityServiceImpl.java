package com.mall.seckill.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.common.ResultCode;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.domain.dto.SeckillActivityCreateDTO;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillActivityPage;
import com.mall.seckill.domain.vo.SeckillActivityCounts;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.SkuSales;
import com.mall.seckill.service.SeckillActivityService;
import lombok.RequiredArgsConstructor;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
public class SeckillActivityServiceImpl implements SeckillActivityService {

    private static final int PAGE_SIZE = 50;
    private final Cache<Boolean, SeckillActivityPage> activeFirstPage = Caffeine.newBuilder()
            .maximumSize(1).expireAfterWrite(Duration.ofSeconds(2)).build();
    private final Cache<Boolean, SeckillActivityCounts> countCache = Caffeine.newBuilder()
            .maximumSize(1).expireAfterWrite(Duration.ofSeconds(2)).build();

    private final SeckillActivityMapper activityMapper;
    private final LuaScriptExecutor lua;
    private final RedissonClient redissonClient;
    private final IdGenerator idGenerator;
    private final MultiLevelCache multiLevelCache;
    private final TransactionTemplate transactionTemplate;
    private final AdmissionMapper admissions;
    private final AdmissionInventory inventory;
    private final SkuSales skus;

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Long create(SeckillActivityCreateDTO dto) {
        if (!dto.getEndTime().isAfter(dto.getStartTime())) {
            throw new BizException(ResultCode.PARAM_ERROR, "结束时间必须晚于开始时间");
        }
        SeckillActivity activity = new SeckillActivity();
        activity.setId(idGenerator.nextId());
        activity.setName(dto.getName());
        activity.setProductCode(dto.getProductCode());
        activity.setProductName(dto.getProductName());
        activity.setSeckillPrice(dto.getSeckillPrice());
        activity.setOriginalPrice(dto.getOriginalPrice() == null ? dto.getSeckillPrice() : dto.getOriginalPrice());
        activity.setTotalStock(dto.getTotalStock());
        activity.setSoldCount(0);
        activity.setStartTime(dto.getStartTime());
        activity.setEndTime(dto.getEndTime());
        activity.setStatus(0);
        activity.setCreateTime(LocalDateTime.now());
        activity.setUpdateTime(activity.getCreateTime());
        activityMapper.insert(activity);
        skus.allocate(activity);
        return activity.getId();
    }

    @Override
    public void publish(Long activityId) {
        RLock lock = redissonClient.getLock(RedisKey.seckillActivityLock(activityId));
        boolean locked = false;
        try {
            locked = lock.tryLock(3, TimeUnit.SECONDS);
            if (!locked) {
                throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
            }
            transactionTemplate.executeWithoutResult(tx -> {
                SeckillActivity activity = activityMapper.findForPublish(activityId);
                if (activity == null) {
                    throw new BizException(ResultCode.SECKILL_ACTIVITY_NOT_FOUND);
                }
                LocalDateTime now = LocalDateTime.now();
                int previous = activity.getStatus();
                if (!now.isBefore(activity.getEndTime()) || previous == 2) {
                    throw new BizException(ResultCode.PARAM_ERROR, "活动已结束，无法发布");
                }
                AdmissionMapper.Inventory current = admissions.lock(activityId);
                if (current == null) {
                    if (previous != 0 || !Integer.valueOf(0).equals(activity.getSoldCount())) {
                        throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "旧活动须先排空在途订单并迁移库存");
                    }
                    skus.requireNativeAllocation(activity);
                    long ttl = RedisKey.activityKeyTtl(now, activity.getEndTime()).toSeconds();
                    publishInventory(publishKeys(activityId), "admissionPrepare", true, activity.getTotalStock(), ttl);
                    admissions.initialize(activityId, activity.getTotalStock());
                    current = new AdmissionMapper.Inventory(activityId, activity.getTotalStock(), 0, false);
                }
                if (!now.isBefore(activity.getStartTime())) {
                    if (previous == 0 && activityMapper.changeStatus(activityId, 0, 1) != 1) {
                        throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "活动状态已变更，请重试");
                    }
                    inventory.open(activity, current);
                }
            });
            activeFirstPage.invalidate(true);
            multiLevelCache.invalidate(RedisKey.seckillActivityCache(activityId));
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
    public SeckillActivity getDetail(Long activityId) {
        return multiLevelCache.get(RedisKey.seckillActivityCache(activityId), SeckillActivity.class,
                () -> activityMapper.selectById(activityId),
                Duration.ofSeconds(RedisKey.TEMPLATE_CACHE_TTL_SECONDS));
    }

    @Override
    public boolean end(long id) {
        return finishExpired(id, false);
    }

    @Override
    public boolean reclaimExpiredDraft(long id) {
        return finishExpired(id, true);
    }

    private boolean finishExpired(long id, boolean preserveDraft) {
        return Boolean.TRUE.equals(transactionTemplate.execute(tx -> {
            var activity = activityMapper.findForPublish(id);
            if (activity == null || activity.getStatus() == 2 || LocalDateTime.now().isBefore(activity.getEndTime())) {
                return false;
            }
            var current = admissions.lock(id);
            if (current != null) {
                skus.close(id, current.remaining());
            } else if (activity.getStatus() == 0 && activity.getSoldCount() == 0) {
                skus.closeUnpublished(id);
            }
            if (current == null && preserveDraft) {
                return false;
            }
            return activityMapper.changeStatus(id, activity.getStatus(), 2) == 1;
        }));
    }

    @Override
    public void activatePreheated(long id) {
        boolean activated = Boolean.TRUE.equals(transactionTemplate.execute(tx -> {
            var activity = activityMapper.findForPublish(id);
            LocalDateTime now = LocalDateTime.now();
            if (activity == null || activity.getStatus() != 0 || now.isBefore(activity.getStartTime()) || !now.isBefore(activity.getEndTime())) {
                return false;
            }
            var current = admissions.lock(id);
            if (current == null || current.frozen() || current.revision() != 0 || current.remaining() != activity.getTotalStock()
                    || activity.getSoldCount() != 0 || admissions.activeCount(id) != 0) {
                return false;
            }
            if (activityMapper.changeStatus(id, 0, 1) != 1) {
                return false;
            }
            inventory.activatePreheated(activity, current);
            return true;
        }));
        if (activated) {
            activeFirstPage.invalidate(true);
            multiLevelCache.invalidate(RedisKey.seckillActivityCache(id));
        }
    }

    @Override
    public List<SeckillActivity> listAll() {
        return activityMapper.selectList(new LambdaQueryWrapper<SeckillActivity>()
                .orderByDesc(SeckillActivity::getCreateTime));
    }

    @Override
    public SeckillActivityPage page(boolean activeOnly, Long beforeId) {
        if (beforeId != null && beforeId <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR, "活动游标必须是正整数");
        }
        if (activeOnly && beforeId == null) {
            return activeFirstPage.get(true, key -> queryPage(true, null));
        }
        return queryPage(activeOnly, beforeId);
    }

    private SeckillActivityPage queryPage(boolean activeOnly, Long beforeId) {
        List<SeckillActivity> rows = activityMapper.findPage(activeOnly, beforeId, PAGE_SIZE + 1);
        if (rows.size() <= PAGE_SIZE) {
            return new SeckillActivityPage(List.copyOf(rows), null);
        }
        return new SeckillActivityPage(List.copyOf(rows.subList(0, PAGE_SIZE)), rows.get(PAGE_SIZE - 1).getId());
    }

    @Override
    public SeckillActivityCounts counts() {
        return countCache.get(true, key -> activityMapper.counts());
    }

    private List<String> publishKeys(long activityId) {
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < RedisKey.SECKILL_STOCK_BUCKETS; i++) {
            keys.add(RedisKey.seckillStockBucket(activityId, i));
        }
        keys.add(RedisKey.seckillStatus(activityId));
        keys.add(RedisKey.seckillStock(activityId));
        keys.add(RedisKey.seckillUsers(activityId));
        keys.add(RedisKey.seckillReservationOwners(activityId));
        keys.add(RedisKey.seckillReservationsDue(activityId));
        return keys;
    }

    private void publishInventory(List<String> keys, String phase, boolean fresh, int stock, long ttl) {
        long[] result = lua.parse(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_PUBLISH,
                keys, phase, fresh ? 1 : 0, stock, ttl));
        if (result[0] != 1) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "活动库存状态异常，需核对库存和在途订单后恢复");
        }
    }

}
