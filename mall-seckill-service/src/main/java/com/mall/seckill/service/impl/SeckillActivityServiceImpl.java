package com.mall.seckill.service.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.domain.dto.SeckillActivityCreateDTO;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.validation.ProductCode;
import com.mall.seckill.domain.vo.SeckillActivityPage;
import com.mall.seckill.domain.vo.SeckillActivityCounts;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.KafkaDurableAdmissionService;
import com.mall.seckill.service.SkuSales;
import com.mall.seckill.service.SeckillActivityService;
import com.mall.seckill.service.SeckillSoldOutGate;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

@Service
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
    private final SeckillAdmissionProperties admissionMode;
    private final SeckillSoldOutGate soldOutGate;
    private final Supplier<KafkaDurableReservationStore> kafkaDurableStore;
    private final Supplier<KafkaDurableAdmissionService> kafkaDurableAdmission;
    @org.springframework.beans.factory.annotation.Value("${mall.seckill.kafka-durable.activity-partitions:1}")
    private int kafkaDurableActivityPartitions = KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS;
    private final Supplier<OrderFeignClient> orderFeignClient;

    public SeckillActivityServiceImpl(
            SeckillActivityMapper activityMapper,
            LuaScriptExecutor lua,
            RedissonClient redissonClient,
            IdGenerator idGenerator,
            MultiLevelCache multiLevelCache,
            TransactionTemplate transactionTemplate,
            AdmissionMapper admissions,
            AdmissionInventory inventory,
            SkuSales skus,
            SeckillAdmissionProperties admissionMode,
            SeckillSoldOutGate soldOutGate) {
        this(activityMapper, lua, redissonClient, idGenerator, multiLevelCache, transactionTemplate,
                admissions, inventory, skus, admissionMode, soldOutGate,
                (KafkaDurableReservationStore) null, (KafkaDurableAdmissionService) null, (OrderFeignClient) null);
    }

    @Autowired
    public SeckillActivityServiceImpl(
            SeckillActivityMapper activityMapper,
            LuaScriptExecutor lua,
            RedissonClient redissonClient,
            IdGenerator idGenerator,
            MultiLevelCache multiLevelCache,
            TransactionTemplate transactionTemplate,
            AdmissionMapper admissions,
            AdmissionInventory inventory,
            SkuSales skus,
            SeckillAdmissionProperties admissionMode,
            SeckillSoldOutGate soldOutGate,
            ObjectProvider<KafkaDurableReservationStore> kafkaDurableStore,
            ObjectProvider<KafkaDurableAdmissionService> kafkaDurableAdmission,
            ObjectProvider<OrderFeignClient> orderFeignClient) {
        this.activityMapper = activityMapper;
        this.lua = lua;
        this.redissonClient = redissonClient;
        this.idGenerator = idGenerator;
        this.multiLevelCache = multiLevelCache;
        this.transactionTemplate = transactionTemplate;
        this.admissions = admissions;
        this.inventory = inventory;
        this.skus = skus;
        this.admissionMode = admissionMode;
        this.soldOutGate = soldOutGate;
        this.kafkaDurableStore = kafkaDurableStore == null ? () -> null : kafkaDurableStore::getIfAvailable;
        this.kafkaDurableAdmission = kafkaDurableAdmission == null ? () -> null : kafkaDurableAdmission::getIfAvailable;
        this.orderFeignClient = orderFeignClient == null ? () -> null : orderFeignClient::getIfAvailable;
    }

    public SeckillActivityServiceImpl(
            SeckillActivityMapper activityMapper,
            LuaScriptExecutor lua,
            RedissonClient redissonClient,
            IdGenerator idGenerator,
            MultiLevelCache multiLevelCache,
            TransactionTemplate transactionTemplate,
            AdmissionMapper admissions,
            AdmissionInventory inventory,
            SkuSales skus,
            SeckillAdmissionProperties admissionMode,
            SeckillSoldOutGate soldOutGate,
            KafkaDurableReservationStore kafkaDurableStore,
            KafkaDurableAdmissionService kafkaDurableAdmission,
            OrderFeignClient orderFeignClient) {
        this.activityMapper = activityMapper;
        this.lua = lua;
        this.redissonClient = redissonClient;
        this.idGenerator = idGenerator;
        this.multiLevelCache = multiLevelCache;
        this.transactionTemplate = transactionTemplate;
        this.admissions = admissions;
        this.inventory = inventory;
        this.skus = skus;
        this.admissionMode = admissionMode;
        this.soldOutGate = soldOutGate;
        this.kafkaDurableStore = () -> kafkaDurableStore;
        this.kafkaDurableAdmission = () -> kafkaDurableAdmission;
        this.orderFeignClient = () -> orderFeignClient;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Long create(SeckillActivityCreateDTO dto) {
        ProductCode.requireWritable(dto.getProductCode());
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
                if (admissionMode.redisKafkaDurable()) {
                    publishKafkaDurable(activity, now, current);
                    return;
                }
                if (admissionMode.redisSharded()) {
                    publishSharded(activity, now, current);
                    return;
                }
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
            invalidateActivity(activityId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private void publishKafkaDurable(SeckillActivity activity, LocalDateTime now, AdmissionMapper.Inventory current) {
        long id = activity.getId();
        int previous = activity.getStatus();
        KafkaDurableReservationStore kdStore = kafkaDurableStore.get();
        OrderFeignClient orderClient = orderFeignClient.get();
        if (current != null || kdStore == null || orderClient == null) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
        }
        if (previous != 0 || !Integer.valueOf(0).equals(activity.getSoldCount())) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "已有活动丢失状态禁止通过 publish 重置");
        }
        R<Integer> recorded = orderClient.kafkaDurableRecordCount(id);
        if (recorded == null || !recorded.isSuccess() || recorded.getData() == null || recorded.getData() > 0) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "活动已有持久受理记录或核对不可用，禁止重建库存");
        }
        skus.requireNativeAllocation(activity);
        Duration ttl = RedisKey.activityKeyTtl(now, activity.getEndTime());
        String runId = kdStore.currentServerRunId();
        boolean openNow = !now.isBefore(activity.getStartTime());
        try {
            if (kafkaDurableActivityPartitions > 1) {
                kdStore.publish(id, activity.getTotalStock(), 1L, ttl, openNow, runId, kafkaDurableActivityPartitions);
            } else {
                kdStore.publish(id, activity.getTotalStock(), 1L, ttl, openNow, runId);
            }
        } catch (IllegalStateException conflict) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "活动库存状态异常，禁止重置");
        }
        KafkaDurableAdmissionService admission = kafkaDurableAdmission.get();
        if (admission != null) {
            admission.seedActivityZero(id);
        }
        if (openNow && activityMapper.changeStatus(id, 0, 1) != 1) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
        }
    }

    private void publishSharded(SeckillActivity activity, LocalDateTime now, AdmissionMapper.Inventory current) {
        long id = activity.getId();
        int previous = activity.getStatus();
        if (current != null) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
        }
        skus.requireNativeAllocation(activity);
        List<String> keys = publishKeys(id);
        long ttl = RedisKey.activityKeyTtl(now, activity.getEndTime()).toSeconds();
        publishInventory(keys, "prepare", previous == 0, activity.getTotalStock(), ttl);
        if (now.isBefore(activity.getStartTime())) {
            return;
        }
        if (previous == 0 && activityMapper.changeStatus(id, 0, 1) != 1) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
        }
        publishInventory(keys, "activate", false, activity.getTotalStock(), ttl);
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

    private record Expiry(boolean ended, int status, int total, int remaining, long sequence) {
        static final Expiry DEFER = new Expiry(false, -1, 0, -1, -1);
        static final Expiry DONE = new Expiry(true, -1, 0, -1, -1);

        long outstanding() {
            return (long) total - remaining;
        }
    }

    private boolean finishExpired(long id, boolean preserveDraft) {
        Expiry plan = transactionTemplate.execute(tx -> prepareExpiry(id, preserveDraft));
        if (plan == null || plan == Expiry.DEFER) {
            return false;
        }
        boolean ended = plan.ended() || (confirmed(id, plan)
                && Boolean.TRUE.equals(transactionTemplate.execute(tx -> finishRedisExpiry(id, plan))));
        if (ended && (admissionMode.redisSharded() || admissionMode.redisKafkaDurable())) {
            invalidateActivity(id);
        }
        return ended;
    }

    private Expiry prepareExpiry(long id, boolean preserveDraft) {
        var activity = activityMapper.findForPublish(id);
        LocalDateTime now = LocalDateTime.now();
        if (activity == null || activity.getStatus() == 2 || now.isBefore(activity.getEndTime())) {
            return Expiry.DEFER;
        }
        var current = admissions.lock(id);
        if (current != null) {
            skus.close(id, current.remaining());
        } else if ((admissionMode.redisKafkaDurable() || admissionMode.redisSharded())
                && (!preserveDraft || activity.getStatus() == 1)) {
            return freezeRedisExpiry(activity, now);
        } else if (activity.getStatus() == 0 && activity.getSoldCount() == 0) {
            skus.closeUnpublished(id);
        }
        if (current == null && preserveDraft) {
            return Expiry.DEFER;
        }
        return activityMapper.changeStatus(id, activity.getStatus(), 2) == 1 ? Expiry.DONE : Expiry.DEFER;
    }

    private boolean confirmed(long id, Expiry plan) {
        var orders = orderFeignClient.get();
        if (orders == null) {
            return false;
        }
        if (admissionMode.redisKafkaDurable()) {
            var admission = kafkaDurableAdmission.get();
            if (admission == null || !admission.coversAcceptedAllocations(id, plan.sequence())) {
                return false;
            }
            R<Boolean> proof = orders.readyToClose(id, plan.sequence(), plan.outstanding());
            return proof != null && proof.isSuccess() && Boolean.TRUE.equals(proof.getData());
        }
        R<Long> count = orders.outstandingStockCountForCutover(id);
        return count != null && count.isSuccess() && Long.valueOf(plan.outstanding()).equals(count.getData());
    }

    private boolean finishRedisExpiry(long id, Expiry plan) {
        var activity = activityMapper.findForPublish(id);
        LocalDateTime now = LocalDateTime.now();
        if (activity == null || activity.getStatus() != plan.status() || activity.getTotalStock() != plan.total()
                || now.isBefore(activity.getEndTime()) || admissions.lock(id) != null
                || !plan.equals(freezeRedisExpiry(activity, now))) {
            return false;
        }
        if (admissionMode.redisKafkaDurable()) {
            skus.requireNativeAllocation(activity);
        }
        if (activityMapper.changeStatus(id, plan.status(), 2) != 1) {
            return false;
        }
        skus.closeSharded(id, plan.remaining());
        return true;
    }

    private Expiry freezeRedisExpiry(SeckillActivity activity, LocalDateTime now) {
        long id = activity.getId();
        Duration ttl = RedisKey.activityKeyTtl(now, activity.getEndTime());
        int total = activity.getTotalStock();
        int remaining;
        long sequence = -1;
        if (admissionMode.redisKafkaDurable()) {
            var store = kafkaDurableStore.get();
            if (store == null) {
                return Expiry.DEFER;
            }
            var result = store.close(id, ttl);
            if ("PENDING_WORK".equals(result.status()) || "NOT_OWNED".equals(result.status())
                    || "FROZEN".equals(result.status())) {
                soldOutGate.clear(id);
                return Expiry.DEFER;
            }
            if (!("CLOSED".equals(result.status()) || "ALREADY_CLOSED".equals(result.status()))
                    || result.sequence() < 0) {
                throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
            }
            remaining = result.remaining();
            sequence = result.sequence();
        } else {
            long[] result = executePublish(publishKeys(id), "close", false, total, ttl.toSeconds());
            if (result[0] == 0) {
                soldOutGate.clear(id);
                return Expiry.DEFER;
            }
            requirePublishSuccess(result);
            if (result[1] < 0 || result[1] > total) {
                throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
            }
            remaining = Math.toIntExact(result[1]);
        }
        if (remaining < 0 || remaining > total) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
        }
        return new Expiry(false, activity.getStatus(), total, remaining, sequence);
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
            if (admissionMode.redisKafkaDurable()) {
                return current == null && activateKafkaDurable(activity, now);
            }
            if (admissionMode.redisSharded()) {
                return current == null && activateSharded(activity, now);
            }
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
            invalidateActivity(id);
        }
    }

    private boolean activateKafkaDurable(SeckillActivity activity, LocalDateTime now) {
        KafkaDurableReservationStore kdStore = kafkaDurableStore.get();
        if (kdStore == null || activity.getSoldCount() != 0) {
            return false;
        }
        long id = activity.getId();
        Duration ttl = RedisKey.activityKeyTtl(now, activity.getEndTime());
        String runId = kdStore.currentServerRunId();
        boolean active = kafkaDurableActivityPartitions > 1
                ? kdStore.activate(id, ttl, runId, kafkaDurableActivityPartitions) : kdStore.activate(id, ttl, runId);
        if (!active) {
            return false;
        }
        return activityMapper.changeStatus(id, 0, 1) == 1;
    }

    private boolean activateSharded(SeckillActivity activity, LocalDateTime now) {
        long id = activity.getId();
        if (activity.getSoldCount() != 0) {
            return false;
        }
        List<String> keys = publishKeys(id);
        long ttl = RedisKey.activityKeyTtl(now, activity.getEndTime()).toSeconds();
        if (executePublish(keys, "preheated", false, activity.getTotalStock(), ttl)[0] != 1
                || activityMapper.changeStatus(id, 0, 1) != 1) {
            return false;
        }
        publishInventory(keys, "activate", false, activity.getTotalStock(), ttl);
        return true;
    }

    private void invalidateActivity(long id) {
        soldOutGate.clear(id);
        activeFirstPage.invalidate(true);
        multiLevelCache.invalidate(RedisKey.seckillActivityCache(id));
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
        requirePublishSuccess(executePublish(keys, phase, fresh, stock, ttl));
    }

    private long[] executePublish(List<String> keys, String phase, boolean fresh, int stock, long ttl) {
        return lua.parse(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_PUBLISH,
                keys, phase, fresh ? 1 : 0, stock, ttl));
    }

    private void requirePublishSuccess(long[] result) {
        if (result[0] != 1) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "活动库存状态异常，需核对库存和在途订单后恢复");
        }
    }

}
