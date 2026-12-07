package com.mall.seckill.service.impl;

import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;

import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.ResultCode;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.SkuSales;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ManagedPreheatTest {
    private final PlatformTransactionManager manager = mock();
    private final SeckillActivityMapper activities = mock();
    private final AdmissionMapper rows = mock();
    private final AdmissionInventory inventory = mock();
    private final SkuSales skus = mock();
    private final MultiLevelCache cache = mock();
    private final RedissonClient locks = mock();
    private final LuaScriptExecutor lua = mock();
    private final SeckillActivityServiceImpl service = new SeckillActivityServiceImpl(activities,lua,locks,mock(),cache,
            new TransactionTemplate(manager),rows,inventory,skus,new SeckillAdmissionProperties(Mode.SQL_DURABLE),mock());
    private final SeckillActivity draft = new SeckillActivity();
    private final AdmissionMapper.Inventory prepared = new AdmissionMapper.Inventory(14,3,0,false);

    @BeforeEach
    void setup() {
        draft.setId(14L);
        draft.setStatus(0);
        draft.setTotalStock(3);
        draft.setSoldCount(0);
        draft.setStartTime(LocalDateTime.now().minusHours(1));
        draft.setEndTime(LocalDateTime.now().plusHours(1));
        when(manager.getTransaction(any())).thenAnswer(i -> new SimpleTransactionStatus());
        when(activities.findForPublish(14)).thenReturn(draft);
        when(rows.lock(14)).thenReturn(prepared);
        when(activities.changeStatus(14,0,1)).thenReturn(1);
        when(activities.changeStatus(14,0,2)).thenReturn(1);
    }

    @Test
    void durablePublishAndIndependentConservationAllowActivationOnlyWithinTheWindow() {
        service.activatePreheated(14);
        var sequence = inOrder(activities,rows,inventory,manager,cache);
        sequence.verify(rows).lock(14);
        sequence.verify(rows).activeCount(14);
        sequence.verify(activities).changeStatus(14,0,1);
        sequence.verify(inventory).activatePreheated(draft,prepared);
        sequence.verify(manager).commit(any());
        sequence.verify(cache).invalidate(RedisKey.seckillActivityCache(14L));
    }

    @Test
    void firstManualPublishRequiresAnIdentifiableNativeAllocationBeforeWritingRedis() throws InterruptedException {
        RLock lock = mock();
        when(locks.getLock(anyString())).thenReturn(lock);
        when(lock.tryLock(3,TimeUnit.SECONDS)).thenReturn(true);
        when(rows.lock(14)).thenReturn(null);
        doThrow(new BizException(ResultCode.SECKILL_SYSTEM_BUSY)).when(skus).requireNativeAllocation(draft);
        assertThrows(BizException.class, () -> service.publish(14L));
        verifyNoInteractions(lua,inventory);
        verify(rows,never()).initialize(14,3);
        verify(activities,never()).changeStatus(14,0,1);
    }

    @Test
    void unknownQuotaOrRemainingBuyerBlocksAutomaticRepair() {
        when(rows.lock(14)).thenReturn(null,prepared,new AdmissionMapper.Inventory(14,2,0,false));
        when(rows.activeCount(14)).thenReturn(1);
        service.activatePreheated(14);
        service.activatePreheated(14);
        service.activatePreheated(14);
        verify(activities,never()).changeStatus(14,0,1);
        verifyNoInteractions(inventory, cache);
    }

    @Test
    void incompatibleRedisMarkerAbortsDatabaseStatusChange() {
        doThrow(new BizException(ResultCode.SECKILL_SYSTEM_BUSY)).when(inventory).activatePreheated(draft,prepared);
        assertThrows(BizException.class, () -> service.activatePreheated(14));
        verify(manager).rollback(any());
        verifyNoInteractions(cache);
    }

    @Test
    void expiredManagedPreheatReleasesOnlyItsLockedRemainderEvenWithMissingMarker() {
        draft.setEndTime(LocalDateTime.now().minusMinutes(1));
        when(rows.lock(14)).thenReturn(new AdmissionMapper.Inventory(14,2,1,true));
        assertTrue(service.reclaimExpiredDraft(14));
        verify(skus).close(14,2);
        draft.setStatus(2);
        assertFalse(service.reclaimExpiredDraft(14));
        verify(skus,never()).closeUnpublished(14);
    }
}
