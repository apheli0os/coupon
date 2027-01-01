package com.mall.seckill.service.impl;

import com.mall.common.R;
import com.mall.common.cache.MultiLevelCache;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.service.KafkaDurableAdmissionService;
import com.mall.common.constants.RedisKey;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.exception.BizException;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.SeckillSoldOutGate;
import com.mall.seckill.service.SkuSales;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ShardedActivityLifecycleTest {

    private static final long ID = 14;
    private static final int STOCK = 19;
    private static final String PUBLISH = LuaScriptExecutor.SCRIPT_SECKILL_PUBLISH;
    private final SeckillActivityMapper activities = mock();
    private final LuaScriptExecutor lua = mock();
    private final RedissonClient locks = mock();
    private final RLock lock = mock();
    private final MultiLevelCache cache = mock();
    private final AdmissionMapper ledger = mock();
    private final AdmissionInventory durable = mock();
    private final SkuSales skus = mock();
    private final SeckillSoldOutGate gate = mock();
    private final PlatformTransactionManager tx = mock();
    private final OrderFeignClient orders = mock();
    private final KafkaDurableAdmissionService authority = mock();
    private final SeckillActivityServiceImpl service = new SeckillActivityServiceImpl(activities, lua, locks,
            mock(), cache, new TransactionTemplate(tx), ledger, durable, skus,
            new SeckillAdmissionProperties(Mode.REDIS_SHARDED), gate, null, null, orders);
    private final SeckillActivity activity = new SeckillActivity();

    @BeforeEach
    void setUp() throws InterruptedException {
        activity.setId(ID);
        activity.setStatus(0);
        activity.setSoldCount(0);
        activity.setTotalStock(STOCK);
        activity.setStartTime(LocalDateTime.now().minusMinutes(10));
        activity.setEndTime(LocalDateTime.now().plusMinutes(10));
        when(activities.findForPublish(ID)).thenReturn(activity);
        when(activities.changeStatus(ID, 0, 1)).thenReturn(1);
        when(locks.getLock(RedisKey.seckillActivityLock(ID))).thenReturn(lock);
        when(lock.tryLock(3, TimeUnit.SECONDS)).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        when(tx.getTransaction(any())).thenAnswer(invocation -> new SimpleTransactionStatus());
        when(lua.parse(anyList())).thenCallRealMethod();
    }

    @Test
    void kafkaCloseAfterRollbackReusesFrozenAmountAndRejectsAnUnverifiedSnapshot() {
        var store = mock(KafkaDurableReservationStore.class);
        var kafka = new SeckillActivityServiceImpl(activities, lua, locks, mock(), cache,
                new TransactionTemplate(tx), ledger, durable, skus, new SeckillAdmissionProperties(Mode.REDIS_KAFKA_DURABLE),
                gate, store, authority, orders);
        activity.setStatus(1);
        activity.setEndTime(LocalDateTime.now().minusMinutes(1));
        when(activities.changeStatus(ID, 1, 2)).thenReturn(1);
        when(store.close(eq(ID), any())).thenReturn(new KafkaDurableReservationStore.CloseResult("CORRUPT", 0, -1),
                new KafkaDurableReservationStore.CloseResult("ALREADY_CLOSED", 7, 15));
        when(authority.coversAcceptedAllocations(ID, 15)).thenReturn(false, true);
        when(orders.readyToClose(ID, 15, 12)).thenReturn(R.ok(false), R.ok(true));
        assertThrows(BizException.class, () -> kafka.end(ID));
        assertFalse(kafka.end(ID));
        assertFalse(kafka.end(ID));
        verifyNoInteractions(skus);
        assertTrue(kafka.end(ID));
        verify(skus).requireNativeAllocation(activity);
        verify(skus).closeSharded(ID, 7);
    }

    @Test
    void opensBucketsWithoutADurableLedgerAndCanRepublishWithoutReinitializing() {
        when(lua.execute(eq(PUBLISH), anyList(), eq("prepare"), anyInt(), eq(STOCK), anyLong())).thenAnswer(invocation -> {
            List<String> keys = invocation.getArgument(1);
            int count = RedisKey.SECKILL_STOCK_BUCKETS;
            assertEquals(RedisKey.seckillStockBucket(ID, 0), keys.get(0));
            assertEquals(RedisKey.seckillStatus(ID), keys.get(count));
            assertEquals(RedisKey.seckillReservationsDue(ID), keys.get(count + 4));
            return List.of(1L, 0L);
        });
        reply("activate", 1, 0);

        service.publish(ID);
        var steps = inOrder(skus, lua, activities, tx, gate, cache, lock);
        steps.verify(skus).requireNativeAllocation(activity);
        steps.verify(lua).execute(eq(PUBLISH), anyList(), eq("prepare"), eq(1), eq(STOCK), anyLong());
        steps.verify(activities).changeStatus(ID, 0, 1);
        steps.verify(lua).execute(eq(PUBLISH), anyList(), eq("activate"), eq(0), eq(STOCK), anyLong());
        steps.verify(tx).commit(any());
        steps.verify(gate).clear(ID);
        steps.verify(cache).invalidate(RedisKey.seckillActivityCache(ID));
        steps.verify(lock).unlock();
        activity.setStatus(1);
        service.publish(ID);

        verify(lua).execute(eq(PUBLISH), anyList(), eq("prepare"), eq(0), eq(STOCK), anyLong());
        verify(ledger, never()).initialize(ID, STOCK);
        verifyNoInteractions(durable);
    }

    @Test
    void shardedPublishLeavesAnExistingDurableLedgerAlone() {
        when(ledger.lock(ID)).thenReturn(new AdmissionMapper.Inventory(ID, STOCK, 0, false));
        assertThrows(BizException.class, () -> service.publish(ID));
        verifyNoInteractions(lua, durable, gate);
        verify(tx).rollback(any());
    }

    @Test
    void waitsForTheStartTimeAndOnlyActivatesADraftWithARedisMarker() {
        activity.setStartTime(LocalDateTime.now().plusMinutes(3));
        reply("prepare", 1, 0);
        service.publish(ID);
        verify(activities, never()).changeStatus(ID, 0, 1);
        verify(lua, never()).execute(eq(PUBLISH), anyList(), eq("activate"), anyInt(), eq(STOCK), anyLong());

        activity.setStartTime(LocalDateTime.now().minusMinutes(3));
        reply("preheated", 0, 0);
        service.activatePreheated(ID);
        verify(activities, never()).changeStatus(ID, 0, 1);

        reply("preheated", 1, 0);
        reply("activate", 1, 0);
        service.activatePreheated(ID);
        var steps = inOrder(activities, lua, tx, gate);
        steps.verify(activities).changeStatus(ID, 0, 1);
        steps.verify(lua).execute(eq(PUBLISH), anyList(), eq("activate"), eq(0), eq(STOCK), anyLong());
        steps.verify(tx).commit(any());
        steps.verify(gate).clear(ID);
        verifyNoInteractions(durable);
    }

    @Test
    void malformedBucketsRollBackActivation() {
        reply("preheated", 1, 0);
        reply("activate", -1, 0);
        assertThrows(BizException.class, () -> service.activatePreheated(ID));
        verify(tx).rollback(any());
        verifyNoInteractions(cache, gate);
    }

    @Test
    void oldSnapshotOrUnreachableOrdersKeepTheAllocationFrozen() {
        activity.setStatus(1);
        activity.setEndTime(LocalDateTime.now().minusMinutes(1));
        reply("close", 1, STOCK);
        assertFalse(service.end(ID));
        when(orders.outstandingStockCountForCutover(ID)).thenReturn(R.ok(1L));
        assertFalse(service.end(ID));
        verify(activities, never()).changeStatus(ID, 1, 2);
        verifyNoInteractions(skus);
    }

    @Test
    void simultaneousReturnChangesTheSnapshotAndDefersClose() {
        activity.setStatus(1);
        activity.setEndTime(LocalDateTime.now().minusMinutes(1));
        when(lua.execute(eq(PUBLISH), anyList(), eq("close"), anyInt(), eq(STOCK), anyLong()))
                .thenReturn(List.of(1L, 18L), List.of(1L, 19L));
        when(orders.outstandingStockCountForCutover(ID)).thenReturn(R.ok(1L));
        assertFalse(service.end(ID));
        verifyNoInteractions(skus);
    }

    @Test
    void expiryWaitsForReservationsAndReturnsTheBucketSum() {
        activity.setStatus(1);
        activity.setEndTime(LocalDateTime.now().minusMinutes(1));
        when(activities.changeStatus(ID, 1, 2)).thenReturn(1);
        reply("close", 0, 0);
        assertFalse(service.end(ID));
        verifyNoInteractions(skus, cache);
        verify(activities, never()).changeStatus(ID, 1, 2);

        reply("close", 1, 6);
        when(orders.outstandingStockCountForCutover(ID)).thenReturn(R.ok(13L));
        assertTrue(service.end(ID));
        verify(skus).closeSharded(ID, 6);
        verify(cache).invalidate(RedisKey.seckillActivityCache(ID));
    }

    @ParameterizedTest
    @CsvSource({"-1,0", "1,-1", "1,100"})
    void failedInventoryReconciliationLeavesQuotaAllocated(long code, long bucketSum) {
        activity.setStatus(1);
        activity.setEndTime(LocalDateTime.now().minusMinutes(1));
        reply("close", code, bucketSum);

        assertThrows(BizException.class, () -> service.end(ID));

        verifyNoInteractions(skus, cache);
        verify(activities, never()).changeStatus(ID, 1, 2);
    }

    private void reply(String phase, long code, long value) {
        when(lua.execute(eq(PUBLISH), anyList(), eq(phase), anyInt(), eq(STOCK), anyLong()))
                .thenReturn(List.of(code, value));
    }
}
