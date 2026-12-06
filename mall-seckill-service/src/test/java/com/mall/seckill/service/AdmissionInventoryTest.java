package com.mall.seckill.service;

import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.prometheus.client.exporter.common.TextFormat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class AdmissionInventoryTest {
    private final AdmissionMapper rows = mock(AdmissionMapper.class);
    private final SeckillActivityMapper activities = mock(SeckillActivityMapper.class);
    private final LuaScriptExecutor lua = mock(LuaScriptExecutor.class);
    private final PlatformTransactionManager manager = mock(PlatformTransactionManager.class);
    private final TransactionTemplate tx = new TransactionTemplate(manager);
    private final SkuSales skus = mock(SkuSales.class);
    private final PrometheusMeterRegistry metrics = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final AdmissionInventory service = new AdmissionInventory(rows, activities, lua, new ObjectMapper(), tx,
            skus, mock(AdmissionBacklog.class), new AdmissionPathMetrics(metrics),
            new SeckillAdmissionProperties(Mode.SQL_DURABLE), mock());
    private final SeckillActivity activity = new SeckillActivity();
    private final SeckillOrderMessage message = new SeckillOrderMessage();
    private final AdmissionMapper.Inventory open = new AdmissionMapper.Inventory(10, 1, 3, false);

    @Test
    void shardedRestorationClearsTheGateAndLateCreditsAreTransactionalAndIdempotent() {
        SeckillSoldOutGate gate = mock();
        var sharded = new AdmissionInventory(rows, activities, lua, new ObjectMapper(), tx, skus,
                mock(), new AdmissionPathMetrics(metrics), new SeckillAdmissionProperties(Mode.REDIS_SHARDED), gate);
        when(rows.lock(10)).thenReturn((AdmissionMapper.Inventory) null);
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK), anyList(), any(Object[].class)))
                .thenReturn(List.of(0L, 1L), List.of(2L, 2L), List.of(2L, 2L));
        when(rows.owns(10, 20, "late")).thenReturn(null, false);
        when(skus.returnAfterClose(10)).thenReturn(true);

        assertTrue(sharded.releaseLegacy(10, 20, "early", 3));
        verify(skus, never()).returnAfterClose(10);
        activity.setStatus(2);
        assertTrue(sharded.releaseLegacy(10, 20, "late", 3));
        assertTrue(sharded.releaseLegacy(10, 20, "late", 3));
        verify(skus).returnAfterClose(10);
        verify(rows).recordClosedStockReturn(10, 20, "late");
        verify(gate, times(3)).clear(10);
    }

    @BeforeEach
    void setup() {
        when(manager.getTransaction(any())).thenAnswer(i -> new SimpleTransactionStatus());
        activity.setId(10L);
        activity.setTotalStock(2);
        activity.setProductCode("sku");
        activity.setStartTime(LocalDateTime.now().minusHours(1));
        activity.setEndTime(LocalDateTime.now().plusHours(1));
        activity.setStatus(1);
        message.setActivityId(10L);
        message.setUserId(20L);
        message.setProductCode("sku");
        message.setOrderId("order");
        when(activities.selectById(10L)).thenReturn(activity);
        when(activities.findForPublish(10L)).thenReturn(activity);
        when(rows.lock(10L)).thenReturn(open);
        when(rows.purchaseContext(eq(10L), eq(20L), nullable(String.class), eq("sku")))
                .thenAnswer(i -> context(null, null, true));
        when(lua.parse(anyList())).thenCallRealMethod();
        when(lua.execute(anyString(), anyList(), any(Object[].class))).thenReturn(List.of(1L, 0L));
    }

    private AdmissionMapper.PurchaseContext context(String previous, String active, boolean verified) {
        return new AdmissionMapper.PurchaseContext(activity.getStatus(), activity.getStartTime(), activity.getEndTime(),
                42L, verified, previous, active);
    }

    @Test
    void legacyCancellationChoosesTheLedgerUnderTheSameActivityLockAsCutover() {
        when(rows.lock(10)).thenReturn(new AdmissionMapper.Inventory(10, 1, 0, true));
        when(rows.owns(10, 20, "original")).thenReturn(true, false);
        when(rows.owns(10, 20, "missing")).thenReturn(null);
        assertTrue(service.releaseLegacy(10, 20, "original", 3));
        assertTrue(service.releaseLegacy(10, 20, "original", 3));
        assertFalse(service.releaseLegacy(10, 20, "missing", 3));
        var ordered = inOrder(activities, rows);
        ordered.verify(activities).findForPublish(10);
        ordered.verify(rows).lock(10);
        ordered.verify(rows).release("original");
        verify(rows).advance(10, 2, true);
        verify(skus).returnAfterClose(10);
        verifyNoInteractions(lua);
    }

    @Test
    void migratedLegacyOrderRestoresTheNewProjectionOnlyOnce() {
        when(rows.owns(10, 20, "original")).thenReturn(true, false);
        assertTrue(service.releaseLegacy(10, 20, "original", 3));
        assertTrue(service.releaseLegacy(10, 20, "original", 3));
        verify(rows).advance(10, 2, false);
        verify(lua).execute(eq("lua/seckill_admission_projection.lua"), anyList(), any(Object[].class));
    }

    @Test
    void legacyRedisIsUsedOnlyWhenTheLockedActivityHasNoLedger() {
        when(rows.lock(10)).thenReturn(null);
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK), anyList(), any(Object[].class)))
                .thenReturn(List.of(0L, 2L), List.of(1L, 2L), List.of(-1L, 0L));
        assertTrue(service.releaseLegacy(10, 20, "original", 3));
        assertTrue(service.releaseLegacy(10, 20, "original", 3));
        assertFalse(service.releaseLegacy(10, 20, "original", 3));
        assertFalse(service.releaseLegacy(10, 20, "original", 16));
        verifyNoInteractions(skus);
    }

    @Test
    void admissionBindsMerchantAndStockToOriginalReceipt() {
        assertEquals("order", service.accept(message, "key"));
        verify(rows).accept(eq(10L),eq(20L),eq("key"),eq("order"),contains("\"merchantId\":42"));
        verify(rows).advance(10, 0, false);
        when(rows.purchaseContext(10, 20, "key", "sku")).thenReturn(context("first", "first", false));
        when(rows.lock(10)).thenReturn(new AdmissionMapper.Inventory(10, 0, 4, true));
        assertEquals("first", service.accept(message, "key"));
        var timers = metrics.find(AdmissionPathMetrics.NAME).timers();
        assertEquals(7, timers.size());
        assertTrue(timers.stream().allMatch(timer -> timer.count() == 1));
        String scrape = metrics.scrape(TextFormat.CONTENT_TYPE_004,
                Set.of("mall_seckill_admission_path_seconds_bucket", "mall_seckill_admission_path_seconds_sum"));
        assertTrue(scrape.contains("mall_seckill_admission_path_seconds_bucket{stage=\"inventory_lock\",le=\"+Inf\",} 1.0"));
        assertTrue(scrape.contains("mall_seckill_admission_path_seconds_sum{stage=\"inventory_lock\",}"));
    }

    @Test
    void anUnsafeProjectionRollsBackWithoutFreezingTheLedger() {
        when(lua.execute(anyString(), anyList(), any(Object[].class))).thenReturn(List.of(0L, 0L));
        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, null)).getCode());
        var events = inOrder(rows, lua, manager);
        events.verify(rows).accept(eq(10L), eq(20L), eq(null), eq("order"), anyString());
        events.verify(rows).advance(10, 0, false);
        events.verify(lua).execute(anyString(), anyList(), any(Object[].class));
        events.verify(manager).rollback(any());
        verify(rows, never()).freeze(10);
    }

    @Test
    void postProjectionPrimaryFailureAllowsSameKeyPurchaseAndConservesCommittedStock() {
        var sql = new AtomicReference<>(open);
        var mirror = new AtomicReference<>(open);
        var next = new AtomicReference<AdmissionMapper.Inventory>();
        var uncommittedReceipt = new AtomicReference<String>();
        var committedReceipt = new AtomicReference<String>();
        when(rows.lock(10)).thenAnswer(call -> sql.get());
        when(rows.purchaseContext(10, 20, "key", "sku"))
                .thenAnswer(call -> context(committedReceipt.get(), committedReceipt.get(), true));
        doAnswer(call -> {
            uncommittedReceipt.set(call.getArgument(3));
            return null;
        }).when(rows).accept(eq(10L), eq(20L), eq("key"), anyString(), anyString());
        doAnswer(call -> {
            next.set(new AdmissionMapper.Inventory(10, call.getArgument(1), sql.get().revision() + 1, call.getArgument(2)));
            return null;
        }).when(rows).advance(eq(10L), eq(0), eq(false));
        when(lua.execute(eq("lua/seckill_admission_projection.lua"), anyList(),
                eq("change"), eq(3L), eq(1), eq(4L), eq(0), any(Long.class))).thenAnswer(call -> {
            mirror.set(next.get());
            return List.of(1L, 0L);
        });
        doAnswer(call -> {
            assertEquals(4, mirror.get().revision());
            assertEquals(0, mirror.get().remaining());
            next.set(null);
            uncommittedReceipt.set(null);
            throw new TransactionSystemException("primary lost before SQL commit");
        }).doAnswer(call -> {
            sql.set(next.getAndSet(null));
            committedReceipt.set(uncommittedReceipt.getAndSet(null));
            return null;
        }).doNothing().when(manager).commit(any());

        assertThrows(TransactionSystemException.class, () -> service.accept(message, "key"));
        assertEquals(open, sql.get());
        assertEquals(4, mirror.get().revision());
        assertNull(committedReceipt.get());

        message.setOrderId("failover-order");
        assertEquals("failover-order", service.accept(message, "key"));
        message.setOrderId("replay-candidate");
        assertEquals("failover-order", service.accept(message, "key"));
        assertEquals(sql.get(), mirror.get());
        assertFalse(sql.get().frozen());
        int committedActiveOrders = 1 + (committedReceipt.get() == null ? 0 : 1);
        assertEquals(activity.getTotalStock(), sql.get().remaining() + committedActiveOrders);
        verify(rows, never()).freeze(10);
        verify(rows, times(2)).advance(10, 0, false);
    }

    @Test
    void databaseWriteFailureCannotAdvanceRedis() {
        doThrow(new IllegalStateException("SQL write failed")).when(rows).advance(10, 0, false);
        assertThrows(IllegalStateException.class, () -> service.accept(message, "key"));
        verify(manager).rollback(any());
        verifyNoInteractions(lua);
        verify(rows, never()).freeze(10);
        assertTrue(metrics.find(AdmissionPathMetrics.NAME).timers().stream().allMatch(timer -> timer.count() == 0));
    }

    @Test
    void recordsTimingOnlyAfterTheTransactionSuccessfullyCommits() {
        doAnswer(call -> {
            assertTrue(metrics.find(AdmissionPathMetrics.NAME).timers().stream().allMatch(timer -> timer.count() == 0));
            throw new IllegalStateException("commit unavailable");
        }).when(manager).commit(any());
        assertThrows(IllegalStateException.class, () -> service.accept(message, "key"));
        assertTrue(metrics.find(AdmissionPathMetrics.NAME).timers().stream().allMatch(timer -> timer.count() == 0));
    }

    @Test
    void immutableReceiptCanBeReadWithNoProjectionDuringRecovery() {
        when(rows.receipt(10,20,"old")).thenReturn("original");
        assertNull(service.receipt(10,20,null));
        assertEquals("original", service.receipt(10,20,"old"));
        when(rows.lock(10)).thenReturn(new AdmissionMapper.Inventory(10,0,3,true));
        when(rows.owns(10,20,"original")).thenReturn(true);
        assertTrue(service.release(10,20,"original"));
        verify(rows).advance(10,1,true);
        verify(skus).returnAfterClose(10);
        verifyNoInteractions(lua);
    }

    @Test
    void unverifiedSkuBlocksNewRequestWhileAllowingOriginalReceipt() {
        when(rows.purchaseContext(10,20,"new","sku")).thenReturn(context(null, null, false));
        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, "new")).getCode());
        when(rows.purchaseContext(10,20,"original","sku")).thenReturn(context("first", null, false));
        assertEquals("first", service.accept(message,"original"));
        verifyNoInteractions(lua);
    }

    @Test
    void invalidActivityOrEmptyStockCannotBecomeAdmissions() {
        when(rows.lock(10)).thenReturn(null, new AdmissionMapper.Inventory(10,1,1,true),
                new AdmissionMapper.Inventory(10,0,1,false), open, open);
        assertThrows(BizException.class, () -> service.accept(message, null));
        assertThrows(BizException.class, () -> service.accept(message, null));
        assertEquals(ResultCode.SECKILL_SOLD_OUT.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, null)).getCode());
        when(rows.purchaseContext(10,20,null,"sku")).thenAnswer(i -> context(null, "other", true));
        assertEquals(ResultCode.SECKILL_DUPLICATE.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, null)).getCode());
        activity.setStatus(2);
        assertThrows(BizException.class, () -> service.accept(message, null));
        verifyNoInteractions(lua);
    }

    @Test
    void releaseCommitsEvenWhenProjectionFailsAndReturnsOnlyOnce() {
        when(rows.owns(10,20,"order")).thenReturn(true, false, null);
        when(lua.execute(anyString(), anyList(), any(Object[].class))).thenThrow(new IllegalStateException("Redis unavailable"));
        assertTrue(service.release(10,20,"order"));
        assertTrue(service.release(10,20,"order"));
        assertFalse(service.release(10,20,"order"));
        verify(rows).release("order");
        verify(rows).advance(10,2,false);
        verify(rows, never()).freeze(10);
        verify(skus).returnAfterClose(10);
    }

    @Test
    void recoveryRequiresIndependentConservationBeforeReopening() {
        when(rows.activeCount(10)).thenReturn(0, 1);
        assertThrows(BizException.class, () -> service.recover(10));
        service.recover(10);
        verify(rows).reopen(10);
        service.open(activity, open);
        assertThrows(BizException.class, () -> service.open(activity, new AdmissionMapper.Inventory(10,1,3,true)));
        when(skus.releasePurchase(20,"order")).thenReturn(true);
        assertTrue(service.release(0,20,"order"));
    }
}
