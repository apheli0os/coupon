package com.mall.seckill.service;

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
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;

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
    private final AdmissionBacklog backlog = mock(AdmissionBacklog.class);
    private final PrometheusMeterRegistry metrics = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final AdmissionInventory service = new AdmissionInventory(rows, activities, lua, new ObjectMapper(), tx,
            skus, backlog, new AdmissionPathMetrics(metrics),
            new ActivityAdmissionGate(2, 10, java.time.Duration.ofMillis(60), mock(AdmissionBacklog.class), metrics));
    private final SeckillActivity activity = new SeckillActivity();
    private final SeckillOrderMessage message = new SeckillOrderMessage();
    private final AdmissionMapper.Inventory open = new AdmissionMapper.Inventory(10, 1, 3, false);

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
        when(rows.stage(eq(10L), eq(20L), nullable(String.class), eq("order"), eq("sku"), anyString()))
                .thenAnswer(i -> context(null, null, true));
        when(lua.parse(anyList())).thenCallRealMethod();
        when(lua.execute(anyString(), anyList(), any(Object[].class))).thenReturn(List.of(1L, 0L));
    }

    private AdmissionMapper.StagedPurchase stage(String key) {
        return rows.stage(eq(10L), eq(20L), eq(key), eq("order"), eq("sku"), anyString());
    }

    @Test
    void closedBacklogReplaysOnlyPersistedReceiptsWithoutEnteringTheTransaction() {
        when(backlog.closed()).thenReturn(true);
        when(backlog.rejection()).thenReturn(new BizException(ResultCode.SECKILL_SYSTEM_BUSY));
        when(rows.receipt(10, 20, "old")).thenReturn("first");
        assertEquals("first", service.accept(message, "old"));
        assertThrows(BizException.class, () -> service.accept(message, "new"));
        assertThrows(BizException.class, () -> service.accept(message, null));
        verify(rows, never()).stage(eq(10L), eq(20L), nullable(String.class), anyString(), anyString(), anyString());
        verifyNoInteractions(manager, lua);
    }

    @Test
    void closureWhileWaitingForATransactionPreventsStaging() {
        when(backlog.closed()).thenReturn(false, true);
        when(backlog.rejection()).thenReturn(new BizException(ResultCode.SECKILL_SYSTEM_BUSY));
        assertThrows(BizException.class, () -> service.accept(message, "new"));
        verify(rows).receipt(10, 20, "new");
        verify(rows, never()).stage(eq(10L), eq(20L), anyString(), anyString(), anyString(), anyString());
        verifyNoInteractions(lua);
    }

    private AdmissionMapper.StagedPurchase context(String previous, String active, boolean staged) {
        return context(previous, active, staged, true, false);
    }

    private AdmissionMapper.StagedPurchase context(String previous, String active, boolean staged, boolean reserved, boolean frozen) {
        return new AdmissionMapper.StagedPurchase(reserved, activity.getStatus(), activity.getStartTime(), activity.getEndTime(),
                previous, active, 0, 4, frozen, staged);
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
    void aCommittedPurchaseIsMeasuredOnceAndItsFrozenReplayPreservesTheReceipt() {
        assertEquals("order", service.accept(message, "key"));
        verify(rows).stage(eq(10L),eq(20L),eq("key"),eq("order"),eq("sku"),contains("\"orderId\":\"order\""));
        when(stage("key")).thenReturn(context("first", "first", false, false, true));
        assertEquals("first", service.accept(message, "key"));
        var timers = metrics.find(AdmissionPathMetrics.NAME).timers();
        assertEquals(5, timers.size());
        assertTrue(timers.stream().allMatch(timer -> timer.count() == 1));
        String scrape = metrics.scrape(TextFormat.CONTENT_TYPE_004,
                Set.of("mall_seckill_admission_path_seconds_bucket", "mall_seckill_admission_path_seconds_sum"));
        assertTrue(scrape.contains("mall_seckill_admission_path_seconds_bucket{stage=\"ledger_call\",le=\"+Inf\",} 1.0"));
        assertTrue(scrape.contains("mall_seckill_admission_path_seconds_sum{stage=\"transaction_total\",}"));
    }

    @Test
    void duplicateWithStockRemainingRollsBackTheTentativeUnit() {
        var status = new SimpleTransactionStatus();
        when(manager.getTransaction(any())).thenReturn(status);
        when(stage("key")).thenReturn(context("original", "original", false));
        assertEquals("original", service.accept(message, "key"));
        assertTrue(status.isRollbackOnly());
        verify(rows).stage(eq(10L), eq(20L), eq("key"), eq("order"), eq("sku"), anyString());
        verifyNoInteractions(lua);
    }

    @Test
    void mirrorRollbackCommitsTheFreezeAndWithholdsTheReceipt() {
        when(lua.execute(anyString(), anyList(), any(Object[].class))).thenReturn(List.of(0L, 0L));
        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, null)).getCode());
        var events = inOrder(rows, lua, manager);
        events.verify(rows).stage(eq(10L), eq(20L), eq(null), eq("order"), eq("sku"), anyString());
        events.verify(lua).execute(anyString(), anyList(), any(Object[].class));
        events.verify(manager).rollback(any());
        events.verify(rows).freezeAt(10, 3);
    }

    @Test
    void databaseWriteFailureCannotAdvanceRedis() {
        doThrow(new IllegalStateException("SQL write failed")).when(rows)
                .stage(eq(10L), eq(20L), eq("key"), eq("order"), eq("sku"), anyString());
        assertThrows(IllegalStateException.class, () -> service.accept(message, "key"));
        verify(manager).rollback(any());
        verifyNoInteractions(lua);
        verify(rows, never()).freezeAt(10, 3);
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
        when(stage("new")).thenReturn(context(null, null, false));
        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, "new")).getCode());
        when(stage("original")).thenReturn(context("first", null, false));
        assertEquals("first", service.accept(message,"original"));
        verifyNoInteractions(lua);
    }

    @Test
    void invalidActivityOrEmptyStockCannotBecomeAdmissions() {
        when(stage(null)).thenReturn(null, context(null, null, false, false, true), context(null, null, false, false, false));
        assertThrows(BizException.class, () -> service.accept(message, null));
        assertThrows(BizException.class, () -> service.accept(message, null));
        assertEquals(ResultCode.SECKILL_SOLD_OUT.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, null)).getCode());
        when(stage(null)).thenAnswer(i -> context(null, "other", false));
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
        verify(rows).freeze(10);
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
