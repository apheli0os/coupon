package com.mall.seckill.service;

import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.LegacyStockReturn;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.SeckillReservationStore.BatchRequestReceipts;
import com.mall.common.seckill.SeckillReservationStore.RequestIdentity;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.prometheus.client.exporter.common.TextFormat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class AdmissionInventoryTest {
    private final AdmissionMapper rows = mock(AdmissionMapper.class);
    private final SeckillActivityMapper activities = mock(SeckillActivityMapper.class);
    private final LuaScriptExecutor lua = mock(LuaScriptExecutor.class);
    private final PlatformTransactionManager manager = mock(PlatformTransactionManager.class);
    private final TransactionTemplate tx = new TransactionTemplate(manager);
    private final SkuSales skus = mock(SkuSales.class);
    private final PrometheusMeterRegistry metrics = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final AdmissionBacklog backlog = mock();
    private final DurableOrderPublisher publisher = mock();
    private final SeckillReservationStore reservations = mock();
    private final AdmissionInventory service = new AdmissionInventory(rows, activities, lua, new ObjectMapper(), tx,
            skus, backlog, new AdmissionPathMetrics(metrics),
            new SeckillAdmissionProperties(Mode.SQL_DURABLE), mock(), publisher, reservations);
    private final SeckillActivity activity = new SeckillActivity();
    private final SeckillOrderMessage message = new SeckillOrderMessage();
    private final AdmissionMapper.Inventory open = new AdmissionMapper.Inventory(10, 1, 3, false);

    @Test
    void redisReturnsAreBoundedAndOnlyConfirmedBucketsAreReported() {
        when(rows.lock(10)).thenReturn((AdmissionMapper.Inventory) null);
        var first = new LegacyStockReturn("old", 20, 10, 0);
        var second = new LegacyStockReturn("other", 22, 10, 15);
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK), anyList(), any(Object[].class)))
                .thenReturn(List.of(0L, -1L), List.of(1L, 0L), List.of());
        var returns = List.of(first, second, first);
        assertEquals(List.of("old"), service.releaseLegacyBatch(10, returns));
        assertEquals(List.of("old", "other"), service.releaseLegacyBatch(10, returns));
        assertThrows(IllegalStateException.class, () -> service.releaseLegacyBatch(10, returns));
        verify(rows, times(3)).lock(10);
        verifyNoInteractions(skus);
        assertThrows(BizException.class, () -> service.releaseLegacyBatch(11, returns));
        assertThrows(BizException.class, () -> service.releaseLegacyBatch(10, List.of(first, new LegacyStockReturn("old", 20, 10, 1))));
        assertThrows(BizException.class, () -> service.releaseLegacyBatch(10, List.of(new LegacyStockReturn("invalid", 20, 10, 16))));
        assertThrows(BizException.class, () -> service.releaseLegacyBatch(10, List.of()));
    }

    @Test
    void migratedLegacyBatchUsesOnlyTheSqlOwnersAndCreditsOnce() {
        var one = new LegacyStockReturn("one", 20, 10, 3);
        var two = new LegacyStockReturn("two", 21, 10, 9);
        when(rows.lockReceipts(eq(10L), any())).thenReturn(List.of(
                new AdmissionMapper.ReleaseRow("one", 20, true),
                new AdmissionMapper.ReleaseRow("two", 21, false)));
        when(rows.releaseBatch(10, List.of("one"))).thenReturn(1);
        assertEquals(List.of("one", "two"), service.releaseLegacyBatch(10, List.of(one, two)));
        verify(rows).advance(10, 2, false);
        verify(lua, never()).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK), anyList(), any(Object[].class));
    }

    @Test
    void shardedRestorationClearsTheGateAndLateCreditsAreTransactionalAndIdempotent() {
        SeckillSoldOutGate gate = mock();
        var sharded = new AdmissionInventory(rows, activities, lua, new ObjectMapper(), tx, skus,
                mock(), new AdmissionPathMetrics(metrics), new SeckillAdmissionProperties(Mode.REDIS_SHARDED), gate, publisher,
                reservations);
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
        when(rows.activityInfo(10)).thenAnswer(i -> activityInfo(true));
        when(reservations.findRequestReceiptsWithStatus(eq(10L), anyList()))
                .thenReturn(new BatchRequestReceipts(Map.of(), "D:3:1"));
        when(lua.parse(anyList())).thenCallRealMethod();
        when(lua.execute(anyString(), anyList(), any(Object[].class))).thenReturn(List.of(1L, 0L));
    }

    private AdmissionMapper.ActivityInfo activityInfo(boolean verified) {
        return new AdmissionMapper.ActivityInfo(activity.getStatus(), activity.getStartTime(), activity.getEndTime(),
                "sku", 42L, verified);
    }

    private AdmissionMapper.ExistingReceipt prior(long user, String key, String order) {
        return new AdmissionMapper.ExistingReceipt(user, key, order, false, false);
    }

    private AdmissionMapper.ExistingReceipt active(long user, String order) {
        return new AdmissionMapper.ExistingReceipt(user, null, order, true, false);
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
        assertEquals("order", service.accept(message, "key").receipt().orderId());
        verify(rows).activityInfo(10);
        verify(rows).acceptBatch(argThat(winners ->
                winners.size() == 1 && winners.get(0).payload().contains("\"merchantId\":42")), eq(500L));
        ArgumentCaptor<List<SeckillOrderMessage>> snapshots = ArgumentCaptor.captor();
        var committed = inOrder(manager, publisher);
        committed.verify(manager).commit(any());
        committed.verify(publisher).publishCommitted(snapshots.capture());
        var snapshot = snapshots.getValue().get(0);
        assertNotSame(message, snapshot);
        assertEquals(message, snapshot);
        message.setOrderId("caller-mutated");
        assertEquals("order", snapshot.getOrderId());
        verify(rows).advance(10, 0, false);
        when(rows.existingReceipts(eq(10L), any(), any())).thenReturn(List.of(prior(20, "key", "first")));
        when(rows.lock(10)).thenReturn(new AdmissionMapper.Inventory(10, 0, 4, true));
        assertEquals("first", service.accept(message, "key").receipt().orderId());
        verify(rows, never()).receipt(eq(10L), eq(20L), anyString());
        verify(reservations, times(2)).findRequestReceiptsWithStatus(10, List.of(new RequestIdentity(20, "key")));
        var timers = metrics.find(AdmissionPathMetrics.NAME).timers();
        assertEquals(8, timers.size());
        assertEquals(1, metrics.get(AdmissionPathMetrics.NAME).tag("stage", "legacy_receipts").timer().count());
        assertTrue(timers.stream().allMatch(timer -> timer.count() == 1));
        String scrape = metrics.scrape(TextFormat.CONTENT_TYPE_004,
                Set.of("mall_seckill_admission_path_seconds_bucket", "mall_seckill_admission_path_seconds_sum"));
        assertTrue(scrape.contains("mall_seckill_admission_path_seconds_bucket{stage=\"inventory_lock\",le=\"+Inf\",} 1.0"));
        assertTrue(scrape.contains("mall_seckill_admission_path_seconds_sum{stage=\"inventory_lock\",}"));
    }

    @Test
    void legacyReceiptReplaysBeforeLockWithoutWritesOrASuccessfulCommit() {
        var identity = new RequestIdentity(20, "old");
        when(rows.existingReceipts(eq(10L), any(), any())).thenReturn(List.of(active(20, "legacy")));
        when(reservations.findRequestReceiptsWithStatus(10, List.of(identity))).thenReturn(new BatchRequestReceipts(Map.of(identity, "legacy"), "D:3:1"));
        doThrow(new TransactionSystemException("SQL commit unavailable")).when(manager).commit(any());

        assertEquals(new AdmissionInventory.AdmissionResult(
                new SeckillReceipt("legacy", SeckillReceipt.State.PROVISIONAL), false), service.accept(message, "old"));

        var ordered = inOrder(reservations, manager, rows);
        ordered.verify(reservations).findRequestReceiptsWithStatus(10, List.of(identity));
        ordered.verify(manager).getTransaction(any());
        ordered.verify(rows).lock(10);
        verifyNoMoreInteractions(reservations);
        verify(rows, never()).acceptBatch(anyList(), anyLong());
        verify(rows, never()).advance(eq(10L), anyInt(), anyBoolean());
        verifyNoInteractions(lua, publisher);
    }

    @Test
    void sqlReceiptTakesPrecedenceOverLegacyReceipt() {
        var identity = new RequestIdentity(20, "old");
        when(reservations.findRequestReceiptsWithStatus(10, List.of(identity))).thenReturn(new BatchRequestReceipts(Map.of(identity, "legacy"), "D:3:1"));
        when(rows.existingReceipts(eq(10L), any(), any())).thenReturn(List.of(prior(20, "old", "original")));

        assertEquals(new AdmissionInventory.AdmissionResult(
                new SeckillReceipt("original", SeckillReceipt.State.DURABLY_ACCEPTED), false),
                service.accept(message, "old"));
        verifyNoInteractions(lua, publisher);
    }

    @Test
    void absentLegacyReceiptAllowsANewKeyedAdmission() {
        assertEquals(new AdmissionInventory.AdmissionResult(
                new SeckillReceipt("order", SeckillReceipt.State.DURABLY_ACCEPTED), true), service.accept(message, "new"));

        verify(reservations).findRequestReceiptsWithStatus(10, List.of(new RequestIdentity(20, "new")));
        verify(rows).advance(10, 0, false);
    }

    @Test
    void anUnsafeProjectionRollsBackWithoutFreezingTheLedger() {
        when(lua.execute(anyString(), anyList(), any(Object[].class))).thenReturn(List.of(0L, 0L));
        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, null)).getCode());
        var events = inOrder(rows, lua, manager);
        events.verify(rows).acceptBatch(anyList(), eq(500L));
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
        when(rows.existingReceipts(eq(10L), any(), any())).thenAnswer(call ->
                committedReceipt.get() == null ? List.of() : List.of(prior(20, "key", committedReceipt.get())));
        doAnswer(call -> {
            List<AdmissionMapper.Winner> winners = call.getArgument(0);
            uncommittedReceipt.set(winners.get(0).orderId());
            return null;
        }).when(rows).acceptBatch(anyList(), eq(500L));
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
        assertEquals("failover-order", service.accept(message, "key").receipt().orderId());
        message.setOrderId("replay-candidate");
        assertEquals("failover-order", service.accept(message, "key").receipt().orderId());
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
        verifyNoInteractions(publisher);
    }

    @Test
    void releasesOnlyMatchingActiveOwnersOnceAndReturnsPriorAcknowledgements() {
        var first = new AdmissionOwner("active", 2, 10);
        var prior = new AdmissionOwner("released", 3, 10);
        var wrong = new AdmissionOwner("foreign", 4, 10);
        when(rows.lockReceipts(eq(10L), any())).thenReturn(List.of(
                new AdmissionMapper.ReleaseRow("active", 2, true),
                new AdmissionMapper.ReleaseRow("released", 3, false),
                new AdmissionMapper.ReleaseRow("foreign", 5, true)));
        when(rows.releaseBatch(10, List.of("active"))).thenReturn(1);
        assertEquals(List.of("active", "released"), service.releaseBatch(10, List.of(first, prior, wrong, first)));
        var locks = inOrder(rows);
        locks.verify(rows).lock(10);
        locks.verify(rows).lockReceipts(10, Set.of("active", "released", "foreign"));
        locks.verify(rows).releaseBatch(10, List.of("active"));
        locks.verify(rows).advance(10, 2, false);
        verify(skus).returnAfterClose(10, 1);
        assertThrows(BizException.class, () -> service.releaseBatch(10, List.of(first, new AdmissionOwner("active", 7, 10))));
        assertThrows(BizException.class, () -> service.releaseBatch(11, List.of(first)));
        assertThrows(BizException.class, () -> service.releaseBatch(10, List.of()));
    }

    @Test
    void closedQuotaIsCreditedWithoutReopeningOrWritingRedisProjection() {
        when(rows.owns(10, 2, "single")).thenReturn(true);
        when(skus.returnAfterClose(10)).thenReturn(true);
        assertTrue(service.release(10, 2, "single"));
        when(rows.lockReceipts(eq(10L), any())).thenReturn(List.of(
                new AdmissionMapper.ReleaseRow("a", 2, true), new AdmissionMapper.ReleaseRow("b", 3, true)));
        when(rows.releaseBatch(10, List.of("a", "b"))).thenReturn(2);
        when(skus.returnAfterClose(10, 2)).thenReturn(true);
        assertEquals(List.of("a", "b"), service.releaseBatch(10,
                List.of(new AdmissionOwner("a", 2, 10), new AdmissionOwner("b", 3, 10))));
        verify(rows).advance(10, 3, false);
        verifyNoInteractions(lua);
    }

    @Test
    void changingReleaseCountRollsBackWithoutReturningAnyQuota() {
        when(rows.lockReceipts(eq(10L), any())).thenReturn(List.of(new AdmissionMapper.ReleaseRow("active", 2, true)));
        assertThrows(IllegalStateException.class, () -> service.releaseBatch(10, List.of(new AdmissionOwner("active", 2, 10))));
        verify(manager).rollback(any());
        verifyNoInteractions(skus);
        verify(rows, never()).advance(anyLong(), anyInt(), anyBoolean());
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
        when(rows.activityInfo(10)).thenReturn(activityInfo(false));
        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, "new")).getCode());
        when(rows.existingReceipts(eq(10L), any(), any())).thenReturn(List.of(prior(20, "original", "first")));
        assertEquals("first", service.accept(message,"original").receipt().orderId());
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
        when(rows.existingReceipts(eq(10L), any(), any())).thenReturn(List.of(active(20, "other")));
        assertEquals(ResultCode.SECKILL_DUPLICATE.getCode(), assertThrows(BizException.class,
                () -> service.accept(message, null)).getCode());
        activity.setStatus(2);
        assertThrows(BizException.class, () -> service.accept(message, null));
        verifyNoInteractions(lua, reservations);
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
    @Test
    void archivedLegacyKeyRemainsProvisionalWhenRedisIsUnavailable() {
        when(reservations.findRequestReceiptsWithStatus(eq(10L), anyList()))
                .thenThrow(new RedisConnectionFailureException("promoted"));
        when(rows.existingReceipts(eq(10L), any(), any())).thenReturn(List.of(
                new AdmissionMapper.ExistingReceipt(20, "cancelled", "original", false, true)));
        var replay = service.accept(message, "cancelled");
        assertFalse(replay.newlyAccepted());
        assertEquals(new SeckillReceipt("original", SeckillReceipt.State.PROVISIONAL), replay.receipt());
        verify(rows, never()).acceptBatch(anyList(), anyLong());
        verifyNoInteractions(publisher);
    }

    @Test
    void overflowReturnsTheExistingKeyAndDoesNotExceedTheQueueBound() throws Exception {
        var gate = new LockGate();
        var small = new AdmissionInventory(rows, activities, lua, new ObjectMapper(), tx, skus, backlog,
                new AdmissionPathMetrics(metrics),
                new SeckillAdmissionProperties(Mode.SQL_DURABLE, 2, Duration.ofMillis(500), 1, Duration.ofMillis(250)),
                mock(), publisher, reservations);
        when(rows.lock(10)).thenAnswer(call -> gate.block(open));
        when(rows.keyedReceipts(10, List.of(new AdmissionMapper.RequestKey(20, "old"))))
                .thenReturn(List.of(new AdmissionMapper.ExistingReceipt(20, "old", "released", false, true)));
        var leader = new FutureTask<>(() -> small.accept(message, "first"));
        var waiting = new FutureTask<>(() -> small.accept(message, "old"));
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            pool.execute(leader);
            gate.awaitEntered();
            pool.execute(waiting);
            await().pollInterval(Duration.ofMillis(5)).atMost(Duration.ofSeconds(2)).until(() -> small.queuedCount(10) == 1);
            assertThrows(BizException.class, () -> small.accept(message, null));
            assertEquals("released", waiting.get(3, TimeUnit.SECONDS).receipt().orderId());
            assertEquals(0, small.queuedCount(10));
            assertEquals(1, metrics.get("mall.seckill.admission.queue.overflow").tag("reason", "full").counter().count());
            assertEquals(1, metrics.get("mall.seckill.admission.queue.overflow").tag("reason", "timeout").counter().count());
        } finally {
            gate.release();
            pool.shutdown();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertTrue(leader.get().newlyAccepted());
        verify(rows).acceptBatch(anyList(), anyLong());
    }

    @Test
    void aReplayQueueTimeoutDoesNotAttributeAnUnexaminedKeyToTheBacklog() throws Exception {
        var gate = new LockGate();
        var guard = new AdmissionBacklog(rows, metrics, Duration.ofMillis(750),
                Duration.ofMillis(750), false, new MockEnvironment());
        var blocked = new AdmissionInventory(rows, activities, lua, new ObjectMapper(), tx, skus, guard,
                new AdmissionPathMetrics(metrics),
                new SeckillAdmissionProperties(Mode.SQL_DURABLE, 2, Duration.ofMillis(500), 1, Duration.ofMillis(100)),
                mock(), publisher, reservations);
        when(rows.keyedReceipts(10, List.of(new AdmissionMapper.RequestKey(20, "prior")))).thenAnswer(call -> {
            gate.block(open);
            return List.of(prior(20, "prior", "original"));
        });
        var leader = new FutureTask<>(() -> blocked.accept(message, "prior"));
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            executor.execute(leader);
            gate.awaitEntered();
            var error = assertThrows(BizException.class, () -> blocked.accept(message, "prior"));
            assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), error.getCode());
            assertEquals(1, metrics.get("mall.seckill.admission.queue.overflow").tag("reason", "replay_timeout").counter().count());
            assertEquals(0, metrics.get("mall.seckill.admission.backlog.rejected").counter().count());
        } finally {
            gate.release();
            executor.shutdown();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals("original", leader.get().receipt().orderId());
        assertEquals("original", blocked.accept(message, "prior").receipt().orderId());
        verifyNoInteractions(manager, publisher);
    }

    @Test
    void closedGateOnlyCountsRequestsThatDidNotReplayAnExistingReceipt() {
        var guard = new AdmissionBacklog(rows, metrics, Duration.ofMillis(750),
                Duration.ofMillis(750), false, new MockEnvironment());
        var blocked = new AdmissionInventory(rows, activities, lua, new ObjectMapper(), tx,
                skus, guard, new AdmissionPathMetrics(metrics), new SeckillAdmissionProperties(Mode.SQL_DURABLE),
                mock(), publisher, reservations);
        stubReplayLookups();

        assertEquals("original", blocked.accept(message, "prior").receipt().orderId());
        assertEquals("provisional", blocked.accept(message, "legacy").receipt().orderId());
        assertThrows(BizException.class, () -> blocked.accept(message, "new"));
        assertEquals(1.0, metrics.get("mall.seckill.admission.backlog.rejected").counter().count());
        verifyNoInteractions(manager, publisher);
    }

    @Test
    void closedBacklogReplaysSqlFirstThenLegacyWithoutStartingTransactions() {
        var closed = new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
        when(backlog.capacityRejection(10)).thenReturn(closed);
        stubReplayLookups();

        assertSame(closed, assertThrows(BizException.class, () -> service.accept(message, null)));
        assertEquals(new AdmissionInventory.AdmissionResult(
                new SeckillReceipt("original", SeckillReceipt.State.DURABLY_ACCEPTED), false),
                service.accept(message, "prior"));
        assertEquals(new AdmissionInventory.AdmissionResult(
                new SeckillReceipt("provisional", SeckillReceipt.State.PROVISIONAL), false),
                service.accept(message, "legacy"));

        var lookup = inOrder(rows, reservations);
        lookup.verify(rows).keyedReceipts(10, List.of(new AdmissionMapper.RequestKey(20, "prior")));
        lookup.verify(rows).keyedReceipts(10, List.of(new AdmissionMapper.RequestKey(20, "legacy")));
        lookup.verify(reservations).findRequestReceipts(10, List.of(new RequestIdentity(20, "legacy")));
        verifyNoMoreInteractions(reservations, rows);
        verifyNoInteractions(manager, publisher);
        assertRetired();
    }

    private void stubReplayLookups() {
        when(rows.keyedReceipts(10, List.of(new AdmissionMapper.RequestKey(20, "prior"))))
                .thenReturn(List.of(prior(20, "prior", "original")));
        var legacy = new RequestIdentity(20, "legacy");
        when(reservations.findRequestReceipts(10, List.of(legacy))).thenReturn(Map.of(legacy, "provisional"));
    }

    @Test
    void closedBacklogKeepsTheBusyErrorWhenLegacyLookupFails() {
        var closed = new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
        when(backlog.capacityRejection(10)).thenReturn(closed);
        when(reservations.findRequestReceipts(10L, List.of(new RequestIdentity(20, "new"))))
                .thenThrow(new RedisConnectionFailureException("Redis offline"));

        assertSame(closed, assertThrows(BizException.class, () -> service.accept(message, "new")));
        verify(rows).keyedReceipts(10, List.of(new AdmissionMapper.RequestKey(20, "new")));
        verifyNoInteractions(manager, publisher);
    }

    @Test
    void redisBatchFailureReplaysCommittedSqlAndKeepsEveryUnconfirmedKeyRetryable() throws Exception {
        var lock = new LockGate();
        var identities = List.of(new RequestIdentity(21, "prior"), new RequestIdentity(22, "duplicate"),
                new RequestIdentity(23, "sold-out"));
        when(rows.lock(10)).thenAnswer(call -> lock.block(open)).thenReturn(new AdmissionMapper.Inventory(10, 0, 4, false));
        when(rows.existingReceipts(eq(10L), any(), any()))
                .thenReturn(List.of(prior(21, "prior", "original"), active(22, "held")));
        when(reservations.findRequestReceiptsWithStatus(10, identities)).thenThrow(new RedisConnectionFailureException("Redis offline"));
        var initial = start(message, null);
        lock.awaitEntered();
        var replay = enqueue(21, "replay", "prior");
        var duplicate = enqueue(22, "duplicate", "duplicate");
        var soldOut = enqueue(23, "sold-out", "sold-out");

        lock.release();

        assertEquals("order", initial.result());
        assertEquals(new AdmissionInventory.AdmissionResult(
                new SeckillReceipt("original", SeckillReceipt.State.DURABLY_ACCEPTED), false), replay.admissionResult());
        duplicate.assertCode(ResultCode.SECKILL_SYSTEM_BUSY);
        soldOut.assertCode(ResultCode.SECKILL_SYSTEM_BUSY);
        verify(reservations).findRequestReceiptsWithStatus(10, identities);
        verifyNoMoreInteractions(reservations);
        verify(rows).acceptBatch(anyList(), eq(500L));
        assertRetired();
    }

    @Test
    void receiptMissBeforeLegacyWritesAreFencedRequiresAFreshRetry() {
        var identities = List.of(new RequestIdentity(20, "racing"));
        when(reservations.findRequestReceiptsWithStatus(10, identities))
                .thenReturn(new BatchRequestReceipts(Map.of(), "1"),
                        new BatchRequestReceipts(Map.of(identities.get(0), "original"), "D:3:1"));

        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(),
                assertThrows(BizException.class, () -> service.accept(message, "racing")).getCode());
        assertEquals(new SeckillReceipt("original", SeckillReceipt.State.PROVISIONAL),
                service.accept(message, "racing").receipt());
        verify(rows, never()).acceptBatch(anyList(), anyLong());
        verifyNoInteractions(lua, publisher);
    }

    @Test
    void missingProjectionIsRepairedWithoutAdmittingAgainstAnUnfencedReceiptMiss() {
        var identities = List.of(new RequestIdentity(20, "key"));
        when(reservations.findRequestReceiptsWithStatus(10, identities))
                .thenReturn(new BatchRequestReceipts(Map.of(), null), new BatchRequestReceipts(Map.of(), "D:3:1"));

        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(),
                assertThrows(BizException.class, () -> service.accept(message, "key")).getCode());
        verify(rows, never()).acceptBatch(anyList(), anyLong());
        verify(lua).execute(eq("lua/seckill_admission_projection.lua"), anyList(), eq("change"),
                eq(3L), eq(1), eq(3L), eq(1), anyLong());

        assertTrue(service.accept(message, "key").newlyAccepted());
    }

    @Test
    void handoffReturnsTheInitialLeaderWhileTheFifoBatchResolvesReplaysDuplicatesAndScarcity() throws Exception {
        var firstLock = new LockGate();
        var secondLock = new LockGate();
        when(rows.lock(10)).thenAnswer(call -> firstLock.block(open))
                .thenAnswer(call -> secondLock.block(new AdmissionMapper.Inventory(10, 2, 4, false)));
        var initial = start(message, "initial");
        firstLock.awaitEntered();
        var first = enqueue(21, "first", "a");
        var replay = enqueue(21, "replay-candidate", "a");
        var duplicate = enqueue(21, "duplicate-candidate", "b");
        var second = enqueue(22, "second", "c");
        var exhausted = enqueue(23, "exhausted", "d");
        verify(manager).getTransaction(any());

        firstLock.release();
        secondLock.awaitEntered();
        assertEquals("order", initial.result());
        assertFalse(first.task().isDone());
        secondLock.release();

        assertEquals("first", first.result());
        assertEquals("first", replay.result());
        assertTrue(first.admissionResult().newlyAccepted());
        assertFalse(replay.admissionResult().newlyAccepted());
        duplicate.assertCode(ResultCode.SECKILL_DUPLICATE);
        assertEquals("second", second.result());
        exhausted.assertCode(ResultCode.SECKILL_SOLD_OUT);
        verify(rows, times(2)).lock(10);
        verify(reservations).findRequestReceiptsWithStatus(10, List.of(new RequestIdentity(20, "initial")));
        verify(reservations).findRequestReceiptsWithStatus(10, List.of(new RequestIdentity(21, "a"),
                new RequestIdentity(21, "b"), new RequestIdentity(22, "c"), new RequestIdentity(23, "d")));
        verifyNoMoreInteractions(reservations);
        verify(rows, times(2)).activityInfo(10);
        verify(rows).existingReceipts(10, Set.of(21L, 22L, 23L), Set.of(
                new AdmissionMapper.RequestKey(21, "a"), new AdmissionMapper.RequestKey(21, "b"),
                new AdmissionMapper.RequestKey(22, "c"), new AdmissionMapper.RequestKey(23, "d")));
        verify(rows).acceptBatch(argThat(winners ->
                winners.stream().map(AdmissionMapper.Winner::orderId).toList().equals(List.of("first", "second"))), eq(500L));
        verify(rows, times(2)).advance(10, 0, false);
        verify(lua, times(2)).execute(anyString(), anyList(), any(Object[].class));
        verify(publisher, times(2)).publishCommitted(anyList());
        assertTrue(metrics.find(AdmissionPathMetrics.NAME).timers().stream().allMatch(timer -> timer.count() == 2));
        assertEquals(3, metrics.get("mall.seckill.admission.queue.wait").timer().count());
        assertEquals(2, metrics.get("mall.seckill.admission.batch.size").summary().count());
        assertEquals(3.0, metrics.get("mall.seckill.admission.batch.size").summary().totalAmount());
        assertRetired();
    }

    @Test
    void backlogClosingWhileQueuedRejectsEachNewRequestAndKeepsExistingReceipts() throws Exception {
        var lock = new LockGate();
        when(rows.lock(10)).thenAnswer(call -> lock.block(open)).thenReturn(open);
        when(rows.existingReceipts(eq(10L), any(), any())).thenReturn(List.of(prior(21, "old", "original")));
        var initial = start(message, "initial");
        lock.awaitEntered();
        var replay = enqueue(21, "replay", "old");
        var first = enqueue(22, "first", "new");
        var second = enqueue(23, "second", "new");
        var closed = new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
        when(backlog.capacityRejection(10)).thenReturn(closed);
        lock.release();

        initial.assertCode(ResultCode.SECKILL_SYSTEM_BUSY);
        assertEquals("original", replay.result());
        first.assertCode(ResultCode.SECKILL_SYSTEM_BUSY);
        second.assertCode(ResultCode.SECKILL_SYSTEM_BUSY);
        verify(rows, never()).acceptBatch(anyList(), eq(500L));
        verifyNoInteractions(publisher);
        assertRetired();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedBatchPreservesCommittedReplaysAndRejectsSpeculativeOutcomes(boolean commitFails) throws Exception {
        var lock = new LockGate();
        var commitFailure = new TransactionSystemException("commit unavailable");
        when(rows.lock(10)).thenAnswer(call -> lock.block(open)).thenReturn(open);
        when(rows.existingReceipts(eq(10L), any(), any())).thenReturn(List.of(prior(20, "old", "original"), active(24, "held")));
        if (commitFails) {
            doNothing().doThrow(commitFailure).when(manager).commit(any());
        } else {
            when(lua.execute(anyString(), anyList(), any(Object[].class))).thenReturn(List.of(0L, 0L));
        }
        var initial = start(message, "old");
        lock.awaitEntered();
        var replay = enqueue(20, "replay", "old");
        var winner = enqueue(21, "new", "same");
        var dependent = enqueue(21, "dependent", "same");
        var duplicate = enqueue(21, "duplicate", "other");
        var soldOut = enqueue(22, "sold-out", "other");
        var committedOwner = enqueue(24, "db-duplicate", "other");
        lock.release();

        assertEquals("original", initial.result());
        assertEquals("original", replay.result());
        committedOwner.assertCode(ResultCode.SECKILL_DUPLICATE);
        for (var speculative : List.of(winner, dependent, duplicate, soldOut)) {
            if (commitFails) {
                assertSame(commitFailure, speculative.failure());
            } else {
                speculative.assertCode(ResultCode.SECKILL_SYSTEM_BUSY);
            }
        }
        if (!commitFails) {
            verify(manager).rollback(any());
        }
        verify(rows, never()).freeze(10);
        verifyNoInteractions(publisher);
        assertTrue(metrics.find(AdmissionPathMetrics.NAME).timers().stream().allMatch(timer -> timer.count() == 0));
        assertRetired();
    }

    @Test
    void interruptedQueuedWaiterIsRemovedAndLeaderErrorHandsOffToTheNextWaiter() throws Exception {
        var lock = new LockGate();
        var lost = new AssertionError("leader lost");
        when(rows.lock(10)).thenAnswer(call -> {
            lock.block(open);
            throw lost;
        }).thenReturn(open);
        var initial = start(message, null);
        lock.awaitEntered();
        var cancelled = enqueue(21, "cancelled", "key");
        var next = enqueue(22, "next", "key");
        cancelled.thread().interrupt();

        cancelled.assertCode(ResultCode.SECKILL_SYSTEM_BUSY);
        lock.release();
        assertSame(lost, initial.failure());
        assertEquals("next", next.result());
        verify(rows).existingReceipts(10, Set.of(22L), Set.of(new AdmissionMapper.RequestKey(22, "key")));
        verify(rows, times(2)).lock(10);
        verify(manager).rollback(any());
        assertRetired();
    }

    @Test
    void interruptionAfterDrainKeepsTheCommittedOutcomeAndRestoresTheInterruptFlag() throws Exception {
        var firstLock = new LockGate();
        var secondLock = new LockGate();
        when(rows.lock(10)).thenAnswer(call -> firstLock.block(open))
                .thenAnswer(call -> secondLock.block(new AdmissionMapper.Inventory(10, 2, 4, false)));
        var initial = start(message, null);
        firstLock.awaitEntered();
        var promoted = enqueue(21, "promoted", "a");
        var drained = enqueue(22, "drained", "b");
        firstLock.release();
        secondLock.awaitEntered();
        drained.thread().interrupt();
        secondLock.release();

        assertEquals("order", initial.result());
        assertEquals("promoted", promoted.result());
        assertEquals("drained", drained.result());
        assertTrue(drained.interrupted().get());
        assertRetired();
    }

    private void assertRetired() {
        await().atMost(Duration.ofSeconds(5)).until(() -> service.activeBatcherCount() == 0);
    }

    private Caller enqueue(long user, String order, String key) {
        var candidate = new SeckillOrderMessage();
        candidate.setActivityId(10L);
        candidate.setUserId(user);
        candidate.setOrderId(order);
        candidate.setProductCode("sku");
        int expected = service.queuedCount(10) + 1;
        var caller = start(candidate, key);
        await().atMost(Duration.ofSeconds(5)).until(() -> service.queuedCount(10) == expected);
        return caller;
    }

    private Caller start(SeckillOrderMessage candidate, String key) {
        var interrupted = new AtomicBoolean();
        var task = new FutureTask<>(() -> {
            try {
                return service.accept(candidate, key);
            } finally {
                interrupted.set(Thread.currentThread().isInterrupted());
            }
        });
        var thread = new Thread(task, candidate.getOrderId());
        thread.setDaemon(true);
        thread.start();
        return new Caller(task, thread, interrupted);
    }

    private record Caller(FutureTask<AdmissionInventory.AdmissionResult> task, Thread thread, AtomicBoolean interrupted) {
        AdmissionInventory.AdmissionResult admissionResult() throws Exception {
            return task.get(5, TimeUnit.SECONDS);
        }

        String result() throws Exception {
            return admissionResult().receipt().orderId();
        }

        Throwable failure() {
            return assertThrows(ExecutionException.class, this::result).getCause();
        }

        void assertCode(ResultCode expected) {
            assertEquals(expected.getCode(), ((BizException) failure()).getCode());
        }
    }

    private static final class LockGate {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch proceed = new CountDownLatch(1);

        AdmissionMapper.Inventory block(AdmissionMapper.Inventory inventory) throws InterruptedException {
            entered.countDown();
            assertTrue(proceed.await(10, TimeUnit.SECONDS));
            return inventory;
        }

        void awaitEntered() throws InterruptedException {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
        }

        void release() {
            proceed.countDown();
        }
    }

}
