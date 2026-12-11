package com.mall.seckill.service;

import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;

import com.mall.common.R;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class LegacyAdmissionCutoverTest {
    private final AdmissionMapper rows = mock();
    private final SeckillActivityMapper activities = mock();
    private final AdmissionInventory inventory = mock();
    private final OrderFeignClient orders = mock();
    private final LuaScriptExecutor lua = mock();
    private final StringRedisTemplate redis = mock();
    private final HashOperations<String, String, String> hashes = mock();
    private final SetOperations<String, String> users = mock();
    private final Cursor<Map.Entry<String, String>> owners = mock();
    private final SkuSales skus = mock();
    private final PlatformTransactionManager manager = mock();
    private final AdmissionMapper.Inventory staged = new AdmissionMapper.Inventory(12, 2, 0, true);
    private final LegacyAdmissionCutover migration = new LegacyAdmissionCutover(rows, activities, inventory, orders,
            lua, redis, skus, new TransactionTemplate(manager));
    private final SeckillActivity campaign = new SeckillActivity();
    private final OrderQueryResult original = new OrderQueryResult();

    @BeforeEach
    void existingActivity() {
        when(manager.getTransaction(any())).thenAnswer(call -> new SimpleTransactionStatus());
        campaign.setId(12L);
        campaign.setStatus(1);
        campaign.setTotalStock(3);
        campaign.setSoldCount(1);
        campaign.setEndTime(LocalDateTime.now().plusHours(1));
        when(activities.findForPublish(12)).thenReturn(campaign);
        when(lua.execute(anyString(),anyList(),any(Object[].class))).thenReturn(List.of(1L,2L));
        when(lua.parse(anyList())).thenCallRealMethod();
        when(redis.<String, String>opsForHash()).thenReturn(hashes);
        when(hashes.scan(eq(RedisKey.seckillReservationOwners(12L)),any(ScanOptions.class))).thenReturn(owners);
        doAnswer(call -> {
            call.<Consumer<Map.Entry<String, String>>>getArgument(0).accept(Map.entry("52","order"));
            return null;
        }).when(owners).forEachRemaining(any());
        when(redis.opsForSet()).thenReturn(users);
        when(users.isMember(RedisKey.seckillUsers(12L),"52")).thenReturn(true);
        original.setOrderId("order");
        original.setUserId(52L);
        original.setStatus(1);
        when(orders.findByActivity(12L,52L,"order")).thenReturn(R.ok(original));
        when(orders.outstandingStockCountForCutover(12)).thenReturn(R.ok(1L));
        when(rows.active(12,52)).thenReturn("order");
        when(rows.activeCount(12)).thenReturn(1);
    }

    @Test
    void onlyIndependentlyConfirmedOwnerAndRemainingQuotaMoveToNewProtocol() {
        when(rows.lock(12)).thenReturn(null, staged);
        when(rows.cutoverPending(12)).thenReturn(true);
        migration.migrate(12);
        var sequence = inOrder(orders, rows, skus, inventory, manager);
        sequence.verify(orders).findByActivity(12L,52L,"order");
        sequence.verify(rows).importOwner("order",12,52);
        sequence.verify(orders).outstandingStockCountForCutover(12);
        sequence.verify(rows).initializeCutover(12,2);
        sequence.verify(skus).importLegacyAllocation(campaign);
        sequence.verify(manager).commit(any());
        sequence.verify(inventory).recover(12);
        sequence.verify(manager).commit(any());
        verify(rows, never()).finishCutover(12);
        verify(owners).close();
    }

    @Test
    void closedCampaignReturnsOnlyUnsoldQuotaAndCannotReopen() {
        campaign.setStatus(2);
        when(rows.lock(12)).thenReturn(null, staged);
        when(rows.cutoverPending(12)).thenReturn(true);
        migration.migrate(12);
        verify(rows).freeze(12);
        verify(skus).close(12,2);
        verify(rows).finishCutover(12);
        verifyNoInteractions(inventory);
    }

    @Test
    void wrongOwnerOrChangedRedisCensusPreventsOpeningTheNewLedger() {
        original.setUserId(53L);
        assertThrows(BizException.class, () -> migration.migrate(12));
        verify(rows, never()).importOwner("order",12,52);
        original.setUserId(52L);
        original.setStatus(-1);
        assertThrows(BizException.class, () -> migration.migrate(12));
        original.setStatus(0);
        when(lua.execute(anyString(),anyList(),any(Object[].class))).thenReturn(List.of(1L,2L)).thenReturn(List.of(0L,3L));
        assertThrows(BizException.class, () -> migration.migrate(12));
        verify(rows, never()).initializeCutover(12,2);
        verifyNoInteractions(inventory, skus);
    }

    @Test
    void missingShardOrderOrUndrainedRedisWorkBlocksMigration() {
        when(orders.outstandingStockCountForCutover(12)).thenReturn(R.ok(0L));
        assertThrows(BizException.class, () -> migration.migrate(12));
        when(lua.execute(anyString(),anyList(),any(Object[].class))).thenReturn(List.of(-2L,0L));
        assertThrows(BizException.class, () -> migration.migrate(12));
        verify(rows, never()).initializeCutover(12,2);
        verifyNoInteractions(inventory, skus);
    }

    @Test
    void repeatingCutoverSkipsLegacyDataAndDraftHasNoOwnersToTransfer() {
        when(rows.lock(12)).thenReturn(new AdmissionMapper.Inventory(12,2,4,false));
        migration.migrate(12);
        campaign.setStatus(0);
        assertThrows(BizException.class, () -> migration.migrate(12));
        verifyNoInteractions(lua, inventory, orders, skus);
    }

    @Test
    void failedFirstCommitCannotInstallADurableProjection() {
        doThrow(new IllegalStateException("commit unavailable")).when(manager).commit(any());
        assertThrows(IllegalStateException.class, () -> migration.migrate(12));
        verifyNoInteractions(inventory);
        verify(rows, never()).finishCutover(12);
    }

    @Test
    void retriesProjectionFromCommittedLedgerWithoutScanningLegacyRedisAgain() {
        when(rows.lock(12)).thenReturn(staged);
        when(rows.cutoverPending(12)).thenReturn(true);
        doThrow(new IllegalStateException("projection not confirmed")).doNothing().when(inventory).recover(12);
        assertThrows(IllegalStateException.class, () -> migration.migrate(12));
        verify(manager).rollback(any());
        verify(rows, never()).finishCutover(12);
        migration.migrate(12);
        verify(inventory,org.mockito.Mockito.times(2)).recover(12);
        verify(rows,never()).finishCutover(12);
        verifyNoInteractions(lua, orders, skus);
    }

    @Test
    void manualRecoveryBetweenTheTwoMigrationTransactionsCompletesOnlyOneReopen() {
        var pending = new AtomicBoolean(true);
        var manualCall = new AtomicBoolean(true);
        var tx = new TransactionTemplate(manager);
        var realInventory = new AdmissionInventory(rows,activities,lua,new com.fasterxml.jackson.databind.ObjectMapper(),
                tx,skus,mock(AdmissionBacklog.class),new AdmissionPathMetrics(new SimpleMeterRegistry()),
                new SeckillAdmissionProperties(Mode.SQL_DURABLE),mock(),mock(),mock());
        var retry = new LegacyAdmissionCutover(rows,activities,realInventory,orders,lua,redis,skus,tx);
        when(rows.lock(12)).thenReturn(staged);
        when(rows.cutoverPending(12)).thenAnswer(i -> pending.get());
        doAnswer(i -> { pending.set(false); return null; }).when(rows).reopen(12);
        doAnswer(i -> {
            if (manualCall.getAndSet(false)) {
                realInventory.recover(12);
            }
            return null;
        }).when(manager).commit(any());
        retry.migrate(12);
        retry.migrate(12);
        verify(rows).reopen(12);
        verify(rows,never()).finishCutover(12);
        verifyNoInteractions(orders, skus);
    }
}
