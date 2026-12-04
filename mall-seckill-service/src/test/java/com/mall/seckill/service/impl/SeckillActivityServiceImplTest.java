package com.mall.seckill.service.impl;

import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;

import com.mall.common.cache.MultiLevelCache;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.common.exception.BizException;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.SkuSales;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.transaction.TransactionStatus;
import java.util.function.Consumer;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyList;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillActivityServiceImplTest {

    private static final SeckillAdmissionProperties DURABLE = new SeckillAdmissionProperties(Mode.SQL_DURABLE);

    private final AdmissionMapper admissions = mock(AdmissionMapper.class);
    private final SkuSales skus = mock(SkuSales.class);
    private final AdmissionInventory inventory = mock(AdmissionInventory.class);

    @Test
    void activeFirstPageIsSharedAndOlderActivitiesRemainReachable() {
        SeckillActivityMapper mapper = mock(SeckillActivityMapper.class);
        List<SeckillActivity> rows = java.util.stream.IntStream.rangeClosed(0, 50).mapToObj(index -> {
            var activity = new SeckillActivity();
            activity.setId(100L - index);
            return activity;
        }).toList();
        when(mapper.findPage(true, null, 51)).thenReturn(rows);
        when(mapper.findPage(true, 51L, 51)).thenReturn(List.of(rows.get(50)));
        var service = new SeckillActivityServiceImpl(mapper, mock(LuaScriptExecutor.class), mock(RedissonClient.class),
                mock(IdGenerator.class), mock(MultiLevelCache.class), mock(TransactionTemplate.class),
                admissions, inventory, skus, DURABLE, mock());
        var first = service.page(true, null);
        org.junit.jupiter.api.Assertions.assertEquals(50, first.records().size());
        org.junit.jupiter.api.Assertions.assertEquals(51L, first.nextCursor());
        org.junit.jupiter.api.Assertions.assertEquals(first, service.page(true, null));
        verify(mapper).findPage(true, null, 51);
        var last = service.page(true, first.nextCursor());
        org.junit.jupiter.api.Assertions.assertEquals(50L, last.records().get(0).getId());
        org.junit.jupiter.api.Assertions.assertNull(last.nextCursor());
        assertThrows(BizException.class, () -> service.page(false, -1L));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void draftOpensOnlyAfterItsDatabaseTransition(int changedRows) throws Exception {
        SeckillActivityMapper mapper = mock(SeckillActivityMapper.class);
        SeckillActivity draft = new SeckillActivity();
        draft.setStatus(0);
        draft.setSoldCount(0);
        draft.setTotalStock(17);
        draft.setStartTime(LocalDateTime.now().minusMinutes(1));
        draft.setEndTime(LocalDateTime.now().plusHours(1));
        when(mapper.findForPublish(7L)).thenReturn(draft);
        when(mapper.changeStatus(7L, 0, 1)).thenReturn(changedRows);
        RedissonClient redisson = mock(RedissonClient.class);
        RLock lock = mock(RLock.class);
        when(redisson.getLock(anyString())).thenReturn(lock);
        when(lock.tryLock(3, TimeUnit.SECONDS)).thenReturn(true);
        LuaScriptExecutor lua = mock(LuaScriptExecutor.class);
        when(lua.parse(anyList())).thenCallRealMethod();
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_PUBLISH), anyList(), any(Object[].class)))
                .thenReturn(List.of(1L, 16L));
        TransactionTemplate tx = mock(TransactionTemplate.class);
        doAnswer(inv -> {
            inv.<Consumer<TransactionStatus>>getArgument(0).accept(mock(TransactionStatus.class));
            return null;
        }).when(tx).executeWithoutResult(any());
        SeckillActivityServiceImpl service = new SeckillActivityServiceImpl(
                mapper, lua, redisson, mock(IdGenerator.class), mock(MultiLevelCache.class), tx, admissions, inventory, skus,
                DURABLE, mock());
        if (changedRows == 0) {
            assertThrows(BizException.class, () -> service.publish(7L));
            verify(inventory, never()).open(any(), any());
        } else {
            service.publish(7L);
            var publishing = org.mockito.Mockito.inOrder(mapper, lua, inventory);
            publishing.verify(lua).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_PUBLISH), anyList(),
                    eq("admissionPrepare"), eq(1), eq(17), anyLong());
            publishing.verify(mapper).changeStatus(7L, 0, 1);
            publishing.verify(inventory).open(eq(draft), any());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void publish_shouldBeIdempotentAndPreserveBucketsAndUsersWhenAlreadyActive() throws Exception {
        SeckillActivityMapper mapper = mock(SeckillActivityMapper.class);
        LuaScriptExecutor lua = mock(LuaScriptExecutor.class);
        when(lua.parse(anyList())).thenCallRealMethod();
        RedissonClient redisson = mock(RedissonClient.class);
        RLock lock = mock(RLock.class);
        when(redisson.getLock(anyString())).thenReturn(lock);
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        MultiLevelCache cache = mock(MultiLevelCache.class);
        TransactionTemplate txTemplate = mock(TransactionTemplate.class);
        doAnswer(inv -> {
            inv.<Consumer<TransactionStatus>>getArgument(0).accept(mock(TransactionStatus.class));
            return null;
        }).when(txTemplate).executeWithoutResult(any());

        SeckillActivity act = new SeckillActivity();
        act.setId(2001L);
        act.setTotalStock(100);
        act.setSoldCount(20);
        act.setStatus(1);
        act.setStartTime(LocalDateTime.now().minusHours(1));
        act.setEndTime(LocalDateTime.now().plusHours(2));
        when(mapper.findForPublish(2001L)).thenReturn(act);
        var current = new AdmissionMapper.Inventory(2001L, 80, 20, false);
        when(admissions.lock(2001L)).thenReturn(current).thenReturn(null);
        SeckillActivityServiceImpl service = new SeckillActivityServiceImpl(
                mapper, lua, redisson, mock(IdGenerator.class), cache, txTemplate, admissions, inventory, skus,
                DURABLE, mock());
        service.publish(2001L);
        verify(inventory).open(act, current);
        verify(mapper, never()).updateById(act);
        verify(lock).unlock();
        assertThrows(BizException.class, () -> service.publish(2001L));
        verify(admissions, never()).initialize(2001L, 100);
    }
}
