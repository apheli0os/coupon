package com.mall.coupon.service;

import com.mall.common.ResultCode;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.CouponTemplateAuditLog;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.vo.CouponStockReceipt;
import com.mall.coupon.domain.vo.CouponStockReceipt.State;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper.Operation;
import com.mall.coupon.mapper.CouponStockOperationMapper.Work;
import com.mall.coupon.mapper.CouponTemplateAuditLogMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponStockOperationsTest {
    private static final long TEMPLATE = 701;
    private static final long USER = 45;
    private static final String KEY = "key-711";
    private static final String SCRIPT = LuaScriptExecutor.SCRIPT_COUPON_STOCK_INCR_IF_PRESENT;
    private final CouponStockOperationMapper operations = mock();
    private final CouponIssueMapper issuance = mock();
    private final CouponTemplateMapper templates = mock();
    private final CouponTemplateAuditLogMapper audits = mock();
    private final CouponMerchantAccess access = mock();
    private final IdGenerator ids = mock();
    private final RedissonClient redisson = mock();
    private final RLock lock = mock();
    private final PlatformTransactionManager manager = mock();
    private final LuaScriptExecutor scripts = mock();
    private final MultiLevelCache cache = mock();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final CouponStockOperations service = new CouponStockOperations(operations, issuance, templates, audits, access, ids, redisson,
            new TransactionTemplate(manager), scripts, cache, metrics);
    private final CouponTemplate template = new CouponTemplate();
    private final SimpleTransactionStatus registration = new SimpleTransactionStatus();
    private final AtomicReference<Operation> inserted = new AtomicReference<>();

    @BeforeEach
    void setUp() throws InterruptedException {
        UserContext.set(USER, CommonConstant.ROLE_ADMIN);
        when(access.issuerForManagement()).thenReturn(null);
        when(redisson.getLock(RedisKey.couponTemplateLock(TEMPLATE))).thenReturn(lock);
        when(lock.tryLock(anyLong(), eq(TimeUnit.SECONDS))).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        when(manager.getTransaction(any())).thenReturn(registration).thenAnswer(call -> new SimpleTransactionStatus());
        template.setId(TEMPLATE);
        template.setEndTime(LocalDateTime.now().plusHours(1));
        template.setTotal(100);
        template.setReceived(13);
        template.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        when(templates.findForPublish(TEMPLATE)).thenReturn(template);
        when(templates.increaseTotal(eq(TEMPLATE), anyInt())).thenAnswer(call -> {
            template.setTotal(template.getTotal() + call.<Integer>getArgument(1));
            return 1;
        });
        when(ids.nextId()).thenReturn(812L);
        when(operations.lastTotal(TEMPLATE)).thenReturn(100);
        when(operations.insert(any(), anyString())).thenAnswer(call -> {
            inserted.set(call.getArgument(0));
            return 1;
        });
        when(operations.applied(anyString())).thenReturn(1);
        when(audits.insert(any(CouponTemplateAuditLog.class))).thenReturn(1);
        when(scripts.execute(eq(SCRIPT), anyList(), any(Object[].class))).thenReturn(List.of(1L, 94L));
    }

    @AfterEach
    void tearDown() {
        metrics.close();
        UserContext.clear();
    }

    @Test
    void defaultIncreaseDoesNotRequireTheBucketTable() {
        var buckets = mock(com.mall.coupon.service.impl.CouponTemplateBuckets.class);
        service.attachTemplateBuckets(buckets);
        service.increase(TEMPLATE, 7, KEY);
        verify(buckets).enabled();
        verify(buckets, org.mockito.Mockito.never()).distributeIncrease(TEMPLATE, 7);
    }

    @Test
    void registrationAuditAndCommitPrecedeTheOnlyStockChange() throws InterruptedException {
        var receipt = service.increase(TEMPLATE, 7, KEY);
        var op = inserted.get();
        assertEquals(new CouponStockReceipt(op.operationId(), 107, State.APPLIED), receipt);
        assertEquals(new Operation(op.operationId(), TEMPLATE, USER, "ADMIN", null, 7, 100, 107, State.PENDING), op);
        var capture = ArgumentCaptor.forClass(CouponTemplateAuditLog.class);
        var order = inOrder(lock, templates, operations, audits, manager, scripts, cache);
        order.verify(lock).tryLock(3, TimeUnit.SECONDS);
        order.verify(templates).findForPublish(TEMPLATE);
        order.verify(templates).increaseTotal(TEMPLATE, 7);
        order.verify(operations).insert(op, KEY);
        order.verify(audits).insert(capture.capture());
        order.verify(manager).commit(registration);
        order.verify(scripts).execute(eq(SCRIPT), anyList(), eq("apply"), eq(100), eq(107), eq(107), eq(13), eq(1), anyLong());
        order.verify(cache).invalidate(RedisKey.couponTemplateCache(TEMPLATE));
        order.verify(operations).applied(op.operationId());
        order.verify(lock).unlock();
        assertEquals(USER, capture.getValue().getOperatorId());
        assertEquals("INCREASE_STOCK", capture.getValue().getAction());
        assertEquals("delta=7,total=107,operationId=" + op.operationId(), capture.getValue().getDetail());
        assertEquals(1, attempts("applied"));
    }

    @Test
    void pendingIssuanceAlsoCountsAgainstTheMaximumProjectedStock() {
        when(issuance.pending(TEMPLATE)).thenReturn(4L);
        assertEquals(State.APPLIED, service.increase(TEMPLATE, 7, KEY).state());
        verify(scripts).execute(eq(SCRIPT), anyList(), eq("apply"), eq(100), eq(107), eq(107), eq(17), eq(1), anyLong());
    }

    @Test
    void aLegacyTemplateBindsOnlyItsOldTotalBeforeCommit() {
        when(operations.lastTotal(TEMPLATE)).thenReturn(null);
        assertEquals(State.APPLIED, service.increase(TEMPLATE, 7, KEY).state());
        var order = inOrder(scripts, manager);
        order.verify(scripts).execute(eq(SCRIPT), anyList(), eq("bind"), eq(100), eq(107), eq(100), eq(13), eq(1), anyLong());
        order.verify(manager).commit(registration);
        order.verify(scripts).execute(eq(SCRIPT), anyList(), eq("apply"), eq(100), eq(107), eq(107), eq(13), eq(1), anyLong());
    }

    @Test
    void unconfirmedBaselineRollsBackAndLeavesTheKeyAvailableForRetry() {
        when(operations.lastTotal(TEMPLATE)).thenReturn(null);
        when(scripts.execute(eq(SCRIPT), anyList(), any(Object[].class)))
                .thenThrow(new RedisConnectionFailureException("bind unavailable"))
                .thenReturn(List.of(1L, 87L)).thenReturn(List.of(1L, 94L));
        assertThrows(RedisConnectionFailureException.class, () -> service.increase(TEMPLATE, 7, KEY));
        verify(manager).rollback(registration);
        verify(templates, never()).increaseTotal(TEMPLATE, 7);
        verify(operations, never()).insert(any(), anyString());
        verifyNoInteractions(audits, cache);
        assertEquals(State.APPLIED, service.increase(TEMPLATE, 7, KEY).state());
        assertEquals(107, template.getTotal());
    }

    @Test
    void stopsOnAuditOrRegistrationFailureAndNeverProjectsUncommittedStock() {
        when(audits.insert(any(CouponTemplateAuditLog.class))).thenReturn(0);
        assertThrows(IllegalStateException.class, () -> service.increase(TEMPLATE, 7, KEY));
        verify(manager).rollback(registration);
        verify(operations, never()).applied(anyString());
        verifyNoInteractions(scripts, cache);
        verify(lock).unlock();
    }

    @Test
    void aLostCommitReplyNeedsAnIndependentReadBeforeProjection() {
        var failure = new TransactionSystemException("commit reply unavailable");
        doThrow(failure).when(manager).commit(registration);
        when(operations.byRequest(TEMPLATE, KEY)).thenReturn(null).thenReturn(null).thenAnswer(call -> inserted.get());
        var receipt = service.increase(TEMPLATE, 7, KEY);
        assertEquals(State.APPLIED, receipt.state());
        assertEquals(inserted.get().operationId(), receipt.operationId());
        verify(templates).increaseTotal(TEMPLATE, 7);
        verify(operations, times(3)).byRequest(TEMPLATE, KEY);
    }

    @Test
    void unconfirmedCommitDoesNotSendAnIncrement() {
        var failure = new TransactionSystemException("commit failed");
        doThrow(failure).when(manager).commit(registration);
        assertSame(failure, assertThrows(TransactionSystemException.class, () -> service.increase(TEMPLATE, 7, KEY)));
        verifyNoInteractions(scripts, cache);
        verify(operations, never()).applied(anyString());
    }

    @Test
    void replayKeepsItsSnapshotAcrossLaterGrantsAndExpirationEvenWithoutRedis() {
        template.setTotal(652);
        template.setStatus(CouponEnums.TEMPLATE_ENDED);
        var op = recorded(State.APPLIED);
        when(operations.byRequest(TEMPLATE, KEY)).thenReturn(op);
        assertEquals(op.receipt(), service.increase(TEMPLATE, 7, KEY));
        assertEquals(1, attempts("replay"));
        assertEquals(409, assertThrows(BizException.class, () -> service.increase(TEMPLATE, 8, KEY)).getCode());
        UserContext.set(46L, CommonConstant.ROLE_ADMIN);
        assertEquals(409, assertThrows(BizException.class, () -> service.increase(TEMPLATE, 7, KEY)).getCode());
        UserContext.set(USER, CommonConstant.ROLE_MERCHANT, "revision");
        when(access.issuerForManagement()).thenReturn(20L);
        assertEquals(409, assertThrows(BizException.class, () -> service.increase(TEMPLATE, 7, KEY)).getCode());
        assertEquals(3, attempts("conflict"));
        verifyNoInteractions(templates, redisson, scripts, manager, cache, audits, ids);
    }

    @Test
    void currentMerchantAuthorizationPrecedesTheReceiptLookup() {
        UserContext.set(USER, CommonConstant.ROLE_MERCHANT, "old-binding");
        when(access.issuerForManagement()).thenReturn(97L);
        var denied = new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
        doThrow(denied).when(access).requireManagement(TEMPLATE);
        assertSame(denied, assertThrows(BizException.class, () -> service.increase(TEMPLATE, 7, KEY)));
        verifyNoInteractions(operations, templates, redisson, ids);
    }

    @Test
    void changedMerchantWhileWaitingFailsBeforeRegistration() {
        UserContext.set(USER, CommonConstant.ROLE_MERCHANT, "new-binding");
        when(access.issuerForManagement()).thenReturn(97L);
        template.setMerchantId(91L);
        assertEquals(ResultCode.COUPON_TEMPLATE_NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.increase(TEMPLATE, 7, KEY)).getCode());
        verify(templates, never()).increaseTotal(anyLong(), anyInt());
        verifyNoInteractions(scripts, audits);
    }

    @Test
    void losingTheFirstLookupRaceReplaysUnderTheTemplateLock() {
        var op = recorded(State.PENDING);
        when(operations.byRequest(TEMPLATE, KEY)).thenReturn(null, op);
        assertEquals(op.receipt(), service.increase(TEMPLATE, 7, KEY));
        verify(templates, never()).increaseTotal(anyLong(), anyInt());
        verify(operations, never()).insert(any(), anyString());
        verifyNoInteractions(scripts, cache, audits);
    }

    @Test
    void aBusyLockAllowsAJustCommittedRequestToReplay() throws InterruptedException {
        var op = recorded(State.PENDING);
        when(operations.byRequest(TEMPLATE, KEY)).thenReturn(null, op);
        when(lock.tryLock(3, TimeUnit.SECONDS)).thenReturn(false);
        assertEquals(op.receipt(), service.increase(TEMPLATE, 7, KEY));
        assertEquals(ResultCode.LOCK_ACQUIRE_FAILED.getCode(),
                assertThrows(BizException.class, () -> service.increase(TEMPLATE, 7, "missing")).getCode());
        verify(lock, never()).unlock();
        verifyNoInteractions(templates, scripts, manager);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "invalid key", "a,b", "!reserved", "12345678901234567890123456789012345678901234567890123456789012345"})
    void rejectsUnstableKeysBeforeLookingUpAnOperation(String invalid) {
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.increase(TEMPLATE, 7, invalid)).getCode());
        verifyNoInteractions(operations, redisson);
    }

    @Test
    void integerOverflowDoesNotApplyEitherSide() {
        template.setTotal(Integer.MAX_VALUE - 1);
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.increase(TEMPLATE, 2, KEY)).getCode());
        verify(templates, never()).increaseTotal(anyLong(), anyInt());
        verifyNoInteractions(scripts, audits);
    }

    @Test
    void redisTimeoutLeavesAnUnchangedPendingReceiptAndRecoveryOnlyProjects() {
        when(scripts.execute(eq(SCRIPT), anyList(), any(Object[].class)))
                .thenThrow(new RedisConnectionFailureException("lost reply")).thenReturn(List.of(1L, 92L));
        var pending = service.increase(TEMPLATE, 7, KEY);
        assertEquals(State.PENDING, pending.state());
        var op = inserted.get();
        when(operations.byRequest(TEMPLATE, KEY)).thenReturn(op);
        assertEquals(pending, service.increase(TEMPLATE, 7, KEY));
        verify(operations, never()).applied(anyString());
        when(operations.byId(op.operationId())).thenReturn(op);
        service.recover(new Work(op.operationId(), TEMPLATE));
        verify(operations).applied(op.operationId());
        verify(templates).increaseTotal(TEMPLATE, 7);
        verify(audits).insert(any(CouponTemplateAuditLog.class));
        assertEquals(1, attempts("error"));
        assertEquals(1, attempts("applied"));
    }

    @Test
    void aLateUnlockFailureCannotTurnCommittedStockIntoAnHttpFailure() {
        doThrow(new IllegalStateException("Redis unavailable")).when(lock).unlock();
        assertEquals(State.APPLIED, service.increase(TEMPLATE, 7, KEY).state());
        assertEquals(inserted.get().operationId(), UUID.fromString(inserted.get().operationId()).toString());
    }

    @Test
    void cacheOrAcknowledgementFailureKeepsTheSameOperationRetryable() {
        doThrow(new IllegalStateException("cache unavailable")).doNothing().when(cache).invalidate(anyString());
        var pending = service.increase(TEMPLATE, 7, KEY);
        assertEquals(State.PENDING, pending.state());
        var work = new Work(pending.operationId(), TEMPLATE);
        when(operations.byId(work.operationId())).thenReturn(inserted.get());
        when(operations.applied(work.operationId())).thenThrow(new IllegalStateException("write unavailable")).thenReturn(1);
        service.recover(work);
        service.recover(work);
        assertEquals(2, attempts("error"));
        assertEquals(1, attempts("applied"));
        verify(templates).increaseTotal(TEMPLATE, 7);
        verify(operations, times(2)).applied(work.operationId());
    }

    @Test
    void aMissingPredecessorWaitsWhilePendingAndIsCheckedAgainAfterwards() {
        var op = recorded(State.PENDING);
        var work = new Work(op.operationId(), TEMPLATE);
        when(operations.byId(op.operationId())).thenReturn(op);
        template.setTotal(107);
        when(scripts.execute(eq(SCRIPT), anyList(), any(Object[].class))).thenReturn(List.of(-2L, 80L));
        when(operations.pendingAt(TEMPLATE, 100)).thenReturn(1, 0);
        service.recover(work);
        service.recover(work);
        verify(scripts).execute(eq(SCRIPT), anyList(), eq("verify"), eq(100), eq(107), eq(107), eq(13), eq(1), anyLong());
        verify(operations, never()).applied(anyString());
        assertEquals(2, attempts("deferred"));
    }

    @Test
    void recoveryOfClosedTemplatesDoesNotReopenRedisOrIncrementSql() {
        template.setTotal(107);
        template.setStatus(CouponEnums.TEMPLATE_ENDED);
        when(operations.byId("original")).thenReturn(recorded(State.PENDING), recorded(State.APPLIED));
        var item = new Work("original", TEMPLATE);
        service.recover(item);
        service.recover(item);
        verifyNoInteractions(scripts, audits);
        verify(operations).applied("original");
        verify(templates, never()).increaseTotal(anyLong(), anyInt());
    }

    private Operation recorded(State state) {
        return new Operation("original", TEMPLATE, USER, "ADMIN", null, 7, 100, 107, state);
    }

    private double attempts(String outcome) {
        return metrics.get("mall.coupon.stock.increase.attempts").tag("outcome", outcome).counter().count();
    }
}
