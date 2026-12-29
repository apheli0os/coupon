package com.mall.seckill.service.impl;

import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeException;
import com.alibaba.csp.sentinel.slots.block.flow.FlowException;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.ReleaseReason;
import com.mall.common.util.IdGenerator;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.feign.fallback.OrderFeignClientFallbackFactory;
import com.mall.seckill.service.SeckillActivityService;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.AdmissionInventory.AdmissionResult;
import com.mall.seckill.service.KafkaDurableAdmissionService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.RedisSystemException;

import java.math.BigDecimal;
import java.sql.SQLTimeoutException;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillServiceImplTest {

    private SeckillActivityService activityService;
    private SeckillReservationStore reservations;
    private AdmissionInventory admissions;
    private IdGenerator idGenerator;
    private OrderFeignClient orderFeignClient;
    private BusinessMetrics metrics;
    private SeckillServiceImpl seckillService;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        activityService = mock(SeckillActivityService.class);
        reservations = mock(SeckillReservationStore.class);
        admissions = mock(AdmissionInventory.class);
        idGenerator = mock(IdGenerator.class);
        orderFeignClient = mock(OrderFeignClient.class);
        metrics = mock(BusinessMetrics.class);
        seckillService = new SeckillServiceImpl(
                activityService, reservations, admissions,
                idGenerator, orderFeignClient, metrics, new SeckillAdmissionProperties(Mode.SQL_DURABLE),
                mock(), mock(), mock(), mock());
        UserContext.set(1001L);
    }

    @AfterEach
    void tearDown() {
        UserContext.clear();
    }

    @Test
    void failedWorkerLeaseStillAllowsSqlReplayWithACachedActivity() {
        when(activityService.getDetail(2001L)).thenReturn(activeActivity(2001L));
        var failure = new IllegalStateException("worker lease unavailable");
        when(idGenerator.nextIdStr()).thenThrow(failure);
        when(admissions.receipt(2001L, 1001L, "accepted")).thenReturn("original");
        when(admissions.archivedReceipt(2001L, 1001L, "archived")).thenReturn("legacy");
        assertEquals(new SeckillReceipt("original", SeckillReceipt.State.DURABLY_ACCEPTED),
                seckillService.purchase(2001L, "accepted"));
        assertEquals(new SeckillReceipt("legacy", SeckillReceipt.State.PROVISIONAL),
                seckillService.purchase(2001L, "archived"));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> seckillService.purchase(2001L, "new")));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> seckillService.purchase(2001L, null)));
        verify(admissions, org.mockito.Mockito.never()).accept(any(), any());
        verifyNoInteractions(reservations, metrics);
    }

    @Test
    void endedActivityReplaysSqlWithoutCheckingLegacyRedis() {
        when(activityService.getDetail(2001L)).thenReturn(endedActivity());
        when(admissions.receipt(2001L, 1001L, "key")).thenReturn("original");

        assertEquals(new SeckillReceipt("original", SeckillReceipt.State.DURABLY_ACCEPTED),
                seckillService.purchase(2001L, "key"));

        verify(admissions).receipt(2001L, 1001L, "key");
        verifyNoInteractions(reservations, idGenerator, metrics);
    }

    @Test
    void endedActivityReplaysLegacyRedisAfterASqlMiss() {
        when(activityService.getDetail(2001L)).thenReturn(endedActivity());
        when(reservations.findRequestReceipt(2001L, 1001L, "key")).thenReturn("legacy");

        assertEquals(new SeckillReceipt("legacy", SeckillReceipt.State.PROVISIONAL), seckillService.purchase(2001L, "key"));

        verify(admissions).receipt(2001L, 1001L, "key");
        verify(reservations).findRequestReceipt(2001L, 1001L, "key");
        verifyNoInteractions(idGenerator, metrics);
    }

    @ParameterizedTest
    @EnumSource(value = ResultCode.class, names = {"SECKILL_ENDED", "SECKILL_NOT_STARTED", "SECKILL_ACTIVITY_NOT_FOUND"})
    void unavailableActivityWithoutAReceiptKeepsItsAvailabilityReason(ResultCode unavailable) {
        var activity = activeActivity(2001L);
        if (unavailable == ResultCode.SECKILL_ENDED) {
            activity = endedActivity();
        } else if (unavailable == ResultCode.SECKILL_NOT_STARTED) {
            activity.setStartTime(LocalDateTime.now().plusMinutes(1));
        }
        when(activityService.getDetail(2001L))
                .thenReturn(unavailable == ResultCode.SECKILL_ACTIVITY_NOT_FOUND ? null : activity);

        assertEquals(unavailable.getCode(), assertThrows(BizException.class, () -> seckillService.purchase(2001L, "key")).getCode());

        verify(admissions).receipt(2001L, 1001L, "key");
        verify(reservations).findRequestReceipt(2001L, 1001L, "key");
        verifyNoInteractions(idGenerator, metrics);
    }

    @Test
    void purchasePropagatesASqlReceiptFailureAfterExactlyOneLookup() {
        when(activityService.getDetail(2001L)).thenReturn(endedActivity());
        var unavailable = new DataAccessResourceFailureException("SQL offline");
        when(admissions.receipt(2001L, 1001L, "key")).thenThrow(unavailable);
        assertSame(unavailable, assertThrows(DataAccessResourceFailureException.class,
                () -> seckillService.purchase(2001L, "key")));
        verify(admissions).receipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions);
        verify(activityService).getDetail(2001L);
        verifyNoInteractions(reservations, idGenerator, metrics);
    }

    @Test
    void activityRedisFailureRecoversOnlyFromSql() {
        var unavailable = new RedisConnectionFailureException("Redis offline");
        when(activityService.getDetail(2001L)).thenThrow(unavailable);
        when(admissions.receipt(2001L, 1001L, "key")).thenReturn("original");

        assertEquals(new SeckillReceipt("original", SeckillReceipt.State.DURABLY_ACCEPTED),
                seckillService.purchase(2001L, "key"));

        verify(admissions).receipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions);
        verifyNoInteractions(reservations, idGenerator, metrics);
    }

    @Test
    void activityRedisTimeoutRecoversTheDurableReceipt() {
        when(activityService.getDetail(2001L)).thenThrow(new QueryTimeoutException("Redis command timed out"));
        when(admissions.receipt(2001L, 1001L, "key")).thenReturn("original");

        assertEquals(new SeckillReceipt("original", SeckillReceipt.State.DURABLY_ACCEPTED),
                seckillService.purchase(2001L, "key"));

        verify(admissions).receipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions);
        verifyNoInteractions(reservations);
    }

    @Test
    void activitySqlTimeoutPropagatesAfterOneAttemptWithoutAnyReceiptLookup() {
        var timeout = new QueryTimeoutException("SQL query timed out", new SQLTimeoutException("MySQL timeout"));
        when(activityService.getDetail(2001L)).thenThrow(timeout);

        assertSame(timeout, assertThrows(QueryTimeoutException.class, () -> seckillService.purchase(2001L, "key")));

        verify(activityService).getDetail(2001L);
        verifyNoMoreInteractions(activityService);
        verifyNoInteractions(admissions, reservations, metrics);
    }

    @Test
    void activityRedisFailureWithoutAReceiptPropagatesTheOriginalFailure() {
        var unavailable = new RedisSystemException("Redis offline", new IllegalStateException());
        when(activityService.getDetail(2001L)).thenThrow(unavailable);

        assertSame(unavailable, assertThrows(RedisSystemException.class, () -> seckillService.purchase(2001L, "key")));
        assertSame(unavailable, assertThrows(RedisSystemException.class, () -> seckillService.purchase(2001L, null)));

        verify(admissions).receipt(2001L, 1001L, "key");
        verify(admissions).archivedReceipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions);
        verifyNoInteractions(reservations, idGenerator, metrics);
    }

    @Test
    void lookupPropagatesASqlReceiptFailureAfterExactlyOneLookup() {
        var unavailable = new DataAccessResourceFailureException("SQL offline");
        when(admissions.receipt(2001L, 1001L, "key")).thenThrow(unavailable);
        assertSame(unavailable, assertThrows(DataAccessResourceFailureException.class,
                () -> seckillService.lookupReceipt(2001L, "key")));
        verify(admissions).receipt(2001L, 1001L, "key");
        verify(reservations).findRequestReceipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions, reservations);
    }

    @Test
    void readOnlyLookupCanRecoverAnExistingProvisionalReceiptDuringSqlFailover() {
        when(admissions.receipt(2001L, 1001L, "key")).thenThrow(new DataAccessResourceFailureException("SQL offline"));
        when(reservations.findRequestReceipt(2001L, 1001L, "key")).thenReturn("legacy");
        assertEquals(new SeckillReceipt("legacy", SeckillReceipt.State.PROVISIONAL),
                seckillService.lookupReceipt(2001L, "key"));
        verify(admissions).receipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions);
    }

    @Test
    void aMissingSqlReceiptChecksLegacyRedisOnceAndReturnsNoReceipt() {
        assertNull(seckillService.lookupReceipt(2001L, "key"));
        verify(admissions).receipt(2001L, 1001L, "key");
        verify(admissions).archivedReceipt(2001L, 1001L, "key");
        verify(reservations).findRequestReceipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions, reservations);
    }

    @Test
    void archivedReceiptSurvivesLossOfTheRedisRequestKey() {
        when(admissions.archivedReceipt(2001L, 1001L, "key")).thenReturn("cancelled");
        assertEquals(new SeckillReceipt("cancelled", SeckillReceipt.State.PROVISIONAL),
                seckillService.lookupReceipt(2001L, "key"));
        verifyNoInteractions(reservations);
    }

    @Test
    void lookupReturnsDurableReceiptBeforeLegacyRedis() {
        when(admissions.receipt(2001L, 1001L, "key")).thenReturn("original");

        assertEquals(new SeckillReceipt("original", SeckillReceipt.State.DURABLY_ACCEPTED),
                seckillService.lookupReceipt(2001L, "key"));

        verify(admissions).receipt(2001L, 1001L, "key");
        verifyNoInteractions(reservations, activityService, idGenerator, metrics);
    }

    @Test
    void durableWriteFailurePropagatesAfterOneAttemptWithoutAnyReceiptLookup() {
        var unavailable = new DataAccessResourceFailureException("SQL offline during write");
        when(activityService.getDetail(2001L)).thenReturn(activeActivity(2001L));
        when(idGenerator.nextIdStr()).thenReturn("candidate");
        when(admissions.accept(any(), eq("key"))).thenThrow(unavailable);
        assertSame(unavailable, assertThrows(DataAccessResourceFailureException.class,
                () -> seckillService.purchase(2001L, "key")));
        verify(admissions).accept(any(), eq("key"));
        verifyNoMoreInteractions(admissions);
        verifyNoInteractions(reservations, metrics);
    }

    @ParameterizedTest
    @EnumSource(value = ResultCode.class, names = {"SECKILL_DUPLICATE", "SECKILL_SOLD_OUT", "SECKILL_SYSTEM_BUSY"})
    void batchRejectionRecordsTheOriginalFailureWithoutAnotherReceiptLookup(ResultCode rejection) {
        var failure = new BizException(rejection);
        when(activityService.getDetail(2001L)).thenReturn(activeActivity(2001L));
        when(admissions.accept(any(), eq("key"))).thenThrow(failure);

        assertSame(failure, assertThrows(BizException.class, () -> seckillService.purchase(2001L, "key")));

        verifyNoInteractions(reservations);
        if (rejection == ResultCode.SECKILL_SOLD_OUT) {
            verify(metrics).recordSoldOut();
        } else {
            verify(metrics).recordRejected();
        }
        verifyNoMoreInteractions(metrics);
    }

    @Test
    void rejectsAnInvalidRequestIdBeforeReservingStock() {
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class,
                () -> seckillService.seckill(2001L, " ")).getCode());
        verifyNoInteractions(reservations, admissions, activityService, idGenerator);
    }

    @Test
    void activeKeyedPurchaseGoesStraightToTheDurableBatchWithTheOriginalRequestIdentity() {
        when(activityService.getDetail(2001L)).thenReturn(activeActivity(2001L));
        when(idGenerator.nextIdStr()).thenReturn("candidate");
        when(admissions.accept(any(), eq("key")))
                .thenReturn(new AdmissionResult(new SeckillReceipt("accepted", SeckillReceipt.State.DURABLY_ACCEPTED), true));
        assertEquals(new SeckillReceipt("accepted", SeckillReceipt.State.DURABLY_ACCEPTED),
                seckillService.purchase(2001L, "key"));
        var message = ArgumentCaptor.forClass(SeckillOrderMessage.class);
        verify(admissions).accept(message.capture(), eq("key"));
        verifyNoMoreInteractions(admissions);
        verifyNoInteractions(reservations);
        verify(metrics).recordSuccess();
        verify(metrics).recordLatency(any());
        assertEquals("SKU-2026-001", message.getValue().getProductCode());
        assertEquals(SeckillOrderMessage.DURABLE_STOCK_BUCKET, message.getValue().getStockBucket());
        assertTrue(message.getValue().getDurableAdmission());
    }

    @ParameterizedTest
    @EnumSource(SeckillReceipt.State.class)
    void activeBatchReplayReturnsItsOriginalStateWithoutRecordingANewAcceptance(SeckillReceipt.State state) {
        var receipt = new SeckillReceipt("candidate", state);
        when(activityService.getDetail(2001L)).thenReturn(activeActivity(2001L));
        when(idGenerator.nextIdStr()).thenReturn("candidate");
        when(admissions.accept(any(), eq("key"))).thenReturn(new AdmissionResult(receipt, false));

        assertSame(receipt, seckillService.purchase(2001L, "key"));

        verify(admissions).accept(any(), eq("key"));
        verifyNoMoreInteractions(admissions);
        verifyNoInteractions(reservations, metrics);
    }

    @Test
    void onlyAnExactCommittedOrderMayReturnAPriceContext() {
        var key = java.util.HexFormat.of().formatHex(io.jsonwebtoken.Jwts.SIG.HS256.key().build().getEncoded());
        var context = new com.mall.common.pricing.OrderQuoteContext(key,
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        seckillService.setQuoteContext(context);
        var order = new OrderQueryResult();
        order.setOrderId("current");
        order.setUserId(1001L);
        order.setTotalAmount(java.math.BigDecimal.TEN);
        order.setProductCode("sku");
        order.setStatus(0);
        when(orderFeignClient.findByActivity(2001L, 1001L, "current")).thenReturn(R.ok(order));
        var result = seckillService.result(2001L, "current");
        assertEquals(java.math.BigDecimal.TEN, context.price(result.getQuoteContext(), 1001L, "current").amount());
        assertFalse(result.toString().contains(result.getQuoteContext()));
        order.setStatus(2);
        assertNull(seckillService.result(2001L, "current").getQuoteContext());
        order.setStatus(0);
        order.setUserId(null);
        assertNull(seckillService.result(2001L, "current").getQuoteContext());
        order.setUserId(1002L);
        assertThrows(BizException.class, () -> seckillService.result(2001L, "current"));
    }

    @Test
    void resultWaitsForTheAcceptedOrderEvenWhenAnOlderServerReturnsTheCancelledOrder() {
        OrderQueryResult previous = new OrderQueryResult();
        previous.setOrderId("previous");
        previous.setStatus(2);
        OrderQueryResult current = new OrderQueryResult();
        current.setOrderId("current");
        current.setStatus(0);
        when(orderFeignClient.findByActivity(2001L, 1001L, "current"))
                .thenReturn(R.ok(previous)).thenReturn(R.ok(null)).thenReturn(R.ok(current));

        assertNull(seckillService.result(2001L, "current").getOrderId());
        assertNull(seckillService.result(2001L, "current").getOrderId());
        assertEquals("current", seckillService.result(2001L, "current").getOrderId());
    }

    @Test
    void onlyReportsAReleaseForTheRequestedReceipt() {
        OrderQueryResult released = new OrderQueryResult();
        released.setReceiptOrderId("old");
        released.setReleaseReason(ReleaseReason.RESERVATION_EXPIRED);
        when(orderFeignClient.findByActivity(2001L, 1001L, "old")).thenReturn(R.ok(released));
        when(orderFeignClient.findByActivity(2001L, 1001L, "new")).thenReturn(R.ok(released));

        var result = seckillService.result(2001L, "old");
        assertNull(result.getOrderId());
        assertEquals("old", result.getReceiptOrderId());
        assertEquals(ReleaseReason.RESERVATION_EXPIRED, result.getReleaseReason());
        assertNull(seckillService.result(2001L, "new").getReleaseReason());
    }

    @Test
    void preparedOrderLookupCapturesTheOriginalBuyerBeforeDeferring() {
        OrderQueryResult committed = new OrderQueryResult();
        committed.setOrderId("current");
        committed.setUserId(1001L);
        committed.setStatus(0);
        when(orderFeignClient.findByActivity(2001L, 1001L, "current")).thenReturn(R.ok(committed));
        var query = seckillService.prepareResult(2001L, "current");
        UserContext.set(1002L);
        assertEquals("current", query.get().getOrderId());
        verify(orderFeignClient).findByActivity(2001L, 1001L, "current");
        committed.setUserId(1002L);
        assertThrows(BizException.class, query::get);
        assertThrows(BizException.class, () -> seckillService.prepareResult(2001L, " "));
        UserContext.clear();
        assertThrows(BizException.class, () -> seckillService.prepareResult(2001L, "current"));
    }

    @Test
    void resultWithoutReceiptKeepsTheActivityLookupAndReportsCancellation() {
        OrderQueryResult previous = new OrderQueryResult();
        previous.setOrderId("previous");
        previous.setStatus(2);
        when(orderFeignClient.findByActivity(2001L, 1001L, null)).thenReturn(R.ok(previous));

        var result = seckillService.result(2001L, null);
        assertEquals("previous", result.getOrderId());
        assertEquals("订单已取消", result.getMessage());
        assertNull(result.getStockRestored());
        previous.setStockRestored(0);
        assertEquals(0, seckillService.result(2001L, null).getStockRestored());
        previous.setStockRestored(1);
        assertEquals(1, seckillService.result(2001L, null).getStockRestored());
    }

    @Test
    void unavailableOrderServiceIsDistinguishableFromAnOrderThatIsNotYetVisible() {
        var unavailable = new OrderFeignClientFallbackFactory().create(new RuntimeException("timeout"));
        when(orderFeignClient.findByActivity(2001L, 1001L, "current"))
                .thenReturn(unavailable.findByActivity(2001L, 1001L, "current"));

        BizException error = assertThrows(BizException.class, () -> seckillService.result(2001L, "current"));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), error.getCode());
    }

    @Test
    void kafkaDurablePurchaseFallbacksUsePurchaseFlowWhileExternalLookupUsesLookupFlow() {
        var durableAdmission = mock(KafkaDurableAdmissionService.class);
        var durableService = new SeckillServiceImpl(
                activityService, reservations, admissions,
                idGenerator, orderFeignClient, metrics,
                new SeckillAdmissionProperties(Mode.REDIS_KAFKA_DURABLE),
                mock(), mock(), mock(), mock(), durableAdmission);
        SeckillReceipt expected = SeckillReceipt.kafkaDurableAccepted("ORD-1", 0, 5L, "1:1:1");
        when(durableAdmission.lookupReceiptForPurchase(2001L, 1001L, "k-redis")).thenReturn(expected);
        when(durableAdmission.lookupReceiptForPurchase(2001L, 1001L, "k-ended")).thenReturn(expected);
        when(durableAdmission.lookupReceiptForPurchase(2001L, 1001L, "k-id")).thenReturn(expected);
        when(durableAdmission.lookupReceipt(2001L, 1001L, "k-ext")).thenReturn(expected);

        when(activityService.getDetail(2001L)).thenThrow(new RedisConnectionFailureException("redis down"));
        assertSame(expected, durableService.purchase(2001L, "k-redis"));

        org.mockito.Mockito.doReturn(endedActivity()).when(activityService).getDetail(2001L);
        assertSame(expected, durableService.purchase(2001L, "k-ended"));

        org.mockito.Mockito.doReturn(activeActivity(2001L)).when(activityService).getDetail(2001L);
        when(idGenerator.nextIdStr()).thenThrow(new IllegalStateException("id unavailable"));
        assertSame(expected, durableService.purchase(2001L, "k-id"));

        assertSame(expected, durableService.lookupReceipt(2001L, "k-ext"));

        verify(durableAdmission).lookupReceiptForPurchase(2001L, 1001L, "k-redis");
        verify(durableAdmission).lookupReceiptForPurchase(2001L, 1001L, "k-ended");
        verify(durableAdmission).lookupReceiptForPurchase(2001L, 1001L, "k-id");
        verify(durableAdmission).lookupReceipt(2001L, 1001L, "k-ext");
        verifyNoMoreInteractions(durableAdmission);
    }

    @Test
    void sentinelBlockHandlersClassifyFlowGradesAndCountOnceEach() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        BusinessMetrics realMetrics = new BusinessMetrics(registry);
        SeckillServiceImpl meteredService = new SeckillServiceImpl(
                activityService, reservations, admissions,
                idGenerator, orderFeignClient, realMetrics, new SeckillAdmissionProperties(Mode.SQL_DURABLE),
                mock(), mock(), mock(), mock());

        FlowException qps = flowExceptionWithGrade(RuleConstant.FLOW_GRADE_QPS);
        FlowException concurrency = flowExceptionWithGrade(RuleConstant.FLOW_GRADE_THREAD);
        FlowException unknownGrade = flowExceptionWithGrade(99);
        FlowException missingRule = new FlowException("seckill");
        BlockException degrade = new DegradeException("seckill");

        assertTooManyRequests(() -> meteredService.seckillBlockHandler(2001L, qps));
        assertTooManyRequests(() -> meteredService.keyedSeckillBlockHandler(2001L, "req-1", concurrency));
        assertTooManyRequests(() -> meteredService.purchaseBlockHandler(2001L, "req-2", unknownGrade));
        assertTooManyRequests(() -> meteredService.seckillBlockHandler(2001L, missingRule));
        assertTooManyRequests(() -> meteredService.keyedSeckillBlockHandler(2001L, "req-3", degrade));
        assertTooManyRequests(() -> meteredService.purchaseBlockHandler(2001L, "req-4", null));

        assertEquals(6.0, registry.get("mall.seckill.rejected.total").counter().count());
        assertEquals(1.0, registry.get("mall.seckill.sentinel.rejections").tag("kind", "qps").counter().count());
        assertEquals(1.0, registry.get("mall.seckill.sentinel.rejections").tag("kind", "concurrency").counter().count());
        assertEquals(4.0, registry.get("mall.seckill.sentinel.rejections").tag("kind", "other").counter().count());
        verifyNoInteractions(activityService, reservations, admissions, idGenerator, orderFeignClient);
    }

    @Test
    void sentinelBlockHandlersDoNotDoubleCountWhenDelegatingOrInvokedDirectly() {
        FlowException qps = flowExceptionWithGrade(RuleConstant.FLOW_GRADE_QPS);

        assertTooManyRequests(() -> seckillService.seckillBlockHandler(2001L, qps));
        assertTooManyRequests(() -> seckillService.keyedSeckillBlockHandler(2001L, "req-1", qps));
        assertTooManyRequests(() -> seckillService.purchaseBlockHandler(2001L, "req-2", qps));

        verify(metrics, org.mockito.Mockito.times(3)).recordRejected();
        verify(metrics, org.mockito.Mockito.times(3)).recordSentinelRejected("qps");
        verifyNoMoreInteractions(metrics);
        verifyNoInteractions(activityService, reservations, admissions, idGenerator, orderFeignClient);
    }

    @Test
    void sentinelBlockHandlersPreserve429WhenMetricRecordingThrows() {
        FlowException concurrency = flowExceptionWithGrade(RuleConstant.FLOW_GRADE_THREAD);
        doThrow(new IllegalStateException("aggregate metric failed")).when(metrics).recordRejected();
        doThrow(new IllegalStateException("sentinel metric failed")).when(metrics).recordSentinelRejected("concurrency");

        assertTooManyRequests(() -> seckillService.seckillBlockHandler(2001L, concurrency));
        assertTooManyRequests(() -> seckillService.keyedSeckillBlockHandler(2001L, "req-1", concurrency));
        assertTooManyRequests(() -> seckillService.purchaseBlockHandler(2001L, "req-2", concurrency));

        verify(metrics, org.mockito.Mockito.times(3)).recordRejected();
        verify(metrics, org.mockito.Mockito.times(3)).recordSentinelRejected("concurrency");
        verifyNoMoreInteractions(metrics);
        verifyNoInteractions(activityService, reservations, admissions, idGenerator, orderFeignClient);
    }

    private static FlowException flowExceptionWithGrade(int grade) {
        FlowRule rule = new FlowRule("seckill");
        rule.setGrade(grade);
        return new FlowException("seckill", rule);
    }

    private static void assertTooManyRequests(org.junit.jupiter.api.function.Executable call) {
        BizException error = assertThrows(BizException.class, call);
        assertEquals(ResultCode.TOO_MANY_REQUESTS.getCode(), error.getCode());
    }

    private SeckillActivity endedActivity() {
        var activity = activeActivity(2001L);
        activity.setEndTime(LocalDateTime.now().minusMinutes(1));
        return activity;
    }

    private SeckillActivity activeActivity(long id) {
        SeckillActivity a = new SeckillActivity();
        a.setId(id);
        a.setProductCode("SKU-2026-001");
        a.setProductName("iPhone");
        a.setSeckillPrice(new BigDecimal("5999.00"));
        a.setStartTime(LocalDateTime.now().minusHours(1));
        a.setEndTime(LocalDateTime.now().plusHours(1));
        return a;
    }
}
