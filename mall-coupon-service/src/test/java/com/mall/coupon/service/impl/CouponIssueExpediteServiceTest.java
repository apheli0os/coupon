package com.mall.coupon.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.message.OrderQueryResult;
import com.mall.coupon.controller.CouponController;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponIssueMapper.ExpediteState;
import com.mall.coupon.mapper.CouponIssueMapper.ReceiptStatus;
import com.mall.coupon.mapper.CouponIssueMapper.TemplateSummary;
import com.mall.coupon.service.CouponService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig;
import io.micrometer.core.instrument.distribution.pause.PauseDetector;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;

import java.lang.reflect.Constructor;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class CouponIssueExpediteServiceTest {
    private static final long TEMPLATE_ID = 44L;
    private static final long BUYER_ID = 31L;
    private static final long CLAIM_ID = 1_820_000_000_000_000_123L;
    private static final long MERCHANT_ID = 77L;
    private static final String KEY = "req-key-1";
    private static final String OTHER_KEY = "req-key-2";
    private static final String ORDER_ID = "ORD20261220001";
    private static final String OTHER_ORDER_ID = "ORD20261220002";

    private final CouponIssueMapper issues = mock();
    private final CouponIssueSnapshot snapshots = mock();
    private final CouponIssueDelivery delivery = mock();
    private final OrderFeignClient orderFeignClient = mock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private CouponIssueExpediteService service;

    @BeforeEach
    void setUp() {
        UserContext.set(BUYER_ID);
        service = newService(true, 2, 8, 1500L, 8);
    }

    @Test
    void redisExpediteKeepsUnknownAndExpiredDistinctAndValidatesTheOrderOnlyForLiveGrants() {
        var wallet = mock(RedisCouponWallet.class);
        var template = new CouponTemplate();
        when(wallet.selected(TEMPLATE_ID)).thenReturn(template);
        when(wallet.expedite(org.mockito.ArgumentMatchers.eq(template), org.mockito.ArgumentMatchers.eq(BUYER_ID),
                org.mockito.ArgumentMatchers.eq(KEY), org.mockito.ArgumentMatchers.eq(true), any()))
                .thenReturn(CouponClaimReceipt.unknown(), CouponClaimReceipt.expiredUndelivered(CLAIM_ID))
                .thenAnswer(call -> {
                    java.util.function.Consumer<CouponClaimMessage> validate = call.getArgument(4);
                    validate.accept(validSnapshot());
                    return CouponClaimReceipt.of(CLAIM_ID, true);
                });
        service.configureRedisWallet(wallet);
        assertEquals(CouponClaimReceipt.unknown(), service.expediteIfPendingAsync(TEMPLATE_ID, KEY, ORDER_ID).join());
        assertEquals(CouponClaimReceipt.expiredUndelivered(CLAIM_ID), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        verify(orderFeignClient, never()).getOrder(anyString(), anyLong());
        when(orderFeignClient.getOrder(ORDER_ID, BUYER_ID))
                .thenReturn(R.ok(order(ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, BigDecimal.valueOf(100), "SKU-1")));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        verify(orderFeignClient).getOrder(ORDER_ID, BUYER_ID);
        verify(issues, never()).expediteState(anyLong(), anyLong(), anyString());
    }

    @AfterEach
    void tearDown() {
        UserContext.clear();
        if (service != null) {
            service.close();
        }
        registry.close();
    }

    private CouponIssueExpediteService newService(
            boolean enabled, int concurrency, int queueCapacity, long timeoutMs, int entryMaxConcurrency) {
        return new CouponIssueExpediteService(
                issues, snapshots, delivery, orderFeignClient, registry,
                enabled, concurrency, queueCapacity, timeoutMs, entryMaxConcurrency);
    }

    private CouponIssueExpediteService newService(
            boolean enabled, int concurrency, int queueCapacity, long timeoutMs,
            int entryMaxConcurrency, long deliveryWaitMs) {
        return new CouponIssueExpediteService(
                issues, snapshots, delivery, orderFeignClient, registry,
                enabled, concurrency, queueCapacity, timeoutMs, entryMaxConcurrency, deliveryWaitMs);
    }

    private ExpediteState state(boolean delivered, boolean quarantined, boolean recoveryLeased,
                                boolean clockDeferred, int attempts) {
        return new ExpediteState(CLAIM_ID, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, KEY, 1L, "{}",
                "trace-1", attempts, delivered, quarantined, recoveryLeased, clockDeferred);
    }

    private CouponClaimMessage snapshot(Long id, Long templateId, Long userId, Long merchantId,
                                        Integer type, LocalDateTime createTime, Integer status,
                                        LocalDateTime expireTime, BigDecimal threshold,
                                        Integer target, String productCode) {
        var message = new CouponClaimMessage();
        message.setId(id);
        message.setTemplateId(templateId);
        message.setUserId(userId);
        message.setMerchantId(merchantId);
        message.setCouponName("test-coupon");
        message.setType(type);
        message.setDiscountValue(new BigDecimal("10.00"));
        message.setThreshold(threshold);
        message.setTarget(target);
        message.setProductCode(productCode);
        message.setStatus(status);
        message.setCreateTime(createTime);
        message.setExpireTime(expireTime);
        return message;
    }

    private CouponClaimMessage validSnapshot() {
        return snapshot(CLAIM_ID, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, CouponEnums.TYPE_FIXED,
                LocalDateTime.now().minusMinutes(1), CouponEnums.COUPON_UNUSED,
                LocalDateTime.now().plusHours(1), new BigDecimal("50.00"),
                CouponEnums.TARGET_PRODUCT, "SKU-1");
    }

    private OrderQueryResult order(String orderId, long userId, int status, Long couponId, Long merchantId,
                                   BigDecimal totalAmount, String productCode) {
        var order = new OrderQueryResult();
        order.setOrderId(orderId);
        order.setUserId(userId);
        order.setStatus(status);
        order.setCouponId(couponId);
        order.setMerchantId(merchantId);
        order.setTotalAmount(totalAmount);
        order.setProductCode(productCode);
        return order;
    }

    private void stubValidPrerequisites(ExpediteState current) {
        stubValidPrerequisites(current, ORDER_ID);
    }

    private void stubValidPrerequisites(ExpediteState current, String orderId) {
        when(issues.templateSummary(TEMPLATE_ID)).thenReturn(new TemplateSummary(TEMPLATE_ID, MERCHANT_ID));
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(current);
        when(snapshots.decode(current.issue())).thenReturn(validSnapshot());
        when(orderFeignClient.getOrder(orderId, BUYER_ID)).thenReturn(R.ok(order(
                orderId, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")));
    }

    private double counter(String outcome) {
        return registry.get(CouponIssueExpediteService.OPERATIONS_METRIC).tag("outcome", outcome).counter().count();
    }

    private double reserveGauge(String name) {
        return registry.get(CouponIssueExpediteService.RESERVE_METRIC + "." + name).gauge().value();
    }

    private void reserveSingleWorker(long waitMs) {
        service.close();
        registry.clear();
        service = newService(true, 1, 1, 5000L, 8, waitMs);
        service.setReserveBeforeValidation(true);
        service.setPreferPendingOnFullQueue(true);
        assertEquals(1, reserveGauge("enabled"));
        assertEquals(1, reserveGauge("capacity"));
    }

    private ExpediteState stubOtherPending() {
        var other = new ExpediteState(CLAIM_ID + 1, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, OTHER_KEY, 1L, "{}",
                "trace-2", 0, false, false, false, false);
        var message = validSnapshot();
        message.setId(other.claimId());
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, OTHER_KEY)).thenReturn(other);
        when(snapshots.decode(other.issue())).thenReturn(message);
        when(orderFeignClient.getOrder(OTHER_ORDER_ID, BUYER_ID)).thenReturn(R.ok(order(
                OTHER_ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")));
        return other;
    }

    private double rejectionCounter(String reason) {
        return registry.get(CouponIssueExpediteService.REJECTIONS_METRIC).tag("reason", reason).counter().count();
    }

    private long timerCount(String phase) {
        return registry.get(CouponIssueExpediteService.DURATION_METRIC).tag("phase", phase).timer().count();
    }

    private void awaitTimerCount(String phase, long expected) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (timerCount(phase) < expected && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
        assertEquals(expected, timerCount(phase));
    }

    @Test
    void reservationIsOptInAndNeverChangesStrictOrAlreadyDeliveredRequests() throws Exception {
        var setter = CouponIssueExpediteService.class.getDeclaredMethod("setReserveBeforeValidation", boolean.class);
        assertEquals("${mall.coupon.issue.expedite.reserve-before-validation:false}", setter.getAnnotation(Value.class).value());
        assertEquals(0, reserveGauge("enabled"));
        assertEquals(2, reserveGauge("capacity"));
        var pending = state(false, false, false, false, 0);
        stubValidPrerequisites(pending);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(pending.issue())).thenReturn(true);
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID));
        service.setReserveBeforeValidation(true);
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(state(true, false, false, false, 0));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID));
        verify(orderFeignClient, times(2)).getOrder(ORDER_ID, BUYER_ID);
        verify(delivery, times(2)).expediteLeased(pending.issue());
        assertEquals(0, counter("reserve_attempt"));
        assertEquals(0, counter("reserve_started"));
        assertEquals(0, reserveGauge("held"));
    }

    @Test
    void busyValidationReturnsOnlyAVerifiedPendingReceiptWithoutStartingAnotherOrderRead() throws Exception {
        reserveSingleWorker(5000);
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        var other = stubOtherPending();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(orderFeignClient.getOrder(ORDER_ID, BUYER_ID)).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return R.ok(order(ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1"));
        });
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenReturn(true);
        var pool = Executors.newSingleThreadExecutor();
        try {
            var first = pool.submit(() -> runAsBuyer(() -> service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(1, reserveGauge("held"));
            assertEquals(0, service.inFlightCount());
            when(issues.expediteState(TEMPLATE_ID, BUYER_ID, "wrong")).thenReturn(other);
            assertEquals(ResultCode.COUPON_NOT_OWNED.getCode(),
                    assertThrows(BizException.class, () -> service.expediteIfPending(TEMPLATE_ID, "wrong", OTHER_ORDER_ID)).getCode());
            assertEquals(CouponClaimReceipt.of(other.claimId(), false), service.expediteIfPending(TEMPLATE_ID, OTHER_KEY, OTHER_ORDER_ID));
            verify(snapshots).decode(other.issue());
            assertEquals(0, counter("queue_pending"));
            assertEquals(0, counter("rejected"));
            assertEquals(1, counter("reserve_pending"));
            assertEquals(0, counter("reserve_started"));
            when(snapshots.decode(other.issue())).thenReturn(validSnapshot());
            assertEquals(ResultCode.SYSTEM_ERROR.getCode(),
                    assertThrows(BizException.class, () -> service.expediteIfPending(TEMPLATE_ID, OTHER_KEY, OTHER_ORDER_ID)).getCode());
            assertEquals(2, counter("reserve_attempt"));
            verify(orderFeignClient, never()).getOrder(OTHER_ORDER_ID, BUYER_ID);
            verify(issues, never()).leaseForExpedite(anyLong(), anyLong(), anyString(), anyLong(), anyInt());
            release.countDown();
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), first.get(5, TimeUnit.SECONDS));
            assertEquals(1, counter("reserve_started"));
            assertEquals(1, counter("reserve_released"));
            assertEquals(0, reserveGauge("held"));
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void rejectionAndFailuresBeforeOrDuringExecutionReturnExactlyOneReservation() {
        reserveSingleWorker(5000);
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        when(orderFeignClient.getOrder(ORDER_ID, BUYER_ID))
                .thenThrow(new DataAccessResourceFailureException("unavailable"))
                .thenReturn(R.ok(order(ORDER_ID, BUYER_ID + 1, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")))
                .thenReturn(R.ok(order(ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")));
        for (var code : List.of(ResultCode.SYSTEM_ERROR, ResultCode.NOT_FOUND)) {
            assertEquals(code.getCode(), assertThrows(BizException.class, () -> service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID)).getCode());
            assertEquals(0, reserveGauge("held"));
        }
        verify(issues, never()).leaseForExpedite(anyLong(), anyLong(), anyString(), anyLong(), anyInt());
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenThrow(new DataAccessResourceFailureException("uncertain"));
        when(issues.receiptStatus(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(new ReceiptStatus(CLAIM_ID, false));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID));
        verify(issues).releaseExpediteLease(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0, 2);
        service.close();
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID));
        assertEquals(1, rejectionCounter("worker_queue"));
        assertEquals(4, counter("reserve_attempt"));
        assertEquals(4, counter("reserve_released"));
        assertEquals(1, counter("reserve_started"));
        assertEquals(0, counter("reserve_pending"));
        assertEquals(0, reserveGauge("held"));
        assertEquals(0, service.inFlightCount());
        assertEquals(0, service.entryInFlightCount());
    }

    @Test
    void racingValidationsForOneClaimReleaseTheUnusedSlotBeforeJoiningTheSameWorker() throws Exception {
        service.setReserveBeforeValidation(true);
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        var validations = new CyclicBarrier(2);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        for (var id : List.of(ORDER_ID, OTHER_ORDER_ID)) {
            when(orderFeignClient.getOrder(id, BUYER_ID)).thenAnswer(call -> {
                validations.await(5, TimeUnit.SECONDS);
                return R.ok(order(id, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1"));
            });
        }
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return true;
        });
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> runAsBuyer(() -> service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID)));
            var other = pool.submit(() -> runAsBuyer(() -> service.expediteIfPending(TEMPLATE_ID, KEY, OTHER_ORDER_ID)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            org.awaitility.Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> counter("coalesced") == 1);
            assertEquals(2, counter("reserve_attempt"));
            assertEquals(1, counter("reserve_released"));
            assertEquals(1, reserveGauge("held"));
            release.countDown();
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), first.get(5, TimeUnit.SECONDS));
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), other.get(5, TimeUnit.SECONDS));
            verify(delivery).expediteLeased(current.issue());
            assertEquals(1, counter("reserve_started"));
            assertEquals(2, counter("reserve_released"));
            assertEquals(0, reserveGauge("held"));
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void timedOutReservationStaysWithTheWorkerAndLateJoinCannotStartAnotherDelivery() throws Exception {
        reserveSingleWorker(80);
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        var other = stubOtherPending();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return true;
        });
        try {
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(1, counter("wait_deferred"));
            assertEquals(0, counter("reserve_released"));
            assertEquals(1, reserveGauge("held"));
            assertEquals(CouponClaimReceipt.of(other.claimId(), false), service.expediteIfPending(TEMPLATE_ID, OTHER_KEY, OTHER_ORDER_ID));
            assertEquals(1, counter("reserve_pending"));
            when(orderFeignClient.getOrder(OTHER_ORDER_ID, BUYER_ID))
                    .thenReturn(R.ok(order(OTHER_ORDER_ID, BUYER_ID, 1, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")))
                    .thenAnswer(call -> {
                        release.countDown();
                        awaitTimerCount("worker", 1);
                        return R.ok(order(OTHER_ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1"));
                    });
            assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                    assertThrows(BizException.class, () -> service.expediteIfPending(TEMPLATE_ID, KEY, OTHER_ORDER_ID)).getCode());
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), service.expediteIfPending(TEMPLATE_ID, KEY, OTHER_ORDER_ID));
            verify(delivery).expediteLeased(current.issue());
            verify(orderFeignClient, times(2)).getOrder(OTHER_ORDER_ID, BUYER_ID);
            assertEquals(1, counter("coalesced"));
            assertEquals(2, counter("reserve_attempt"));
            assertEquals(1, counter("reserve_started"));
            assertEquals(1, counter("reserve_released"));
            assertEquals(0, reserveGauge("held"));
            assertEquals(0, service.inFlightCount());
        } finally {
            release.countDown();
            awaitTimerCount("worker", 1);
        }
    }

    @Test
    void cancellingCallerAndClosingPoolStillDrainAnAcceptedReservedTaskExactlyOnce() throws Exception {
        reserveSingleWorker(5000);
        var strict = state(false, false, false, false, 0);
        stubValidPrerequisites(strict);
        var other = stubOtherPending();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, OTHER_KEY, other.claimId(), 0)).thenReturn(1);
        when(delivery.expediteLeased(strict.issue())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return true;
        });
        when(delivery.expediteLeased(other.issue())).thenAnswer(call -> {
            assertEquals(1, reserveGauge("held"));
            return true;
        });
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var queued = pool.submit(() -> runAsBuyer(() -> service.expediteIfPending(TEMPLATE_ID, OTHER_KEY, OTHER_ORDER_ID)));
            org.awaitility.Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> service.queuedCount() == 1);
            assertTrue(queued.cancel(true));
            org.awaitility.Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> service.entryInFlightCount() == 1);
            service.close();
            assertEquals(1, reserveGauge("held"));
            assertEquals(0, counter("reserve_started"));
            assertEquals(0, counter("reserve_released"));
            release.countDown();
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), first.get(5, TimeUnit.SECONDS));
            awaitTimerCount("worker", 2);
            verify(delivery).expediteLeased(other.issue());
            assertEquals(1, counter("reserve_started"));
            assertEquals(1, counter("reserve_released"));
            assertEquals(0, reserveGauge("held"));
            assertEquals(0, service.inFlightCount());
            assertEquals(0, service.entryInFlightCount());
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void springSelectsReceiptShortcutOnlyOnExplicitOptIn() throws Exception {
        var controller = new CouponController(mock(CouponService.class), mock(CouponIssueRequests.class), service);
        var mvc = MockMvcBuilders.standaloneSetup(controller).build();
        stubValidPrerequisites(state(true, false, false, false, 0));
        String url = "/api/coupon/claim/{id}/expedite";
        mvc.perform(post(url, TEMPLATE_ID).accept("application/json").param("orderId", ORDER_ID)
                        .param("preferReceipt", "true").header("Idempotency-Key", KEY))
                .andExpect(request().asyncNotStarted()).andExpect(status().isOk()).andExpect(jsonPath("$.data.state").value("DELIVERED"));
        verify(orderFeignClient, never()).getOrder(anyString(), anyLong());
        mvc.perform(post(url, TEMPLATE_ID).accept("application/json").param("orderId", ORDER_ID).header("Idempotency-Key", KEY))
                .andExpect(status().isOk()).andExpect(jsonPath("$.data.state").value("DELIVERED"));
        verify(orderFeignClient).getOrder(ORDER_ID, BUYER_ID);
    }

    @Test
    void receiptPreferenceReturnsOnlyOwnedDeliveryWithoutOrderOrTemplateLookup() {
        var controller = new CouponController(mock(CouponService.class), mock(CouponIssueRequests.class), service);
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(state(true, false, false, false, 0));
        var reply = (R<?>) controller.expediteIfPending(TEMPLATE_ID, ORDER_ID, KEY);
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), reply.getData());
        assertEquals(1.0, counter("receipt_hit"));
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, "other")).thenReturn(state(true, false, false, false, 0));
        assertEquals(ResultCode.COUPON_NOT_OWNED.getCode(),
                assertThrows(BizException.class, () -> service.expediteIfPending(TEMPLATE_ID, "other", ORDER_ID)).getCode());
        verify(issues, never()).templateSummary(anyLong());
        verify(snapshots, never()).decode(any());
        verify(orderFeignClient, never()).getOrder(anyString(), anyLong());
        verify(delivery, never()).expediteLeased(any());
    }

    @Test
    void receiptPreferenceRequiresValidatedOrderBeforeAcceleratingPendingClaim() {
        var pending = state(false, false, false, false, 0);
        stubValidPrerequisites(pending);
        when(orderFeignClient.getOrder(ORDER_ID, BUYER_ID)).thenReturn(R.ok(order(
                ORDER_ID, BUYER_ID + 1, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")));
        assertEquals(ResultCode.NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID)).getCode());
        verify(issues, never()).leaseForExpedite(anyLong(), anyLong(), anyString(), anyLong(), anyInt());
        verify(delivery, never()).expediteLeased(any());
    }

    @Test
    void springConstructorsAndControllerMappingAreUnambiguous() throws Exception {
        long controllerAutowired = Arrays.stream(CouponController.class.getConstructors())
                .filter(c -> c.isAnnotationPresent(Autowired.class)).count();
        assertEquals(1L, controllerAutowired);
        Constructor<CouponController> controllerCtor = CouponController.class.getConstructor(
                CouponService.class, CouponIssueRequests.class, CouponIssueExpediteService.class);
        assertTrue(controllerCtor.isAnnotationPresent(Autowired.class));
        var injectionConstructors = Arrays.stream(CouponIssueExpediteService.class.getDeclaredConstructors())
                .filter(constructor -> constructor.isAnnotationPresent(Autowired.class))
                .toList();
        assertEquals(1, injectionConstructors.size());
        var expediteParams = injectionConstructors.get(0).getParameters();
        assertEquals(11, expediteParams.length);
        assertEquals("${mall.coupon.issue.expedite.delivery-wait-ms:120}",
                expediteParams[10].getAnnotation(Value.class).value());
        var method = CouponController.class.getMethod("expedite", Long.class, String.class, String.class);
        var preferred = CouponController.class.getMethod("expediteIfPending", Long.class, String.class, String.class);
        var schema = preferred.getAnnotation(ApiResponse.class).content()[0].schema().implementation();
        assertEquals(method.getGenericReturnType(), schema.getGenericSuperclass());
        var post = method.getAnnotation(PostMapping.class);
        assertEquals("/claim/{templateId}/expedite", post.value()[0]);
        assertEquals("orderId", method.getParameters()[1].getAnnotation(RequestParam.class).value());
        assertEquals("Idempotency-Key", method.getParameters()[2].getAnnotation(RequestHeader.class).value());
        var legacy = new CouponController(mock(CouponService.class), mock(CouponIssueRequests.class));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(),
                assertThrows(BizException.class, () -> legacy.expedite(TEMPLATE_ID, ORDER_ID, KEY)).getCode());
        var wired = new CouponController(mock(CouponService.class), mock(CouponIssueRequests.class), service);
        stubValidPrerequisites(state(true, false, false, false, 0));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), wired.expedite(TEMPLATE_ID, ORDER_ID, KEY).getData());
    }

    @Test
    void rejectsUnauthenticatedAndInvalidInputsBeforeTouchingDependencies() {
        UserContext.clear();
        assertEquals(ResultCode.UNAUTHORIZED.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());
        UserContext.set(BUYER_ID);
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.expedite(0L, KEY, ORDER_ID)).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, "bad key", ORDER_ID)).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, " ")).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, "x".repeat(65))).getCode());
        verify(issues, never()).templateSummary(anyLong());
        verify(issues, never()).expediteState(anyLong(), anyLong(), anyString());
        verify(orderFeignClient, never()).getOrder(anyString(), anyLong());
        verify(delivery, never()).expediteLeased(any());
    }

    @Test
    void saturatedEntryAllowsBoundedReadOnlyFallbackWithoutStartingAnotherDelivery() throws Exception {
        service.close();
        service = newService(true, 1, 1, 2000L, 1);
        var validating = new CountDownLatch(1);
        var reading = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(issues.templateSummary(TEMPLATE_ID)).thenAnswer(call -> {
            validating.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return null;
        });
        when(issues.receiptStatus(TEMPLATE_ID, BUYER_ID, KEY)).thenAnswer(call -> {
            reading.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return new ReceiptStatus(CLAIM_ID, true);
        });
        var workers = Executors.newFixedThreadPool(2);
        try {
            var leader = workers.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(validating.await(2, TimeUnit.SECONDS));
            var lookup = workers.submit(() -> runAsBuyer(() -> service.expediteIfPending(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(reading.await(2, TimeUnit.SECONDS));
            assertThrows(CouponClaimThrottledException.class, () -> service.expediteIfPending(TEMPLATE_ID, "another", ORDER_ID));
            verify(issues, never()).receiptStatus(TEMPLATE_ID, BUYER_ID, "another");
            release.countDown();
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), lookup.get(2, TimeUnit.SECONDS));
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> leader.get(2, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof BizException);
            assertEquals(1, counter("receipt_fallback"));
            assertEquals(1, counter("receipt_hit"));
            verify(orderFeignClient, never()).getOrder(anyString(), anyLong());
            verify(delivery, never()).expediteLeased(any());
        } finally {
            release.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void pendingReadOnlyFallbackReleasesPermitAndNeverLooksUpAnotherOrderOrWrites() throws Exception {
        service.close();
        service = newService(true, 1, 1, 5000L, 1);
        var signals = new CouponDeliverySignals(registry, 2, 5000L);
        service.bindPendingSignals(signals, true);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(issues.templateSummary(TEMPLATE_ID)).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return null;
        });
        when(issues.receiptStatus(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(new ReceiptStatus(CLAIM_ID, false));
        var pool = Executors.newSingleThreadExecutor();
        try {
            var leader = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            var waiting = service.expediteIfPendingAsync(TEMPLATE_ID, KEY, ORDER_ID);
            assertFalse(waiting.isDone());
            var duplicate = service.expediteIfPendingAsync(TEMPLATE_ID, KEY, OTHER_ORDER_ID);
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), duplicate.getNow(null));
            assertEquals(2, counter("receipt_fallback"));
            assertEquals(1, counter("signal_wait"));
            assertEquals(1, counter("signal_skipped"));
            assertThrows(BizException.class, () -> service.expediteIfPendingAsync(TEMPLATE_ID, "absent", ORDER_ID));
            assertEquals(1, counter("signal_wait"));
            signals.afterConfirmation(List.of(state(false, false, false, false, 0).issue()), 1);
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), waiting.getNow(null));
            assertEquals(1, counter("signal_delivered"));
            verify(issues, times(2)).receiptStatus(TEMPLATE_ID, BUYER_ID, KEY);
            verify(issues, never()).expediteState(anyLong(), anyLong(), anyString());
            verify(issues, never()).leaseForExpedite(anyLong(), anyLong(), anyString(), anyLong(), anyInt());
            verify(orderFeignClient, never()).getOrder(anyString(), anyLong());
            verify(delivery, never()).expediteLeased(any());
            release.countDown();
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> leader.get(2, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof BizException);
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void workerRejectionWaitsAsynchronouslyOnlyOnOptInAndUsesOriginalBuyer() throws Exception {
        var controller = new CouponController(mock(CouponService.class), mock(CouponIssueRequests.class), service);
        var mvc = MockMvcBuilders.standaloneSetup(controller).build();
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        service.close();
        var signals = new CouponDeliverySignals(registry);
        var active = registry.get(CouponIssueExpediteService.SIGNAL_ENABLED_METRIC).gauge();
        assertEquals(0, active.value());
        service.bindPendingSignals(signals, false);
        assertEquals(0, active.value());
        String url = "/api/coupon/claim/{id}/expedite";
        mvc.perform(post(url, TEMPLATE_ID).accept("application/json").param("orderId", ORDER_ID)
                        .param("preferReceipt", "true").header("Idempotency-Key", KEY))
                .andExpect(request().asyncNotStarted()).andExpect(status().isOk())
                .andExpect(jsonPath("$.data.state").value("PENDING"))
                .andExpect(jsonPath("$.data.claimId").value(Long.toString(CLAIM_ID)))
                .andExpect(jsonPath("$.data.userCouponId").value(Long.toString(CLAIM_ID)));
        service.bindPendingSignals(signals, true);
        assertEquals(1, active.value());
        mvc.perform(post(url, TEMPLATE_ID).accept("application/json").param("orderId", ORDER_ID).header("Idempotency-Key", KEY))
                .andExpect(request().asyncNotStarted()).andExpect(jsonPath("$.data.state").value("PENDING"));
        assertEquals(0, counter("signal_wait"));
        var waiting = mvc.perform(post(url, TEMPLATE_ID).accept("application/json").param("orderId", ORDER_ID)
                        .param("preferReceipt", "true").header("Idempotency-Key", KEY))
                .andExpect(request().asyncStarted()).andReturn();
        assertEquals(0, service.entryInFlightCount());
        assertEquals(0, service.inFlightCount());
        assertEquals(3, rejectionCounter("worker_queue"));
        assertEquals(1, counter("signal_wait"));
        assertEquals(2, timerCount("request"));
        UserContext.clear();
        signals.afterConfirmation(List.of(current.issue()), 1);
        mvc.perform(asyncDispatch(waiting)).andExpect(status().isOk())
                .andExpect(jsonPath("$.data.state").value("DELIVERED"))
                .andExpect(jsonPath("$.data.claimId").value(Long.toString(CLAIM_ID)))
                .andExpect(jsonPath("$.data.userCouponId").value(Long.toString(CLAIM_ID)));
        assertEquals(1, counter("signal_delivered"));
        assertEquals(3, timerCount("request"));
        verify(issues, times(3)).expediteState(TEMPLATE_ID, BUYER_ID, KEY);
        verify(orderFeignClient, times(3)).getOrder(ORDER_ID, BUYER_ID);
        verify(issues, never()).receiptStatus(anyLong(), anyLong(), anyString());
        verify(issues, never()).leaseForExpedite(anyLong(), anyLong(), anyString(), anyLong(), anyInt());
        verify(delivery, never()).expediteLeased(any());
    }

    @Test
    void validationCanObserveEarlyConfirmationButCannotBypassOwnershipOrOrderChecks() {
        var signals = new CouponDeliverySignals(registry);
        service.bindPendingSignals(signals, true);
        service.close();
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        when(orderFeignClient.getOrder(ORDER_ID, BUYER_ID)).thenAnswer(call -> {
            signals.afterConfirmation(List.of(current.issue()), 1);
            return R.ok(order(ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1"));
        });
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true),
                service.expediteIfPendingAsync(TEMPLATE_ID, KEY, ORDER_ID).getNow(null));
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, "wrong")).thenReturn(current);
        assertEquals(ResultCode.COUPON_NOT_OWNED.getCode(),
                assertThrows(BizException.class, () -> service.expediteIfPendingAsync(TEMPLATE_ID, "wrong", ORDER_ID)).getCode());
        when(orderFeignClient.getOrder(OTHER_ORDER_ID, BUYER_ID)).thenAnswer(call -> {
            signals.afterConfirmation(List.of(current.issue()), 1);
            return R.ok(order(OTHER_ORDER_ID, BUYER_ID + 1, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1"));
        });
        assertEquals(ResultCode.NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.expediteIfPendingAsync(TEMPLATE_ID, KEY, OTHER_ORDER_ID)).getCode());
        assertEquals(1, counter("signal_wait"));
        assertEquals(1, counter("signal_delivered"));
        assertEquals(0, counter("signal_skipped"));
        verify(issues, never()).receiptStatus(anyLong(), anyLong(), anyString());
        verify(issues, never()).leaseForExpedite(anyLong(), anyLong(), anyString(), anyLong(), anyInt());
    }

    @Test
    void onlyRejectedWorkMayObserveSignalsAndMissingNotificationPreservesPending() throws Exception {
        service.close();
        service = newService(true, 1, 1, 1500L, 1, 250L);
        service.close();
        var signals = new CouponDeliverySignals(registry);
        service.bindPendingSignals(signals, true);
        var pending = CouponClaimReceipt.of(CLAIM_ID, false);
        for (var blocked : List.of(state(false, true, false, false, 0),
                state(false, false, true, false, 0), state(false, false, false, true, 0))) {
            stubValidPrerequisites(blocked);
            assertEquals(pending, service.expediteIfPendingAsync(TEMPLATE_ID, KEY, ORDER_ID).getNow(null));
        }
        assertEquals(0, counter("signal_wait"));
        assertEquals(0, counter("signal_skipped"));
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        var waiting = service.expediteIfPendingAsync(TEMPLATE_ID, KEY, ORDER_ID);
        assertFalse(waiting.isDone());
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(state(true, false, false, false, 0));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), service.expediteIfPendingAsync(TEMPLATE_ID, KEY, ORDER_ID).getNow(null));
        assertEquals(1, counter("receipt_hit"));
        assertEquals(0, counter("receipt_fallback"));
        assertEquals(pending, waiting.get(3, TimeUnit.SECONDS));
        signals.afterConfirmation(List.of(current.issue()), 1);
        assertEquals(pending, waiting.getNow(null));
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2)).until(() -> counter("signal_timeout") == 1);
        assertEquals(1, counter("signal_wait"));
        assertEquals(0, counter("signal_delivered"));
        verify(issues, never()).receiptStatus(anyLong(), anyLong(), anyString());
        verify(issues, never()).leaseForExpedite(anyLong(), anyLong(), anyString(), anyLong(), anyInt());
    }

    @Test
    void entrySemaphoreRejectsOverloadBeforeAnyDatabaseOrFeignCall() throws Exception {
        service.close();
        service = newService(true, 1, 1, 2000L, 1);
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return true;
        });

        var pool = Executors.newSingleThreadExecutor();
        try {
            var first = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));

            assertThrows(CouponClaimThrottledException.class, () -> service.expedite(TEMPLATE_ID, "other-key", OTHER_ORDER_ID));
            assertEquals(1.0, counter("rejected"));
            assertEquals(1.0, rejectionCounter("entry_permit"));
            assertEquals(0.0, rejectionCounter("worker_queue"));
            verify(issues, never()).templateSummary(TEMPLATE_ID + 1);
            verify(issues, never()).expediteState(TEMPLATE_ID, BUYER_ID, "other-key");
            verify(orderFeignClient, never()).getOrder(OTHER_ORDER_ID, BUYER_ID);

            release.countDown();
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), first.get(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void disabledSwitchReturnsOwnReadOnlyStatusWithoutFeignOrWorker() {
        service.close();
        service = newService(false, 1, 1, 500L, 2);
        when(issues.receiptStatus(TEMPLATE_ID, BUYER_ID, KEY))
                .thenReturn(new ReceiptStatus(CLAIM_ID, false), new ReceiptStatus(CLAIM_ID, true), null);

        assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        assertEquals(ResultCode.NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());
        assertEquals(3.0, counter("disabled"));
        verify(issues, never()).templateSummary(anyLong());
        verify(issues, never()).expediteState(anyLong(), anyLong(), anyString());
        verify(orderFeignClient, never()).getOrder(anyString(), anyLong());
        verify(delivery, never()).expediteLeased(any());
    }

    @Test
    void rejectsMissingOrMismatchedTemplateIssueAndSnapshotIdentity() {
        when(issues.templateSummary(TEMPLATE_ID)).thenReturn(null);
        assertEquals(ResultCode.COUPON_TEMPLATE_NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        when(issues.templateSummary(TEMPLATE_ID)).thenReturn(new TemplateSummary(TEMPLATE_ID + 1, MERCHANT_ID));
        assertEquals(ResultCode.COUPON_TEMPLATE_NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        when(issues.templateSummary(TEMPLATE_ID)).thenReturn(new TemplateSummary(TEMPLATE_ID, MERCHANT_ID));
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(null);
        assertEquals(ResultCode.NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        var badClaimId = new ExpediteState(0L, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, KEY, 1L, "{}",
                "trace-1", 0, false, false, false, false);
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(badClaimId);
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        var foreign = new ExpediteState(CLAIM_ID, TEMPLATE_ID, BUYER_ID + 1, MERCHANT_ID, KEY, 1L, "{}",
                "trace-1", 0, false, false, false, false);
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(foreign);
        assertEquals(ResultCode.COUPON_NOT_OWNED.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        var current = state(false, false, false, false, 0);
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(current);
        when(snapshots.decode(current.issue())).thenReturn(snapshot(
                CLAIM_ID + 1, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, CouponEnums.TYPE_FIXED,
                LocalDateTime.now().minusMinutes(1), CouponEnums.COUPON_UNUSED,
                LocalDateTime.now().plusHours(1), new BigDecimal("50.00"), CouponEnums.TARGET_ALL, null));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        when(snapshots.decode(current.issue())).thenReturn(snapshot(
                CLAIM_ID, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, null,
                LocalDateTime.now().minusMinutes(1), CouponEnums.COUPON_UNUSED,
                LocalDateTime.now().plusHours(1), new BigDecimal("50.00"), CouponEnums.TARGET_ALL, null));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        when(snapshots.decode(current.issue())).thenReturn(snapshot(
                CLAIM_ID, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, CouponEnums.TYPE_FIXED,
                null, CouponEnums.COUPON_UNUSED,
                LocalDateTime.now().plusHours(1), new BigDecimal("50.00"), CouponEnums.TARGET_ALL, null));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        verify(delivery, never()).expediteLeased(any());
        verify(orderFeignClient, never()).applyCoupon(anyString(), anyLong(), anyLong());
    }

    @Test
    void validatesExpiryStatusOrderStateMerchantThresholdAndProductUsingPricingRules() {
        var current = state(false, false, false, false, 0);
        when(issues.templateSummary(TEMPLATE_ID)).thenReturn(new TemplateSummary(TEMPLATE_ID, MERCHANT_ID));
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(current);

        when(snapshots.decode(current.issue())).thenReturn(snapshot(
                CLAIM_ID, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, CouponEnums.TYPE_FIXED,
                LocalDateTime.now().minusMinutes(1), CouponEnums.COUPON_USED,
                LocalDateTime.now().plusHours(1), new BigDecimal("50.00"), CouponEnums.TARGET_ALL, null));
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        when(snapshots.decode(current.issue())).thenReturn(snapshot(
                CLAIM_ID, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, CouponEnums.TYPE_FIXED,
                LocalDateTime.now().minusMinutes(1), CouponEnums.COUPON_UNUSED,
                LocalDateTime.now().minusSeconds(1), new BigDecimal("50.00"), CouponEnums.TARGET_ALL, null));
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        when(snapshots.decode(current.issue())).thenReturn(validSnapshot());

        when(orderFeignClient.getOrder(ORDER_ID, BUYER_ID)).thenThrow(new IllegalStateException("feign down"));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        doReturn(R.ok(order(
                ORDER_ID, BUYER_ID + 1, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")))
                .when(orderFeignClient).getOrder(ORDER_ID, BUYER_ID);
        assertEquals(ResultCode.NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        doReturn(R.ok(order(
                ORDER_ID, BUYER_ID, 1, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")))
                .when(orderFeignClient).getOrder(ORDER_ID, BUYER_ID);
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        doReturn(R.ok(order(
                ORDER_ID, BUYER_ID, 0, 999L, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")))
                .when(orderFeignClient).getOrder(ORDER_ID, BUYER_ID);
        assertEquals(ResultCode.ORDER_COUPON_ALREADY_APPLIED.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        doReturn(R.ok(order(
                ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID + 1, new BigDecimal("100.00"), "SKU-1")))
                .when(orderFeignClient).getOrder(ORDER_ID, BUYER_ID);
        assertEquals(ResultCode.COUPON_MERCHANT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        doReturn(R.ok(order(
                ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-OTHER")))
                .when(orderFeignClient).getOrder(ORDER_ID, BUYER_ID);
        assertEquals(ResultCode.COUPON_PRODUCT_NOT_MATCHED.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        doReturn(R.ok(order(
                ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("49.99"), "SKU-1")))
                .when(orderFeignClient).getOrder(ORDER_ID, BUYER_ID);
        assertEquals(ResultCode.COUPON_THRESHOLD_NOT_MET.getCode(),
                assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)).getCode());

        verify(delivery, never()).expediteLeased(any());
        verify(orderFeignClient, never()).applyCoupon(anyString(), anyLong(), anyLong());
    }

    @Test
    void deliversPendingIssueOnDedicatedWorkerWithoutBindingCoupon() {
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        var workerThread = new AtomicReference<String>();
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
            workerThread.set(Thread.currentThread().getName());
            return true;
        });

        var receipt = service.expedite(TEMPLATE_ID, KEY, ORDER_ID);
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), receipt);
        assertTrue(workerThread.get().startsWith("coupon-issue-expedite-"));
        assertEquals(0, service.inFlightCount());
        assertEquals(0, service.entryInFlightCount());
        assertEquals(1.0, counter("delivered"));
        assertEquals(1L, timerCount("request"));
        assertEquals(1L, timerCount("order_validation"));
        assertEquals(1L, timerCount("worker_queue"));
        awaitTimerCount("worker", 1L);
        verify(orderFeignClient, never()).applyCoupon(anyString(), anyLong(), anyLong());
    }

    @Test
    void sameOrderCoalescesValidationWhileDifferentOrderValidatesIndependently() throws Exception {
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current, ORDER_ID);
        when(orderFeignClient.getOrder(OTHER_ORDER_ID, BUYER_ID)).thenReturn(R.ok(order(
                OTHER_ORDER_ID, BUYER_ID, 1, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return true;
        });

        var pool = Executors.newFixedThreadPool(2);
        try {
            var leader = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));

            var duplicate = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (counter("coalesced") < 1.0 && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                    assertThrows(BizException.class, () -> service.expedite(TEMPLATE_ID, KEY, OTHER_ORDER_ID)).getCode());

            release.countDown();
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), leader.get(5, TimeUnit.SECONDS));
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), duplicate.get(5, TimeUnit.SECONDS));
            verify(orderFeignClient, times(1)).getOrder(ORDER_ID, BUYER_ID);
            verify(orderFeignClient, times(1)).getOrder(OTHER_ORDER_ID, BUYER_ID);
            assertEquals(0, service.entryInFlightCount());
            assertEquals(0, service.inFlightCount());
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void respectsQuarantineClockRollbackAndActiveRecoveryLease() {
        stubValidPrerequisites(state(false, true, false, false, 1));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        assertEquals(1.0, counter("quarantined"));

        stubValidPrerequisites(state(false, false, false, true, 0));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        assertEquals(1.0, counter("clock_deferred"));

        stubValidPrerequisites(state(false, false, true, false, 1));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        assertEquals(1.0, counter("leased"));

        verify(issues, never()).leaseForExpedite(anyLong(), anyLong(), anyString(), anyLong(), anyInt());
        verify(delivery, never()).expediteLeased(any());
    }

    @Test
    void timeoutKeepsWorkerInFlightUntilRealCompletionAndReleasesLeaseOnTransientFailure() throws Exception {
        service.close();
        service = newService(true, 1, 1, 120L, 4);
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        stubValidPrerequisites(current, OTHER_ORDER_ID);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var deliveries = new AtomicInteger();
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
            deliveries.incrementAndGet();
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            throw new DataAccessResourceFailureException("db transient");
        });
        when(issues.receiptStatus(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(new ReceiptStatus(CLAIM_ID, false));

        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), first.get(5, TimeUnit.SECONDS));
            assertEquals(1, service.inFlightCount());
            assertEquals(0, service.entryInFlightCount());

            var second = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, OTHER_ORDER_ID)));
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), second.get(5, TimeUnit.SECONDS));
            assertEquals(1, service.inFlightCount());
            assertEquals(1, deliveries.get());

            release.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (service.inFlightCount() > 0 && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertEquals(0, service.inFlightCount());
            verify(issues).releaseExpediteLease(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0, 2);
            assertEquals(1.0, counter("failed"));
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void postFailureChecksActualStateAndBrokenMetricsDoNotBreakCompletionOrCleanup() {
        var brokenCounter = mock(Counter.class);
        var brokenTimer = mock(Timer.class);
        doThrow(new IllegalStateException("counter broken")).when(brokenCounter).increment();
        doThrow(new IllegalStateException("timer broken")).when(brokenTimer).record(anyLong(), any());
        var brokenRegistry = new SimpleMeterRegistry() {
            @Override
            protected Counter newCounter(Meter.Id id) {
                return brokenCounter;
            }

            @Override
            protected Timer newTimer(Meter.Id id, DistributionStatisticConfig cfg, PauseDetector pause) {
                return brokenTimer;
            }
        };
        try (var resilient = new CouponIssueExpediteService(
                issues, snapshots, delivery, orderFeignClient, brokenRegistry, true, 1, 1, 1000L, 4)) {
            var current = state(false, false, false, false, 0);
            stubValidPrerequisites(current);
            when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
            when(delivery.expediteLeased(current.issue()))
                    .thenThrow(new DataAccessResourceFailureException("post-confirm error"));
            when(issues.receiptStatus(TEMPLATE_ID, BUYER_ID, KEY))
                    .thenReturn(new ReceiptStatus(CLAIM_ID, true));

            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), resilient.expedite(TEMPLATE_ID, KEY, ORDER_ID));
            assertEquals(0, resilient.inFlightCount());
            assertEquals(0, resilient.entryInFlightCount());
            verify(issues).releaseExpediteLease(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0, 2);
            verify(brokenTimer, timeout(5000).times(4)).record(anyLong(), any());
        } finally {
            brokenRegistry.close();
        }
        assertEquals(2, CouponIssueExpediteService.releaseBackoffSeconds(0));
        assertEquals(3, CouponIssueExpediteService.releaseBackoffSeconds(1));
        assertEquals(5, CouponIssueExpediteService.releaseBackoffSeconds(10));
    }

    @Test
    void leaseAcquisitionExceptionNeverReleasesLeaseOrInvokesDelivery() {
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0))
                .thenThrow(new DataAccessResourceFailureException("connection reset"));
        when(issues.receiptStatus(TEMPLATE_ID, BUYER_ID, KEY))
                .thenReturn(new ReceiptStatus(CLAIM_ID, false), new ReceiptStatus(CLAIM_ID, true));

        assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        assertEquals(2.0, counter("failed"));
        assertEquals(0, service.inFlightCount());
        assertEquals(0, service.entryInFlightCount());
        verify(issues, never()).releaseExpediteLease(anyLong(), anyLong(), anyString(), anyLong(), anyInt(), anyInt());
        verify(delivery, never()).expediteLeased(any());
    }

    @Test
    void dataConflictDoesNotReleaseLeaseAndQuarantinesInDelivery() {
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue()))
                .thenThrow(new DataIntegrityViolationException("conflict"));
        when(issues.receiptStatus(TEMPLATE_ID, BUYER_ID, KEY))
                .thenReturn(new ReceiptStatus(CLAIM_ID, false));

        assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
        verify(issues, never()).releaseExpediteLease(anyLong(), anyLong(), anyString(), anyLong(), anyInt(), anyInt());

        var ledger = mock(CouponIssueLedger.class);
        var wallet = mock(CouponIssueWallet.class);
        var localSnapshots = mock(CouponIssueSnapshot.class);
        var holds = mock(CouponIssueHolds.class);
        var metrics = new CouponIssueMetrics(registry);
        var executor = new CouponIssueShardExecutor(1);
        try {
            var localDelivery = new CouponIssueDelivery(ledger, wallet, localSnapshots, holds, mock(),
                    mock(), mock(), issues, metrics, executor);
            var issue = current.issue();
            when(localSnapshots.decode(issue)).thenReturn(new CouponClaimMessage());
            when(ledger.confirm(TEMPLATE_ID, List.of(CLAIM_ID)))
                    .thenThrow(new DataIntegrityViolationException("corrupt row"));
            assertThrows(DataIntegrityViolationException.class, () -> localDelivery.expediteLeased(issue));
            verify(issues).recordFailure(CLAIM_ID, "DATA_CONFLICT");
            verify(holds, never()).finish(issue);
            assertFalse(localDelivery.expediteLeased(null));
            assertTrue(localDelivery.expediteLeased(state(true, false, false, false, 0).issue()));
        } finally {
            executor.close();
        }
    }

    @Test
    void lowCardinalityMetricsAndClosedPoolFallback() {
        assertEquals(0L, registry.getMeters().stream()
                .flatMap(m -> m.getId().getTags().stream())
                .filter(tag -> List.of("claimId", "userId", "orderId", "templateId", "requestKey").contains(tag.getKey()))
                .count());
        assertEquals(22L, registry.find(CouponIssueExpediteService.OPERATIONS_METRIC).counters().size());
        assertEquals(2L, registry.find(CouponIssueExpediteService.REJECTIONS_METRIC).counters().size());
        assertEquals(4L, registry.find(CouponIssueExpediteService.DURATION_METRIC).timers().size());
        MeterRegistry isolated = new SimpleMeterRegistry();
        try (var closed = new CouponIssueExpediteService(
                issues, snapshots, delivery, orderFeignClient, isolated, true, 1, 1, 500L, 4)) {
            closed.close();
            stubValidPrerequisites(state(false, false, false, false, 0));
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), closed.expedite(TEMPLATE_ID, KEY, ORDER_ID));
            assertEquals(1.0, isolated.get(CouponIssueExpediteService.OPERATIONS_METRIC)
                    .tag("outcome", "rejected").counter().count());
            assertEquals(1.0, isolated.get(CouponIssueExpediteService.REJECTIONS_METRIC)
                    .tag("reason", "worker_queue").counter().count());
            assertEquals(0.0, isolated.get(CouponIssueExpediteService.REJECTIONS_METRIC)
                    .tag("reason", "entry_permit").counter().count());
        } finally {
            isolated.close();
        }
    }

    @Test
    void workerQueueRejectionRecordsAggregateAndQueueReasonWithoutExtraDelivery() throws Exception {
        service.close();
        service = newService(true, 1, 1, 2000L, 4);
        long secondClaimId = CLAIM_ID + 1;
        long thirdClaimId = CLAIM_ID + 2;
        String secondKey = "req-key-2";
        String thirdKey = "req-key-3";
        String thirdOrderId = "ORD20261220003";
        var firstState = state(false, false, false, false, 0);
        var secondState = new ExpediteState(secondClaimId, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, secondKey, 1L, "{}",
                "trace-2", 0, false, false, false, false);
        var thirdState = new ExpediteState(thirdClaimId, TEMPLATE_ID, BUYER_ID, MERCHANT_ID, thirdKey, 1L, "{}",
                "trace-3", 0, false, false, false, false);
        when(issues.templateSummary(TEMPLATE_ID)).thenReturn(new TemplateSummary(TEMPLATE_ID, MERCHANT_ID));
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(firstState);
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, secondKey)).thenReturn(secondState);
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, thirdKey)).thenReturn(thirdState);
        when(snapshots.decode(firstState.issue())).thenReturn(validSnapshot());
        when(snapshots.decode(secondState.issue())).thenReturn(snapshot(secondClaimId, TEMPLATE_ID, BUYER_ID, MERCHANT_ID,
                CouponEnums.TYPE_FIXED, LocalDateTime.now().minusMinutes(1), CouponEnums.COUPON_UNUSED,
                LocalDateTime.now().plusHours(1), new BigDecimal("50.00"), CouponEnums.TARGET_PRODUCT, "SKU-1"));
        when(snapshots.decode(thirdState.issue())).thenReturn(snapshot(thirdClaimId, TEMPLATE_ID, BUYER_ID, MERCHANT_ID,
                CouponEnums.TYPE_FIXED, LocalDateTime.now().minusMinutes(1), CouponEnums.COUPON_UNUSED,
                LocalDateTime.now().plusHours(1), new BigDecimal("50.00"), CouponEnums.TARGET_PRODUCT, "SKU-1"));
        when(orderFeignClient.getOrder(ORDER_ID, BUYER_ID)).thenReturn(R.ok(order(
                ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")));
        when(orderFeignClient.getOrder(OTHER_ORDER_ID, BUYER_ID)).thenReturn(R.ok(order(
                OTHER_ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")));
        when(orderFeignClient.getOrder(thirdOrderId, BUYER_ID)).thenReturn(R.ok(order(
                thirdOrderId, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, secondKey, secondClaimId, 0)).thenReturn(1);
        when(delivery.expediteLeased(firstState.issue())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return true;
        });
        when(delivery.expediteLeased(secondState.issue())).thenReturn(true);

        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));

            var second = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, secondKey, OTHER_ORDER_ID)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (service.queuedCount() < 1 && System.nanoTime() < deadline) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
            }
            assertEquals(1, service.queuedCount());
            assertEquals(2, service.inFlightCount());

            assertEquals(CouponClaimReceipt.of(thirdClaimId, false),
                    service.expediteIfPending(TEMPLATE_ID, thirdKey, thirdOrderId));
            assertEquals(0.0, counter("queue_pending"));
            assertEquals(1.0, rejectionCounter("worker_queue"));
            service.setPreferPendingOnFullQueue(true);
            when(issues.expediteState(TEMPLATE_ID, BUYER_ID, "wrong")).thenReturn(thirdState);
            assertEquals(ResultCode.COUPON_NOT_OWNED.getCode(),
                    assertThrows(BizException.class, () -> service.expediteIfPending(TEMPLATE_ID, "wrong", thirdOrderId)).getCode());
            assertEquals(CouponClaimReceipt.of(thirdClaimId, false),
                    service.expediteIfPending(TEMPLATE_ID, thirdKey, thirdOrderId));
            assertEquals(1.0, counter("queue_pending"));
            var signals = new CouponDeliverySignals(registry);
            service.bindPendingSignals(signals, true);
            var pending = service.expediteIfPendingAsync(TEMPLATE_ID, thirdKey, thirdOrderId);
            assertFalse(pending.isDone());
            assertEquals(2.0, counter("queue_pending"));
            signals.afterConfirmation(List.of(thirdState.issue()), 1);
            assertEquals(CouponClaimReceipt.of(thirdClaimId, true), pending.getNow(null));
            assertEquals(1, counter("signal_wait"));
            assertEquals(1, counter("signal_delivered"));
            verify(issues, never()).receiptStatus(TEMPLATE_ID, BUYER_ID, thirdKey);
            verify(orderFeignClient, times(1)).getOrder(thirdOrderId, BUYER_ID);
            assertEquals(2, service.inFlightCount());
            assertEquals(CouponClaimReceipt.of(thirdClaimId, false),
                    service.expedite(TEMPLATE_ID, thirdKey, thirdOrderId));
            assertEquals(2.0, counter("rejected"));
            assertEquals(2.0, rejectionCounter("worker_queue"));
            assertEquals(0.0, rejectionCounter("entry_permit"));
            assertEquals(4L, timerCount("order_validation"));
            verify(orderFeignClient, times(2)).getOrder(thirdOrderId, BUYER_ID);
            verify(issues, never()).leaseForExpedite(TEMPLATE_ID, BUYER_ID, thirdKey, thirdClaimId, 0);
            verify(delivery, never()).expediteLeased(thirdState.issue());

            release.countDown();
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), first.get(5, TimeUnit.SECONDS));
            assertEquals(CouponClaimReceipt.of(secondClaimId, true), second.get(5, TimeUnit.SECONDS));
            assertEquals(2L, timerCount("worker_queue"));
            awaitTimerCount("worker", 2L);
            when(orderFeignClient.getOrder(thirdOrderId, BUYER_ID)).thenReturn(R.ok(order(
                    thirdOrderId, BUYER_ID + 1, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1")));
            assertEquals(ResultCode.NOT_FOUND.getCode(),
                    assertThrows(BizException.class, () -> service.expediteIfPending(TEMPLATE_ID, thirdKey, thirdOrderId)).getCode());
            assertEquals(2.0, counter("queue_pending"));
            verify(issues, never()).leaseForExpedite(TEMPLATE_ID, BUYER_ID, thirdKey, thirdClaimId, 0);
            assertEquals(0, service.inFlightCount());
            assertEquals(0, service.entryInFlightCount());
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void brokenRejectionMetricsDoNotBreakEntryOrWorkerRejectionHandling() throws Exception {
        var brokenCounter = mock(Counter.class);
        var brokenTimer = mock(Timer.class);
        doThrow(new IllegalStateException("counter broken")).when(brokenCounter).increment();
        doThrow(new IllegalStateException("timer broken")).when(brokenTimer).record(anyLong(), any());
        var brokenRegistry = new SimpleMeterRegistry() {
            @Override
            protected Counter newCounter(Meter.Id id) {
                return brokenCounter;
            }

            @Override
            protected Timer newTimer(Meter.Id id, DistributionStatisticConfig cfg, PauseDetector pause) {
                return brokenTimer;
            }
        };
        try (var resilient = new CouponIssueExpediteService(
                issues, snapshots, delivery, orderFeignClient, brokenRegistry, true, 1, 1, 2000L, 1)) {
            var current = state(false, false, false, false, 0);
            stubValidPrerequisites(current);
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
            when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
                entered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
                return true;
            });
            var pool = Executors.newSingleThreadExecutor();
            try {
                var first = pool.submit(() -> runAsBuyer(() -> resilient.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertThrows(CouponClaimThrottledException.class,
                        () -> resilient.expedite(TEMPLATE_ID, "other-key", OTHER_ORDER_ID));
                release.countDown();
                assertEquals(CouponClaimReceipt.of(CLAIM_ID, true), first.get(5, TimeUnit.SECONDS));
            } finally {
                release.countDown();
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            }
            resilient.close();
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), resilient.expedite(TEMPLATE_ID, KEY, ORDER_ID));
            assertEquals(0, resilient.inFlightCount());
            assertEquals(0, resilient.entryInFlightCount());
        } finally {
            brokenRegistry.close();
        }
    }

    @Test
    void deliveryWaitDeferralReturnsPendingWithoutCancelingOrDuplicatingWork() throws Exception {
        service.close();
        service = newService(true, 1, 1, 1500L, 4, 80L);
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        stubValidPrerequisites(current, OTHER_ORDER_ID);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var deliveries = new AtomicInteger();
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
            deliveries.incrementAndGet();
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return true;
        });

        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), first.get(5, TimeUnit.SECONDS));
            assertEquals(1.0, counter("wait_deferred"));
            assertEquals(0.0, counter("timeout"));
            assertEquals(1, service.inFlightCount());
            assertEquals(0, service.entryInFlightCount());

            var second = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, OTHER_ORDER_ID)));
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), second.get(5, TimeUnit.SECONDS));
            assertEquals(1.0, counter("coalesced"));
            assertEquals(2.0, counter("wait_deferred"));
            assertEquals(0.0, counter("timeout"));
            assertEquals(1, service.inFlightCount());
            assertEquals(1, deliveries.get());

            release.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (service.inFlightCount() > 0 && System.nanoTime() < deadline) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
            }
            assertEquals(0, service.inFlightCount());
            assertEquals(1.0, counter("delivered"));
            assertEquals(1, deliveries.get());
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void deliveryWaitBudgetSubtractsRequestElapsedAndNeverHidesFullTimeout() throws Exception {
        service.close();
        service = newService(true, 1, 1, 1500L, 4, 60L);
        var current = state(false, false, false, false, 0);
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        when(issues.templateSummary(TEMPLATE_ID)).thenReturn(new TemplateSummary(TEMPLATE_ID, MERCHANT_ID));
        when(issues.expediteState(TEMPLATE_ID, BUYER_ID, KEY)).thenReturn(current);
        when(snapshots.decode(current.issue())).thenReturn(validSnapshot());
        when(orderFeignClient.getOrder(ORDER_ID, BUYER_ID)).thenAnswer(call -> {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(90));
            return R.ok(order(ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1"));
        });
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return true;
        });

        try {
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
            assertEquals(1.0, counter("wait_deferred"));
            assertEquals(0.0, counter("timeout"));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (service.inFlightCount() > 0 && System.nanoTime() < deadline) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
            }
        }

        MeterRegistry fullTimeoutRegistry = new SimpleMeterRegistry();
        var fullTimeoutRelease = new CountDownLatch(1);
        var fullTimeoutEntered = new CountDownLatch(1);
        try (var tight = new CouponIssueExpediteService(
                issues, snapshots, delivery, orderFeignClient, fullTimeoutRegistry, true, 1, 1, 120L, 4, 50L)) {
            when(orderFeignClient.getOrder(OTHER_ORDER_ID, BUYER_ID)).thenAnswer(call -> {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(150));
                return R.ok(order(OTHER_ORDER_ID, BUYER_ID, 0, null, MERCHANT_ID, new BigDecimal("100.00"), "SKU-1"));
            });
            when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
                fullTimeoutEntered.countDown();
                assertTrue(fullTimeoutRelease.await(5, TimeUnit.SECONDS));
                return true;
            });

            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), tight.expedite(TEMPLATE_ID, KEY, OTHER_ORDER_ID));
            assertEquals(1.0, fullTimeoutRegistry.get(CouponIssueExpediteService.OPERATIONS_METRIC)
                    .tag("outcome", "timeout").counter().count());
            assertEquals(0.0, fullTimeoutRegistry.get(CouponIssueExpediteService.OPERATIONS_METRIC)
                    .tag("outcome", "wait_deferred").counter().count());
            assertTrue(fullTimeoutEntered.await(5, TimeUnit.SECONDS));
        } finally {
            fullTimeoutRelease.countDown();
            fullTimeoutRegistry.close();
        }
    }

    @Test
    void deliveryWaitIsCappedAtTimeoutAndRejectsNonPositiveValue() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> newService(true, 1, 1, 1000L, 4, 0L));
        assertThrows(IllegalArgumentException.class, () -> newService(true, 1, 1, 1000L, 4, -5L));

        service.close();
        service = newService(true, 1, 1, 100L, 4, 1500L);
        var current = state(false, false, false, false, 0);
        stubValidPrerequisites(current);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(issues.leaseForExpedite(TEMPLATE_ID, BUYER_ID, KEY, CLAIM_ID, 0)).thenReturn(1);
        when(delivery.expediteLeased(current.issue())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return true;
        });

        try {
            assertEquals(CouponClaimReceipt.of(CLAIM_ID, false), service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
            assertEquals(1.0, counter("timeout"));
            assertEquals(0.0, counter("wait_deferred"));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (service.inFlightCount() > 0 && System.nanoTime() < deadline) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
            }
        }
    }

    @Test
    void entryTimeoutKeepsThrottledSemanticsWithoutUnconfirmedReceipt() throws Exception {
        service.close();
        service = newService(true, 1, 1, 3000L, 4, 40L);
        var lookupEntered = new CountDownLatch(1);
        var lookupRelease = new CountDownLatch(1);
        when(issues.templateSummary(TEMPLATE_ID)).thenAnswer(call -> {
            lookupEntered.countDown();
            assertTrue(lookupRelease.await(5, TimeUnit.SECONDS));
            return null;
        });

        var pool = Executors.newSingleThreadExecutor();
        try {
            var leader = pool.submit(() -> runAsBuyer(() -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID)));
            assertTrue(lookupEntered.await(5, TimeUnit.SECONDS));

            assertThrows(CouponClaimThrottledException.class, () -> service.expedite(TEMPLATE_ID, KEY, ORDER_ID));
            assertEquals(1.0, counter("coalesced"));
            assertEquals(0.0, counter("timeout"));
            assertEquals(1.0, counter("wait_deferred"));

            lookupRelease.countDown();
            assertThrows(Exception.class, () -> leader.get(5, TimeUnit.SECONDS));
        } finally {
            lookupRelease.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private <T> T runAsBuyer(java.util.function.Supplier<T> task) {
        UserContext.set(BUYER_ID);
        try {
            return task.get();
        } finally {
            UserContext.clear();
        }
    }
}
