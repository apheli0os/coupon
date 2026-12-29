package com.mall.order.service.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.message.CouponLockBatchRequest;
import com.mall.common.message.CouponLockBatchResult;
import com.mall.common.message.CouponLockBatchResult.Entry;
import com.mall.common.message.CouponLockBatchResult.Status;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.order.feign.CouponFeignClient;
import com.mall.order.feign.CouponLockBatchReply;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class GroupedCouponLocksTest {
    private static final String PREFIX = "mall.order.coupon.grouped.lock.";
    private final CouponFeignClient client = mock(CouponFeignClient.class);
    private final MockEnvironment env = new MockEnvironment().withProperty("mall.order.coupon.grouped-lock", "true");
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final java.util.concurrent.ExecutorService pool = Executors.newCachedThreadPool();
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch remote = new CountDownLatch(1);
    private GroupedCouponLocks locks;

    @BeforeEach
    void setup() {
        doAnswer(call -> {
            CouponLockRequest request = call.getArgument(0);
            if (request.getUserId() == 1L) {
                entered.countDown();
                assertTrue(release.await(10, SECONDS));
            }
            return R.ok(result(request.getUserCouponId()));
        }).when(client).lockCoupon(any());
        doAnswer(call -> locked(call.getArgument(0))).when(client).lockCouponBatch(any());
    }

    @AfterEach
    void close() throws InterruptedException {
        release.countDown();
        remote.countDown();
        pool.shutdownNow();
        assertTrue(pool.awaitTermination(5, SECONDS));
        meters.close();
    }

    private static CouponLockRequest request(long buyer) {
        var request = new CouponLockRequest();
        request.setUserId(buyer);
        request.setOrderId("Order-" + buyer);
        request.setUserCouponId(100 + buyer);
        request.setOrderAmount(new BigDecimal("10.00"));
        request.setProductCode("SKU-" + buyer);
        request.setMerchantId(8L);
        return request;
    }

    private static CouponLockResult result(long coupon) {
        var result = new CouponLockResult();
        result.setUserCouponId(coupon);
        result.setDiscountAmount(new BigDecimal("1.00"));
        result.setPayAmount(new BigDecimal("9.00"));
        result.setDiscountValue(new BigDecimal("1.00"));
        result.setType(1);
        result.setMerchantId(8L);
        return result;
    }

    private static Entry entry(CouponLockRequest request) {
        return new Entry(request.getUserId(), request.getOrderId(), request.getUserCouponId(), result(request.getUserCouponId()));
    }

    private static CouponLockBatchReply locked(CouponLockBatchRequest request) {
        var entries = new ArrayList<Entry>();
        for (int i = request.items().size() - 1; i >= 0; i--) {
            entries.add(entry(request.items().get(i)));
        }
        return new CouponLockBatchReply(0, CouponLockBatchResult.locked(entries));
    }

    @Test
    void aLoneLeaderReachesItsBoundedDeadlineWithoutInventingABatch() {
        locks = new GroupedCouponLocks(client, env, meters, 120);
        assertTrue(locks.lock(10L, request(2)).isSuccess());
        assertEquals(1.0, count("collect.deadline"));
        assertEquals(0.0, count("collect.filled"));
        assertEquals(1.0, count("singles"));
        assertEquals(0.0, count("batches"));
    }

    private Future<R<CouponLockResult>> blockFirst(long waitMillis) throws InterruptedException {
        locks = new GroupedCouponLocks(client, env, meters, waitMillis);
        var first = pool.submit(() -> locks.lock(10L, request(1)));
        assertTrue(entered.await(3, SECONDS));
        return first;
    }

    private Future<R<CouponLockResult>> enqueue(CouponLockRequest request, int size) {
        var task = pool.submit(() -> locks.lock(10L, request));
        await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> locks.queued() == size);
        return task;
    }

    private double count(String name) {
        return meters.get(PREFIX + name).counter().count();
    }

    private double exits(String name) {
        return meters.get(PREFIX + "queue.exit").tag("reason", name).counter().count();
    }

    @Test
    void disabledKeepsOriginalCallsAndShardedOrTransactionalTrafficCannotEnterTheBatch() {
        var disabled = new GroupedCouponLocks(client, new MockEnvironment(), meters);
        assertEquals(102L, disabled.lock(10L, request(2)).getData().getUserCouponId());
        assertEquals(0, meters.get(PREFIX + "enabled").gauge().value());
        assertEquals(0, meters.get(PREFIX + "workers").gauge().value());
        assertEquals(16, meters.get(PREFIX + "batch.limit").gauge().value());
        assertEquals(64, meters.get(PREFIX + "queue.limit").gauge().value());
        assertEquals(120, meters.get(PREFIX + "wait.ms").gauge().value());
        assertEquals(2, meters.get(PREFIX + "linger.ms").gauge().value());
        assertEquals(0, meters.get(PREFIX + "queue").timer().count());
        assertEquals(1, count("singles"));
        var active = new GroupedCouponLocks(client, env, null);
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertThrows(IllegalStateException.class, () -> active.lock(10L, request(3)));
        } finally {
            TransactionSynchronizationManager.clear();
        }
        env.setActiveProfiles("sharding");
        assertThrows(IllegalArgumentException.class, () -> new GroupedCouponLocks(client, env, meters));
        verify(client).lockCoupon(any());
        verify(client, never()).lockCouponBatch(any());
    }

    @Test
    void claimsAtMostSixteenDistinctTicketsAndAssociatesReversedRepliesByIdentity() throws Exception {
        var first = blockFirst(5000);
        var followers = new ArrayList<Future<R<CouponLockResult>>>();
        for (int i = 2; i <= 18; i++) {
            followers.add(enqueue(request(i), i - 1));
        }
        release.countDown();
        assertTrue(first.get(3, SECONDS).isSuccess());
        for (int i = 0; i < followers.size(); i++) {
            assertEquals(102L + i, followers.get(i).get(3, SECONDS).getData().getUserCouponId());
        }
        assertEquals(1, count("batches"));
        assertEquals(16, count("batch.rows"));
        assertEquals(1, count("committed.batches"));
        assertEquals(16, count("batched"));
        assertEquals(2, count("singles"));
        assertEquals(18, meters.get(PREFIX + "queue").timer().count());
        assertEquals(0, locks.queued());
    }

    @Test
    void duplicateBuyersOrderAliasesAndCouponsCannotPoisonOtherRequests() throws Exception {
        var first = blockFirst(5000);
        var repeatedBuyer = request(3);
        repeatedBuyer.setUserId(2L);
        var alias = request(4);
        alias.setOrderId("order-2");
        var repeatedCoupon = request(5);
        repeatedCoupon.setUserCouponId(102L);
        var requests = List.of(request(2), repeatedBuyer, alias, repeatedCoupon, request(2), request(6));
        var pending = new ArrayList<Future<R<CouponLockResult>>>();
        for (var request : requests) {
            pending.add(enqueue(request, pending.size() + 1));
        }
        assertTrue(locks.lock(11L, request(7)).isSuccess());
        var unsafe = request(8);
        unsafe.setOrderId("order 8");
        assertTrue(locks.lock(10L, unsafe).isSuccess());
        release.countDown();
        first.get(3, SECONDS);
        for (int i = 0; i < pending.size(); i++) {
            assertEquals(requests.get(i).getUserCouponId(), pending.get(i).get(3, SECONDS).getData().getUserCouponId());
        }
        var groups = org.mockito.ArgumentCaptor.forClass(CouponLockBatchRequest.class);
        verify(client, times(2)).lockCouponBatch(groups.capture());
        assertEquals(List.of(request(2), request(6)), groups.getAllValues().get(0).items());
        assertEquals(List.of(repeatedBuyer, alias, repeatedCoupon), groups.getAllValues().get(1).items());
        assertEquals(2, exits("ineligible"));
        assertEquals(0, count("failures"));
    }

    @Test
    void explicitEmptyRetryReturnsEachBuyerToTheOriginalSingleCall() throws Exception {
        doAnswer(call -> new CouponLockBatchReply(0, CouponLockBatchResult.retryIndividually())).when(client).lockCouponBatch(any());
        doAnswer(call -> R.fail(ResultCode.COUPON_EXPIRED)).when(client).lockCoupon(request(2));
        var first = blockFirst(5000);
        var bad = enqueue(request(2), 1);
        var valid = enqueue(request(3), 2);
        release.countDown();
        first.get(3, SECONDS);
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(), bad.get(3, SECONDS).getCode());
        assertEquals(103L, valid.get(3, SECONDS).getData().getUserCouponId());
        verify(client).lockCoupon(request(2));
        verify(client).lockCoupon(request(3));
        assertEquals(3, count("singles"));
        assertEquals(2, count("fallback"));
        assertEquals(0, count("batched"));
        assertEquals(0, count("failures"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"network", "null", "error", "no-data", "retry-rows", "retry-null", "unknown-status",
            "missing", "duplicate", "wrong-user", "wrong-order", "wrong-coupon", "wrong-result", "absent-result",
            "missing-code", "float-code", "duplicate-code", "numeric-status", "missing-entries"})
    void ambiguousBatchNeitherRetriesNorUnlocksAnyBuyer(String fault) throws Exception {
        doAnswer(call -> invalidReply(fault)).when(client).lockCouponBatch(any());
        var first = blockFirst(5000);
        var second = enqueue(request(2), 1);
        var third = enqueue(request(3), 2);
        release.countDown();
        first.get(3, SECONDS);
        for (var ticket : List.of(second, third)) {
            var response = ticket.get(3, SECONDS);
            assertEquals(ResultCode.SYSTEM_ERROR.getCode(), response.getCode());
        }
        verify(client).lockCoupon(request(1));
        verify(client, times(1)).lockCoupon(any());
        verify(client, never()).unlockCoupon(any());
        assertEquals(2, count("failures"));
        assertEquals(0, count("batched"));
        assertEquals(0, count("fallback"));
    }

    private static CouponLockBatchReply invalidReply(String fault) {
        var a = entry(request(2));
        var b = entry(request(3));
        return switch (fault) {
            case "network" -> throw new IllegalStateException("reply lost");
            case "null" -> null;
            case "error" -> new CouponLockBatchReply(ResultCode.SYSTEM_ERROR.getCode(), CouponLockBatchResult.retryIndividually());
            case "no-data" -> new CouponLockBatchReply(0, null);
            case "retry-rows" -> new CouponLockBatchReply(0, new CouponLockBatchResult(Status.RETRY_INDIVIDUALLY, List.of(a)));
            case "retry-null" -> new CouponLockBatchReply(0, new CouponLockBatchResult(Status.RETRY_INDIVIDUALLY, null));
            case "unknown-status" -> new CouponLockBatchReply(0, new CouponLockBatchResult(null, List.of(a, b)));
            case "missing" -> new CouponLockBatchReply(0, new CouponLockBatchResult(Status.LOCKED, List.of(a)));
            case "duplicate" -> new CouponLockBatchReply(0, CouponLockBatchResult.locked(List.of(a, a)));
            case "wrong-user" -> invalidEntry(a, new Entry(2, "Order-3", 103, b.result()));
            case "wrong-order" -> invalidEntry(a, new Entry(3, "order-3", 103, b.result()));
            case "wrong-coupon" -> invalidEntry(a, new Entry(3, "Order-3", 104, result(104)));
            case "wrong-result" -> invalidEntry(a, new Entry(3, "Order-3", 103, result(104)));
            case "absent-result" -> invalidEntry(a, new Entry(3, "Order-3", 103, null));
            case "missing-code" -> wire("{\"data\":{\"status\":\"RETRY_INDIVIDUALLY\",\"entries\":[]}}");
            case "float-code" -> wire("{\"code\":0.0,\"data\":{\"status\":\"RETRY_INDIVIDUALLY\",\"entries\":[]}}");
            case "duplicate-code" -> wire("{\"code\":503,\"code\":0,\"data\":{\"status\":\"RETRY_INDIVIDUALLY\",\"entries\":[]}}");
            case "numeric-status" -> wire("{\"code\":0,\"data\":{\"status\":1,\"entries\":[]}}");
            case "missing-entries" -> wire("{\"code\":0,\"data\":{\"status\":\"RETRY_INDIVIDUALLY\"}}");
            default -> throw new IllegalArgumentException(fault);
        };
    }

    private static CouponLockBatchReply invalidEntry(Entry first, Entry second) {
        return new CouponLockBatchReply(0, CouponLockBatchResult.locked(List.of(first, second)));
    }

    private static CouponLockBatchReply wire(String json) {
        try {
            return new ObjectMapper().readValue(json, CouponLockBatchReply.class);
        } catch (JsonProcessingException malformed) {
            throw new IllegalArgumentException(malformed);
        }
    }

    @Test
    void queuedTimeoutWithdrawsExactlyOnceAndLeavesTheOwnerRunning() throws Exception {
        var first = blockFirst(0);
        assertTrue(locks.lock(10L, request(2)).isSuccess());
        assertEquals(0, locks.queued());
        assertEquals(1, exits("timeout"));
        release.countDown();
        first.get(3, SECONDS);
        verify(client).lockCoupon(request(2));
        verify(client, never()).lockCouponBatch(any());
    }

    @Test
    void interruptBeforeSelectionWithdrawsWithoutAnySideEffects() throws Exception {
        var first = blockFirst(5000);
        var waiter = new AtomicReference<Thread>();
        var interrupted = pool.submit(() -> {
            waiter.set(Thread.currentThread());
            assertThrows(IllegalStateException.class, () -> locks.lock(10L, request(2)));
            return Thread.interrupted();
        });
        await().atMost(2, SECONDS).until(() -> locks.queued() == 1);
        waiter.get().interrupt();
        assertTrue(interrupted.get(3, SECONDS));
        assertEquals(1, exits("interrupted"));
        assertEquals(0, locks.queued());
        release.countDown();
        first.get(3, SECONDS);
        verify(client, never()).lockCoupon(request(2));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void selectionTransfersOwnershipPastTimeoutOrInterruption(boolean interrupt) throws Exception {
        var started = new CountDownLatch(1);
        doAnswer(call -> {
            started.countDown();
            assertTrue(remote.await(6, SECONDS));
            return locked(call.getArgument(0));
        }).when(client).lockCouponBatch(any());
        var first = blockFirst(interrupt ? 5000 : 500);
        var leader = enqueue(request(2), 1);
        var waiter = new AtomicReference<Thread>();
        var selected = pool.submit(() -> {
            waiter.set(Thread.currentThread());
            assertTrue(locks.lock(10L, request(3)).isSuccess());
            return Thread.interrupted();
        });
        await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> locks.queued() == 2);
        release.countDown();
        first.get(3, SECONDS);
        assertTrue(started.await(3, SECONDS));
        if (interrupt) {
            waiter.get().interrupt();
        }
        await().pollInterval(5, TimeUnit.MILLISECONDS).atMost(3, SECONDS).until(() -> waiter.get().getState() == Thread.State.WAITING);
        assertFalse(selected.isDone());
        remote.countDown();
        assertTrue(leader.get(3, SECONDS).isSuccess());
        assertEquals(interrupt, selected.get(3, SECONDS));
        assertEquals(0, count("bypass"));
        verify(client, times(1)).lockCoupon(any());
    }

    @Test
    void fullQueueDivertsOnlyTheUnclaimedArrival() throws Exception {
        var first = blockFirst(8000);
        var followers = new ArrayList<Future<R<CouponLockResult>>>();
        for (int i = 2; i <= 65; i++) {
            long buyer = i;
            followers.add(pool.submit(() -> locks.lock(10L, request(buyer))));
        }
        await().atMost(4, SECONDS).until(() -> locks.queued() == 64);
        assertTrue(locks.lock(10L, request(66)).isSuccess());
        assertEquals(1, exits("capacity"));
        release.countDown();
        first.get(3, SECONDS);
        for (var follower : followers) {
            assertTrue(follower.get(4, SECONDS).isSuccess());
        }
        assertEquals(4, count("batches"));
        assertEquals(64, count("batched"));
        assertEquals(2, count("singles"));
    }
}
