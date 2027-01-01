package com.mall.coupon.service.impl;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.controller.CouponAsyncAdmissionController;
import com.mall.coupon.controller.CouponController;
import com.mall.coupon.controller.CouponDeliveryController;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.CouponService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class CouponDeliverySignalsTest {
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final CouponIssueRequests requests = mock();
    private final CouponClaimReceipt pending = CouponClaimReceipt.of(7, false);
    private final CouponClaimReceipt delivered = CouponClaimReceipt.of(7, true);
    private final CouponDeliverySignals signals = new CouponDeliverySignals(meters, 2, 5000L);
    private final CouponDeliveryController controller = new CouponDeliveryController(requests, signals);

    @AfterEach
    void clear() {
        UserContext.clear();
        meters.close();
    }

    @Test
    void committedWalletBatchPreservesIdentitiesAndReplayCannotSignalTwice() {
        var first = new RedisCouponGrants.Grant(23, "first", 7, java.time.LocalDateTime.of(2026, 1, 1, 0, 0));
        var other = new RedisCouponGrants.Grant(24, "second", 8, first.allocatedAt());
        var waiter = signals.await(41, 23, pending).toCompletableFuture();
        signals.afterWalletCommit(42, List.of(first));
        assertFalse(waiter.isDone());
        signals.afterWalletCommit(41, List.of(other, first));
        assertEquals(delivered, waiter.getNow(null));
        assertTrue(signals.confirmed(41, 23, 7, "first"));
        assertTrue(signals.confirmed(41, 24, 8, "second"));
        assertFalse(signals.confirmed(41, 23, 7, "second"));
        assertFalse(signals.confirmed(41, 24, 7, "first"));
        signals.afterWalletCommit(41, List.of(first));
        assertEquals(1, count("notified"));
    }

    @Test
    void onlyExactBuyerClaimAndTemplateAfterCompleteCreditCanAdvanceReceipt() throws Exception {
        var first = signals.await(41, 23, pending).toCompletableFuture();
        assertEquals(pending, signals.await(41, 23, pending).toCompletableFuture().getNow(null));
        signals.afterConfirmation(List.of(row(42, 23, 7), row(41, 24, 7), row(41, 23, 8)), 3);
        assertFalse(first.isDone());
        signals.afterConfirmation(List.of(row(41, 23, 7), row(41, 23, 8)), 1);
        assertFalse(first.isDone());
        signals.afterConfirmation(List.of(row(41, 23, 7)), 1);
        assertEquals(delivered, first.get(1, TimeUnit.SECONDS));
        signals.afterConfirmation(List.of(row(41, 23, 7)), 1);
        assertEquals(1, count("notified"));
        assertEquals(1, count("direct"));
        assertEquals(1, observed(meters, "duplicate"));
        assertEquals(0, waiting());
    }

    @Test
    void cancellationAndSaturationDoNotLoseOriginalReceiptOrReleasePeers() {
        var a = signals.await(41, 23, pending).toCompletableFuture();
        var b = signals.await(41, 24, CouponClaimReceipt.of(8, false)).toCompletableFuture();
        assertEquals(2, waiting());
        assertEquals(pending, signals.await(42, 23, pending).toCompletableFuture().getNow(null));
        assertEquals(delivered, signals.await(41, 23, delivered).toCompletableFuture().getNow(null));
        assertTrue(a.cancel(false));
        assertEquals(1, observed(meters, "saturated"));
        assertEquals(1, waiting());
        var retry = signals.await(41, 23, pending).toCompletableFuture();
        signals.afterConfirmation(List.of(row(41, 23, 7)), 1);
        assertEquals(delivered, retry.getNow(null));
        assertFalse(b.isDone());
        assertTrue(b.cancel(false));
        assertEquals(0, waiting());
    }

    @Test
    void expeditedAndOrdinaryReceiptsShareBoundedSlotsWithoutSharingOutcomesOrKeys() {
        long started = System.nanoTime();
        long budget = TimeUnit.SECONDS.toNanos(5);
        var first = signals.awaitPending(41, 23, pending, started, budget).orElseThrow();
        assertTrue(signals.awaitPending(41, 23, pending, started, budget).isEmpty());
        assertTrue(signals.awaitPending(41, 23, delivered, started, budget).isEmpty());
        var ordinary = signals.await(42, 23, pending).toCompletableFuture();
        assertEquals(2, waiting());
        assertTrue(signals.awaitPending(41, 24, pending, started, budget).isEmpty());
        signals.afterConfirmation(List.of(row(42, 23, 7), row(41, 24, 7), row(41, 23, 8)), 3);
        assertEquals(delivered, ordinary.getNow(null));
        assertFalse(first.isDone());
        signals.afterConfirmation(List.of(row(41, 23, 7), row(41, 23, 8)), 1);
        assertFalse(first.isDone());
        assertTrue(first.cancel(false));
        var retry = signals.awaitPending(41, 23, pending, started, budget).orElseThrow();
        signals.afterConfirmation(List.of(row(41, 23, 7)), 1);
        assertEquals(delivered, retry.getNow(null));
        assertEquals(0, waiting());
        assertEquals(1, count("notified"));
        assertEquals(0, count("direct"));
        assertEquals(0, count("timeout"));
    }

    @Test
    void expeditedSignalIsValidOnlyInsideOriginalRequestWindowEvenWithGraceOrDelayedTimeout() {
        var now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
        var arm = new CouponDeliverySignals(meters, 2, 100, 100, now::get, true);
        long budget = TimeUnit.MILLISECONDS.toNanos(120);
        var event = List.of(row(41, 23, 7));
        arm.afterConfirmation(event, 1);
        long started = now.incrementAndGet();
        var stale = arm.awaitPending(41, 23, pending, started, budget).orElseThrow();
        assertFalse(stale.isDone());
        assertTrue(stale.cancel(false));
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(90));
        arm.afterConfirmation(event, 1);
        assertEquals(delivered, arm.awaitPending(41, 23, pending, started, budget).orElseThrow().getNow(null));
        now.set(started + budget);
        assertTrue(arm.awaitPending(41, 23, pending, started, budget).isEmpty());
        long next = now.incrementAndGet();
        var late = arm.awaitPending(41, 23, pending, next, budget).orElseThrow();
        now.addAndGet(budget);
        arm.afterConfirmation(event, 1);
        assertEquals(pending, late.getNow(null));
        assertEquals(0, meters.get("mall.coupon.issue.receipt.grace.selected").counter().count());
        assertEquals(0, meters.get("mall.coupon.issue.receipt.grace.extended").counter().count());
        assertEquals(0, count("notified"));
        assertEquals(0, count("timeout"));
    }

    @Test
    void lostLocalSignalConsumesOnlyRemainingTimeAndLateCreditCannotRewriteReturnedReceipt() throws Exception {
        var now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
        var local = new CouponDeliverySignals(meters, 1, 5000, 100, now::get);
        long budget = TimeUnit.SECONDS.toNanos(5);
        long started = now.get() - budget + TimeUnit.MILLISECONDS.toNanos(5);
        var reply = local.awaitPending(41, 23, pending, started, budget).orElseThrow();
        var event = List.of(row(41, 23, 7));
        signals.afterConfirmation(event, 1);
        assertEquals(pending, reply.get(2, TimeUnit.SECONDS));
        now.incrementAndGet();
        local.afterConfirmation(event, 1);
        assertEquals(pending, reply.getNow(null));
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2)).until(() ->
                local.awaitPending(41, 23, pending, now.get(), budget).map(retry -> retry.cancel(false)).orElse(false));
    }

    private double observed(SimpleMeterRegistry registry, String reason) {
        return registry.get("mall.coupon.issue.receipt.signal").tag("reason", reason).counter().count();
    }

    @Test
    void registrationCanObserveOnlyAnExactFullConfirmationDuringTheRequest() {
        var now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
        var arm = new CouponDeliverySignals(meters, 4, 5000, 0, now::get);
        long started = now.get();
        now.incrementAndGet();
        arm.afterConfirmation(List.of(row(42, 23, 7), row(41, 24, 7), row(41, 23, 8)), 3);
        arm.afterConfirmation(List.of(row(41, 23, 7), row(41, 24, 8)), 1);
        var before = arm.awaitSince(41, 23, pending, started).toCompletableFuture();
        assertFalse(before.isDone());
        assertTrue(before.cancel(false));
        arm.afterConfirmation(List.of(row(41, 23, 7)), 1);
        var response = arm.awaitSince(41, 23, pending, started).toCompletableFuture();
        assertEquals(delivered, response.getNow(null));
        assertEquals(1, observed(meters, "early"));
        assertEquals(1, observed(meters, "cancelled"));
        assertEquals(0, count("timeout"));
        assertEquals(1, count("notified"));
        now.incrementAndGet();
        var newCall = arm.awaitSince(41, 23, pending, now.get()).toCompletableFuture();
        assertFalse(newCall.isDone());
        assertTrue(newCall.cancel(false));
        now.addAndGet(TimeUnit.SECONDS.toNanos(3));
        var stale = arm.awaitSince(41, 23, pending, started).toCompletableFuture();
        assertFalse(stale.isDone());
        assertTrue(stale.cancel(false));
    }

    @Test
    void lateConfirmationIsCountedOnceAndNeverChangesATimedOutReceipt() throws Exception {
        var now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
        var arm = new CouponDeliverySignals(meters, 4, 2, 0, now::get);
        for (int delay : List.of(150, 151, 6000)) {
            var original = CouponClaimReceipt.of(delay, false);
            var answer = arm.await(41, 23, original).toCompletableFuture();
            assertEquals(original, answer.get(2, TimeUnit.SECONDS));
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2))
                    .until(() -> count("timeout") == (delay == 150 ? 1 : delay == 151 ? 2 : 3));
            now.addAndGet(TimeUnit.MILLISECONDS.toNanos(delay));
            var event = List.of(row(41, 23, delay));
            arm.afterConfirmation(event, 1);
            arm.afterConfirmation(event, 1);
            assertEquals(original, answer.getNow(null));
        }
        assertEquals(1, observed(meters, "late_near"));
        assertEquals(1, observed(meters, "late_far"));
        assertEquals(0, observed(meters, "early"));
    }

    @Test
    void controllerReturnsCommittedReceiptIfKafkaCompletesInsideAdmission() {
        UserContext.set(23L);
        when(requests.accept(41, "fast")).thenAnswer(invocation -> {
            signals.afterConfirmation(List.of(row(41, 23, 7)), 1);
            return pending;
        });
        var reply = assertInstanceOf(R.class, controller.request(41, "2", "fast"));
        assertEquals(delivered, reply.getData());
        assertEquals(1, observed(meters, "early"));
        assertEquals(0, waiting());
    }

    @Test
    void timeoutOrMissedNotificationReturnsPendingAndNextLookupCanRecover() throws Exception {
        var bounded = new CouponDeliverySignals(meters, 1, 1);
        var event = List.of(row(41, 23, 7));
        bounded.afterConfirmation(event, 1);
        var response = bounded.await(41, 23, pending).toCompletableFuture();
        assertEquals(pending, response.get(2, TimeUnit.SECONDS));
        bounded.afterConfirmation(event, 1);
        assertEquals(pending, response.getNow(null));
        assertEquals(delivered, bounded.await(41, 23, delivered).toCompletableFuture().getNow(null));
    }

    @Test
    void exactOptInUsesExistingAdmissionWithoutDuplicatingClaimsOrChangingLegacyRequests() throws Exception {
        var ordinary = new CouponController(mock(CouponService.class), requests);
        var mvc = MockMvcBuilders.standaloneSetup(ordinary, controller).build();
        String path = "/api/coupon/claim/41/requests";
        UserContext.set(23L);
        when(requests.accept(41, "action")).thenReturn(pending);
        mvc.perform(post(path).accept("application/json").header("Idempotency-Key", "action"))
                .andExpect(status().isOk()).andExpect(request().asyncNotStarted())
                .andExpect(jsonPath("$.data.state").value("PENDING"));
        var response = mvc.perform(post(path).accept("application/json").param("awaitDelivery", "true").param("receiptVersion", "2")
                        .header("Idempotency-Key", "action"))
                .andExpect(request().asyncStarted()).andReturn();
        UserContext.clear();
        signals.afterConfirmation(List.of(row(41, 23, 7)), 1);
        mvc.perform(asyncDispatch(response)).andExpect(status().isOk())
                .andExpect(jsonPath("$.data.state").value("DELIVERED"))
                .andExpect(jsonPath("$.data.claimId").value("7"))
                .andExpect(jsonPath("$.data.userCouponId").value("7"));
        verify(requests, times(2)).accept(41, "action");
    }

    @Test
    void asynchronousMappingStillWaitsForPersistenceAndUsesTheOriginalBuyerForDelivery() throws Exception {
        var ordinary = new CouponController(mock(CouponService.class), requests);
        var mvc = MockMvcBuilders.standaloneSetup(ordinary, controller, new CouponAsyncAdmissionController(requests)).build();
        String path = "/api/coupon/claim/41/requests";
        UserContext.set(23L);
        var direct = new CompletableFuture<CouponClaimReceipt>();
        var deferred = new CompletableFuture<CouponClaimReceipt>();
        when(requests.asynchronous()).thenReturn(true);
        when(requests.acceptAsync(41, "one")).thenReturn(direct);
        when(requests.acceptAsync(41, "two")).thenReturn(deferred);
        var a = mvc.perform(post(path).accept("application/json").param("receiptVersion", "2").header("Idempotency-Key", "one"))
                .andExpect(request().asyncStarted()).andReturn();
        var b = mvc.perform(post(path).accept("application/json").param("awaitDelivery", "true").header("Idempotency-Key", "two"))
                .andExpect(request().asyncStarted()).andReturn();
        UserContext.clear();
        assertEquals(0, waiting());
        direct.complete(pending);
        deferred.complete(pending);
        assertEquals(1, waiting());
        signals.afterConfirmation(List.of(row(41, 23, 7)), 1);
        mvc.perform(asyncDispatch(a)).andExpect(status().isOk()).andExpect(jsonPath("$.data.state").value("PENDING"));
        mvc.perform(asyncDispatch(b)).andExpect(status().isOk()).andExpect(jsonPath("$.data.state").value("DELIVERED"));
        assertEquals(0, waiting());
    }

    @Test
    void invalidVersionOrMissingIdentityNeverEntersAdmission() {
        var active = new CouponDeliveryController(requests, new CouponDeliverySignals(meters));
        assertThrows(BizException.class, () -> active.request(41, "2", "action"));
        UserContext.set(23L);
        assertThrows(BizException.class, () -> active.request(41, "1", "action"));
        verifyNoInteractions(requests);
    }

    @Test
    void extraNotificationTimeIsOptInAndCannotReplaceTheOtherHalfOfTheWaitingSlots() {
        var registry = new SimpleMeterRegistry();
        try {
            var service = new CouponDeliverySignals(registry, 2, 100L, 100, System::nanoTime, true);
            assertEquals(350, registry.get("mall.coupon.issue.receipt.grace.deadline.ms").gauge().value());
            assertEquals(350, service.notificationBudgetMillis(0));
            assertEquals(200, service.notificationBudgetMillis(TimeUnit.MILLISECONDS.toNanos(150)));
            assertEquals(100, service.notificationBudgetMillis(TimeUnit.MILLISECONDS.toNanos(250)));
            assertEquals(100, service.notificationBudgetMillis(Long.MAX_VALUE));
            var longer = service.await(41, 23, pending, 0).toCompletableFuture();
            var basic = service.await(41, 24, CouponClaimReceipt.of(8L, false), 0).toCompletableFuture();
            var grace = registry.get("mall.coupon.issue.receipt.grace.waiting").gauge();
            assertEquals(1, grace.value());
            assertEquals(2, registry.get("mall.coupon.issue.receipt.waiting").gauge().value());
            service.afterConfirmation(List.of(row(41, 24, 8)), 1);
            assertEquals(CouponClaimReceipt.of(8L, true), basic.join());
            assertFalse(longer.isDone());
            longer.cancel(false);
            assertEquals(0, grace.value());
            assertEquals(0, registry.get("mall.coupon.issue.receipt.waiting").gauge().value());
        } finally {
            registry.close();
        }
        assertEquals(250, meters.get("mall.coupon.issue.receipt.grace.deadline.ms").gauge().value());
    }

    @Test
    void graceIsBoundedByAdmissionTimeAndLeavesRoomForOriginalWaiters() {
        var registry = new SimpleMeterRegistry();
        try {
            var arm = new CouponDeliverySignals(registry, 2, 100L, 100);
            assertEquals(250L, arm.notificationBudgetMillis(0));
            assertEquals(190L, arm.notificationBudgetMillis(TimeUnit.MILLISECONDS.toNanos(60)));
            assertEquals(100L, arm.notificationBudgetMillis(TimeUnit.MILLISECONDS.toNanos(150)));
            assertEquals(100L, arm.notificationBudgetMillis(Long.MAX_VALUE));
            var grace = registry.get("mall.coupon.issue.receipt.grace.waiting").gauge();
            var first = arm.await(41, 23, pending, 0).toCompletableFuture();
            assertEquals(1, grace.value());
            var second = arm.await(41, 24, CouponClaimReceipt.of(8L, false), 0).toCompletableFuture();
            assertEquals(1, grace.value());
            arm.afterConfirmation(List.of(row(41, 23, 7)), 1);
            assertEquals(delivered, first.getNow(null));
            assertEquals(0, grace.value());
            second.cancel(false);
            var slow = arm.await(41, 25, pending, TimeUnit.SECONDS.toNanos(2)).toCompletableFuture();
            assertEquals(0, grace.value());
            slow.cancel(false);
            var cancelled = arm.await(41, 26, pending, 0).toCompletableFuture();
            cancelled.cancel(false);
            assertEquals(0, grace.value());
            assertEquals(0, registry.get("mall.coupon.issue.receipt.waiting").gauge().value());
            assertEquals(4, registry.get("mall.coupon.issue.receipt.grace.selected").counter().count());
            assertEquals(2, registry.get("mall.coupon.issue.receipt.grace.extended").counter().count());
            assertEquals(1, registry.get("mall.coupon.issue.receipt.grace.delivered").counter().count());
        } finally {
            registry.close();
        }
    }

    @Test
    void graceRolloutRemainsStableAcrossRetriesAndDistributesAcrossBuckets() {
        assertThrows(IllegalArgumentException.class, () -> new CouponDeliverySignals(meters, -1));
        assertThrows(IllegalArgumentException.class, () -> new CouponDeliverySignals(meters, 101));
        assertFalse(CouponDeliverySignals.graceEligible(0, 100));
        int[] selected = new int[8];
        for (long buyer = 510000000L; buyer < 510000200L; buyer++) {
            assertFalse(CouponDeliverySignals.graceEligible(buyer, 0));
            assertTrue(CouponDeliverySignals.graceEligible(buyer, 100));
            if (CouponDeliverySignals.graceEligible(buyer, 50)) {
                selected[Math.floorMod(buyer, 8)]++;
            }
        }
        assertEquals(100, java.util.Arrays.stream(selected).sum());
        for (int count : selected) {
            assertTrue(count == 12 || count == 13);
        }
    }

    private CouponIssue row(long template, long buyer, long claim) {
        return new CouponIssue(claim, template, buyer, null, "action", 1, "{}", "test", 1, false);
    }

    private double count(String outcome) {
        return meters.get("mall.coupon.issue.receipt").tag("outcome", outcome).counter().count();
    }

    private double waiting() {
        return meters.get("mall.coupon.issue.receipt.waiting").gauge().value();
    }
}
