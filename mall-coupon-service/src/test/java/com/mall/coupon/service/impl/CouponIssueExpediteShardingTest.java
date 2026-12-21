package com.mall.coupon.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.OrderQueryResult;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.feign.OrderFeignClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponIssueExpediteShardingTest {
    private static final String ORDER_ID = "ORD20261220901";

    @AfterEach
    void clearContext() {
        UserContext.clear();
    }

    private static OrderQueryResult validOrder(long userId, long merchantId, String amount) {
        var order = new OrderQueryResult();
        order.setOrderId(ORDER_ID);
        order.setUserId(userId);
        order.setMerchantId(merchantId);
        order.setStatus(0);
        order.setCouponId(null);
        order.setTotalAmount(new BigDecimal(amount));
        return order;
    }

    private static CouponIssueExpediteService createExpedite(IssueShardFixture f, OrderFeignClient orders) {
        return new CouponIssueExpediteService(
                f.issues, f.snapshots, f.delivery, orders, f.counters, true, 2, 8, 2000L, 8);
    }

    @Test
    void expediteDeliversOnceReplaysCleanlyAndRespectsUnauthorizedRequests() throws Exception {
        try (var f = new IssueShardFixture(false)) {
            var orders = mock(OrderFeignClient.class);
            try (var expedite = createExpedite(f, orders)) {
                f.createTemplate(801, 3);
                var accepted = f.ledger.accept(801, 21, "green-1").issue();
                when(orders.getOrder(ORDER_ID, 21L)).thenReturn(R.ok(validOrder(21L, 77L, "20.00")));
                when(orders.getOrder(ORDER_ID, 22L)).thenReturn(R.ok(validOrder(22L, 77L, "20.00")));

                UserContext.set(22L);
                assertEquals(ResultCode.NOT_FOUND.getCode(),
                        assertThrows(BizException.class, () -> expedite.expedite(801L, "green-1", ORDER_ID)).getCode());
                assertEquals(0, f.received(801));
                assertEquals(0, f.copies(801));

                UserContext.set(21L);
                assertEquals(CouponClaimReceipt.of(accepted.claimId(), true), expedite.expedite(801L, "green-1", ORDER_ID));
                f.assertDelivered(f.snapshots.decode(accepted));
                assertEquals(1, f.received(801));
                assertEquals(1, f.copies(801));
                verify(f.holds, times(1)).finish(accepted);

                assertEquals(CouponClaimReceipt.of(accepted.claimId(), true), expedite.expedite(801L, "green-1", ORDER_ID));
                assertEquals(1, f.received(801));
                assertEquals(1, f.copies(801));
                verify(orders, never()).applyCoupon(anyString(), anyLong(), anyLong());
            }
        }
    }

    @Test
    void expediteDoesNotBypassRecoveryLeaseQuarantineOrClockRollback() throws Exception {
        try (var f = new IssueShardFixture(false)) {
            var orders = mock(OrderFeignClient.class);
            var issuer = f.physical.get(0);
            try (var expedite = createExpedite(f, orders)) {
                f.createTemplate(802, 5);
                var leased = f.ledger.accept(802, 21, "leased-1").issue();
                var quarantined = f.ledger.accept(802, 22, "quar-1").issue();
                var shifted = f.ledger.accept(802, 23, "clock-1").issue();

                when(orders.getOrder(ORDER_ID, 21L)).thenReturn(R.ok(validOrder(21L, 77L, "20.00")));
                when(orders.getOrder(ORDER_ID, 22L)).thenReturn(R.ok(validOrder(22L, 77L, "20.00")));
                when(orders.getOrder(ORDER_ID, 23L)).thenReturn(R.ok(validOrder(23L, 77L, "20.00")));

                assertEquals(1, f.issues.expediteClockRetry(802, List.of(leased.claimId())));
                var claimed = f.ledger.lease(16);
                assertEquals(1, claimed.size());
                assertEquals(leased.claimId(), claimed.get(0).claimId());

                UserContext.set(21L);
                assertEquals(CouponClaimReceipt.of(leased.claimId(), false), expedite.expedite(802L, "leased-1", ORDER_ID));
                assertEquals(1, f.issues.find(leased.claimId()).attempts());
                assertEquals(0, f.received(802));

                assertEquals(1, f.issues.recordFailure(quarantined.claimId(), "DATA_CONFLICT"));
                UserContext.set(22L);
                assertEquals(CouponClaimReceipt.of(quarantined.claimId(), false), expedite.expedite(802L, "quar-1", ORDER_ID));
                assertEquals("DATA_CONFLICT", issuer.queryForObject(
                        "SELECT last_failure FROM coupon_claim_issue WHERE claim_id=?", String.class, quarantined.claimId()));
                assertEquals(0, f.received(802));

                issuer.update("UPDATE coupon_claim_issue SET accepted_at=TIMESTAMPADD(SECOND,15,CURRENT_TIMESTAMP(3)) WHERE claim_id=?",
                        shifted.claimId());
                assertEquals(0, f.issues.leaseForExpedite(802L, 23L, "clock-1", shifted.claimId(), 0));
                assertEquals(0, f.issues.find(shifted.claimId()).attempts());
                UserContext.set(23L);
                assertEquals(CouponClaimReceipt.of(shifted.claimId(), false), expedite.expedite(802L, "clock-1", ORDER_ID));
                assertFalse(f.issues.find(shifted.claimId()).delivered());
                assertEquals(0, f.received(802));
                assertEquals(0, f.copies(802));
            }
        }
    }

    @Test
    void releaseExpediteLeaseUsesExactAttemptsBoundedBackoffAndNeverStealsNewLeaseOrQuarantine() throws Exception {
        try (var f = new IssueShardFixture(false)) {
            var issuer = f.physical.get(0);
            f.createTemplate(805, 4);
            var transientRow = f.ledger.accept(805, 21, "rel-1").issue();
            var quarantinedRow = f.ledger.accept(805, 22, "rel-2").issue();

            assertEquals(1, f.issues.leaseForExpedite(805L, 21L, "rel-1", transientRow.claimId(), 0));
            assertEquals(0, f.issues.releaseExpediteLease(805L, 21L, "rel-1", transientRow.claimId(), 1, 2));
            assertEquals(1, f.issues.releaseExpediteLease(805L, 21L, "rel-1", transientRow.claimId(), 0, 2));
            assertEquals(0, f.issues.releaseExpediteLease(805L, 21L, "rel-1", transientRow.claimId(), 0, 4));
            assertEquals(1L, issuer.queryForObject(
                    "SELECT COUNT(*) FROM coupon_claim_issue WHERE claim_id=? AND attempts=1 "
                            + "AND delivered_at IS NULL AND last_failure IS NULL "
                            + "AND retry_at <= CURRENT_TIMESTAMP(3) + INTERVAL '5' SECOND",
                    Long.class, transientRow.claimId()));

            assertEquals(1, f.issues.leaseForExpedite(805L, 22L, "rel-2", quarantinedRow.claimId(), 0));
            assertEquals(1, f.issues.recordFailure(quarantinedRow.claimId(), "DATA_CONFLICT"));
            assertEquals(0, f.issues.releaseExpediteLease(805L, 22L, "rel-2", quarantinedRow.claimId(), 0, 2));
        }
    }

    @Test
    void concurrentKafkaAndExpediteDeliverExactlyOnce() throws Exception {
        try (var f = new IssueShardFixture(false)) {
            var orders = mock(OrderFeignClient.class);
            try (var expedite = createExpedite(f, orders)) {
                f.createTemplate(803, 2);
                var accepted = f.ledger.accept(803, 24, "race-1").issue();
                var message = f.snapshots.decode(accepted);
                when(orders.getOrder(ORDER_ID, 24L)).thenReturn(R.ok(validOrder(24L, 77L, "20.00")));

                var pool = Executors.newFixedThreadPool(2);
                try {
                    var kafkaTask = pool.submit(() -> f.consumer.onIssue(List.of(message)));
                    var greenTask = pool.submit(() -> {
                        UserContext.set(24L);
                        try {
                            return expedite.expedite(803L, "race-1", ORDER_ID);
                        } finally {
                            UserContext.clear();
                        }
                    });
                    kafkaTask.get(5, TimeUnit.SECONDS);
                    var receipt = greenTask.get(5, TimeUnit.SECONDS);
                    assertEquals(CouponClaimReceipt.of(accepted.claimId(), true), receipt);
                    f.assertDelivered(message);
                    assertEquals(1, f.received(803));
                    assertEquals(1, f.copies(803));
                } finally {
                    pool.shutdownNow();
                    assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
                }
            }
        }
    }

    @Test
    void clockRollbackAfterLeaseReschedulesWithoutDroppingPendingRow() throws Exception {
        try (var f = new IssueShardFixture(false)) {
            var issuer = f.physical.get(0);
            f.createTemplate(804, 2);
            var accepted = f.ledger.accept(804, 25, "rollback-1").issue();
            var preLease = f.issues.expediteState(804L, 25L, "rollback-1");
            assertNotNull(preLease);
            assertEquals(1, f.issues.leaseForExpedite(804L, 25L, "rollback-1", accepted.claimId(), 0));
            assertEquals(0, f.issues.leaseForExpedite(804L, 25L, "rollback-1", accepted.claimId(), 0));
            var futureAccepted = Timestamp.valueOf(LocalDateTime.now().plusSeconds(20));
            issuer.update("UPDATE coupon_claim_issue SET accepted_at=? WHERE claim_id=?",
                    futureAccepted, accepted.claimId());

            assertFalse(f.delivery.expediteLeased(preLease.issue()));
            assertEquals(1L, issuer.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE claim_id=? "
                    + "AND delivered_at IS NULL AND retry_at=accepted_at AND attempts=1", Long.class, accepted.claimId()));
            assertEquals(0, f.received(804));
            verify(f.holds, never()).finish(preLease.issue());
        }
    }
}
