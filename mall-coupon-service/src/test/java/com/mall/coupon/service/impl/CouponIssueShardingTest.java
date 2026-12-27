package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.domain.vo.CouponClaimReceipt.State;
import com.mall.coupon.domain.vo.CouponStockReceipt;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.TransientDataAccessResourceException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class CouponIssueShardingTest {
    @Test
    void shardingSphereSeparatesWalletMaterializationFromIssuerConfirmation() throws Exception {
        exercise(false);
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "COUPON_ISSUE_MYSQL_ID", matches = ".+")
    void mysqlPhysicalCommitsAndAcknowledgementLoss() throws Exception {
        exercise(true);
    }

    private void exercise(boolean mysql) throws Exception {
        try (var fixture = new IssueShardFixture(mysql)) {
            exercise(fixture, mysql);
        }
    }

    private void exercise(IssueShardFixture fixture, boolean mysql) throws Exception {
        legacy(fixture, 101, 13, 3, -1, 1, false);
        legacy(fixture, 102, 9, 3, 0, 1, false);
        for (int round = 0; round < 3; round++) {
            legacy(fixture, 200 + round, 13, 3, 0, 2, false);
            legacy(fixture, 300 + round, 13, 3, 1, 1, false);
            legacy(fixture, 400 + round, 13, 1, 1, 1, false);
        }
        legacy(fixture, 501, 13, 1, 0, 1, true);
        legacy(fixture, 502, 13, 1, 1, 1, true);
        legacy(fixture, 503, 13, 1, 0, 2, true);
        mixedReplay(fixture);
        duplicateOwner(fixture);
        concurrentRequests(fixture);
        partialRecovery(fixture);
        walletCommitAckLostBeforeIssuanceConfirmation(fixture);
        ambiguousAcceptance(fixture);
        replayConflict(fixture);
        recoverFromSql(fixture);
        batchAdmission(fixture);
        rejectWithoutHoldingQuota(fixture);
        assertEquals(0, fixture.issues.outstanding());
        assertEquals(0, fixture.issues.oldestMillis());
        assertNull(fixture.issues.sampleBacklog().oldestClaimId());
        stockRecovery(fixture.operations);
        assertEquals(ResultCode.COUPON_TEMPLATE_NOT_FOUND.getCode(), assertThrows(BizException.class,
                () -> fixture.ledger.confirm(999999, List.of(1L))).getCode());
        if (mysql) {
            compareReceiptReads(fixture.ledger);
            compareConfirmationLocks(fixture);
        }
    }

    private void compareConfirmationLocks(IssueShardFixture fixture) {
        var full = new ArrayList<Long>();
        var projected = new ArrayList<Long>();
        for (int pair = 0; pair < 132; pair++) {
            for (int turn = 0; turn < 2; turn++) {
                boolean original = (pair + turn) % 2 == 0;
                long started = System.nanoTime();
                Long id = fixture.tx.commit(() -> original ? fixture.templates.findForPublish(601).getId()
                        : fixture.templates.lockForConfirmation(601));
                long micros = (System.nanoTime() - started) / 1000;
                assertEquals(601L, id);
                if (pair >= 12) {
                    (original ? full : projected).add(micros);
                }
            }
        }
        System.out.printf("CONFIRMATION_LOCK originalUs=%s projectedUs=%s%n", full, projected);
    }

    private void compareReceiptReads(CouponIssueLedger ledger) {
        var issue = ledger.lookup(601, 13, "Buyer-A");
        var expected = issue.receipt();
        assertEquals(State.DELIVERED, expected.state());
        var full = new ArrayList<Long>();
        var projected = new ArrayList<Long>();
        for (int pair = 0; pair < 132; pair++) {
            for (int turn = 0; turn < 2; turn++) {
                boolean original = (pair + turn) % 2 == 0;
                long started = System.nanoTime();
                var receipt = original ? ledger.lookup(601, 13, "Buyer-A").receipt() : ledger.receipt(601, 13, "Buyer-A");
                long micros = (System.nanoTime() - started) / 1000;
                assertEquals(expected, receipt);
                if (pair >= 12) {
                    (original ? full : projected).add(micros);
                }
            }
        }
        System.out.printf("RECEIPT_READ payloadBytes=%d originalUs=%s projectedUs=%s%n",
                issue.payload().getBytes(StandardCharsets.UTF_8).length, full, projected);
    }

    private void stockRecovery(CouponStockOperationMapper operations) {
        var operation = new CouponStockOperationMapper.Operation("78257e98-56bc-480e-b05d-673bebbf4d0b", 604, 918L,
                "ADMIN", null, 3, 2, 5, CouponStockReceipt.State.PENDING);
        assertEquals(1, operations.insert(operation, "stock-A"));
        assertEquals(operation, operations.byRequest(604, "stock-A"));
        assertEquals(1, operations.backlog().pending());
        assertEquals(List.of(new CouponStockOperationMapper.Work(operation.operationId(), 604)), operations.due(16));
        assertEquals(1, operations.lease(operation.operationId()));
        assertEquals(0, operations.lease(operation.operationId()));
        assertTrue(operations.due(16).isEmpty());
        assertEquals(1, operations.applied(operation.operationId()));
        assertEquals(0, operations.backlog().pending());
        assertEquals(CouponStockReceipt.State.APPLIED, operations.byId(operation.operationId()).state());
    }

    private void legacy(IssueShardFixture f, long template, long buyer, int capacity, int failedStore, int nth, boolean after) {
        f.createTemplate(template, capacity);
        var msg = f.message(template, buyer, template + 9_000L);
        if (failedStore < 0) {
            f.consumer.onMessage(List.of(msg));
        } else {
            f.fail(failedStore, nth, after);
            assertThrows(RuntimeException.class, () -> f.consumer.onMessage(List.of(msg)));
            f.assertConsumedFault();
            assertFalse(f.completed.contains(msg.getId()));
            long wallet = failedStore == 1 ? (after ? 1 : 0) : (nth == 2 ? 1 : 0);
            int credited = failedStore == 0 && nth == 2 && after ? 1 : 0;
            assertEquals(wallet, f.copies(template));
            assertEquals(credited, f.received(template));
        }
        for (int round = 0; round < 2; round++) {
            f.consumer.onMessage(List.of(msg));
            assertTrue(f.completed.contains(msg.getId()));
            assertEquals(1, f.copies(template));
            assertEquals(1, f.received(template));
            f.assertDelivered(msg);
            assertEquals(0, f.issues.pending(template));
        }
    }

    private void mixedReplay(IssueShardFixture f) {
        f.createTemplate(510, 8);
        f.createTemplate(511, 2);
        var all = new ArrayList<CouponClaimMessage>();
        for (long index = 0; index < 8; index++) {
            all.add(f.message(510, 40 + index, 6001 + index));
        }
        all.add(f.message(511, 47, 6111));
        all.add(f.message(511, 47, 6112));
        all.add(all.get(0));
        f.fail(1, 1, false);
        assertThrows(RuntimeException.class, () -> f.consumer.onMessage(all));
        f.assertConsumedFault();
        assertEquals(7, f.received(510));
        assertEquals(7, f.copies(510));
        assertEquals(1, f.issues.pending(510));
        assertEquals(2, f.received(511));
        for (int i = 0; i < 10; i++) {
            var message = all.get(i);
            assertEquals(f.issues.find(message.getId()).delivered(), f.completed.contains(message.getId()));
        }
        java.util.Collections.reverse(all);
        f.consumer.onMessage(all);
        f.consumer.onMessage(all);
        all.forEach(f::assertDelivered);
        assertEquals(8, f.received(510));
        assertEquals(8, f.copies(510));
        assertEquals(2, f.received(511));
        assertEquals(2, f.copies(511));
    }

    private void partialRecovery(IssueShardFixture f) {
        f.createTemplate(512, 3);
        var failed = f.ledger.accept(512, 13, "failed").issue();
        var sibling = f.ledger.accept(512, 21, "sibling").issue();
        var healthy = f.ledger.accept(512, 9, "healthy").issue();
        var batch = List.of(failed, sibling, healthy);
        f.fail(1, 1, false);
        assertThrows(RuntimeException.class, () -> f.delivery.recover(batch));
        f.assertConsumedFault();
        assertEquals(1, f.received(512));
        assertEquals(1, f.copies(512));
        assertEquals(2, f.issues.pending(512));
        f.assertDelivered(f.snapshots.decode(healthy));
        verify(f.holds).finish(healthy);
        verify(f.holds, org.mockito.Mockito.never()).finish(failed);
        verify(f.holds, org.mockito.Mockito.never()).finish(sibling);
        f.consumer.onIssue(batch.stream().map(f.snapshots::decode).toList());
        f.delivery.recover(batch);
        assertEquals(3, f.received(512));
        assertEquals(3, f.copies(512));
        assertEquals(0, f.issues.pending(512));
    }

    public static void verifyPhysicalRouting(int port, String serverId, String password) throws Exception {
        try (var fixture = new IssueShardFixture(port, serverId, "root", password)) {
            new CouponIssueShardingTest().exercise(fixture, true);
        }
    }

    private static void walletCommitAckLostBeforeIssuanceConfirmation(IssueShardFixture f) {
        long template = 691;
        f.createTemplate(template, 10);
        var batch = java.util.stream.LongStream.range(0, 10)
                .map(i -> 13 + 8 * i)
                .mapToObj(user -> f.ledger.accept(template, user, "replay-" + user).issue())
                .toList();
        var messages = batch.stream().map(f.snapshots::decode).toList();
        assertEquals(10, batch.stream().map(row -> row.claimId()).distinct().count());
        f.fail(1, 1, true);
        assertThrows(RuntimeException.class, () -> f.delivery.recover(batch));
        f.assertConsumedFault();
        assertEquals(10, f.copies(template));
        assertEquals(0, f.received(template));
        assertEquals(10, f.issues.pending(template));
        for (var row : batch) {
            var receipt = f.ledger.receipt(template, row.userId(), row.requestKey());
            assertEquals(State.PENDING, receipt.state());
            assertEquals(Long.toString(row.claimId()), receipt.claimId());
        }
        var reused = f.counters.get("mall.coupon.issue.wallet.snapshot").tag("source", "verified").counter();
        double prior = reused.count();
        f.consumer.onIssue(messages.subList(0, 3));
        assertEquals(prior + 3, reused.count());
        assertEquals(3, f.received(template));
        assertEquals(7, f.issues.pending(template));
        assertEquals(10, f.copies(template));
        f.delivery.recover(batch);
        assertEquals(10, f.received(template));
        assertEquals(0, f.issues.pending(template));
        assertEquals(10, f.copies(template));
        f.consumer.onIssue(messages);
        f.delivery.recover(batch);
        for (var row : batch) {
            var receipt = f.ledger.receipt(template, row.userId(), row.requestKey());
            assertEquals(State.DELIVERED, receipt.state());
            assertEquals(Long.toString(row.claimId()), receipt.userCouponId());
            var repeated = f.ledger.accept(template, row.userId(), row.requestKey());
            assertFalse(repeated.created());
            assertEquals(row.claimId(), repeated.issue().claimId());
            f.assertDelivered(f.snapshots.decode(row));
        }
        assertEquals(10, f.received(template));
        assertEquals(10, f.copies(template));
        assertEquals(0, f.issues.pending(template));
    }

    private void duplicateOwner(IssueShardFixture f) {
        f.createTemplate(513, 2);
        var original = f.message(513, 9, 6120);
        var forged = f.message(513, 13, 6120);
        assertThrows(DataIntegrityViolationException.class, () -> f.consumer.onMessage(List.of(original, forged)));
        f.assertDelivered(original);
        assertEquals(1, f.received(513));
        assertEquals(1, f.copies(513));
    }

    private void concurrentRequests(IssueShardFixture f) throws Exception {
        f.createTemplate(601, 4);
        assertNull(f.ledger.lookup(601, 13, "Buyer-A"));
        var gate = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(4);
        try {
            var calls = new ArrayList<java.util.concurrent.Future<CouponIssueLedger.Acceptance>>();
            for (int i = 0; i < 4; i++) {
                calls.add(pool.submit(() -> {
                    gate.await(5, TimeUnit.SECONDS);
                    return f.ledger.accept(601, 13, "Buyer-A");
                }));
            }
            gate.countDown();
            int created = 0;
            var keys = new java.util.HashSet<Long>();
            for (var call : calls) {
                var answer = call.get(15, TimeUnit.SECONDS);
                created += answer.created() ? 1 : 0;
                keys.add(answer.issue().claimId());
                assertEquals(State.PENDING, answer.issue().receipt().state());
            }
            assertEquals(1, keys.size());
            assertEquals(1, created);
            verify(f.holds, times(1)).reserve(any(), anyInt(), anyLong());
            var same = f.ledger.lookup(601, 13, "Buyer-A");
            assertEquals(same.receipt(), f.ledger.receipt(601, 13, "Buyer-A"));
            assertEquals(State.PENDING, f.ledger.receipt(601, 13, "Buyer-A").state());
            assertNull(f.ledger.receipt(601, 13, "buyer-A"));
            assertNull(f.ledger.receipt(601, 12, "Buyer-A"));
            assertNull(f.ledger.receipt(602, 13, "Buyer-A"));
            var second = f.ledger.accept(601, 13, "buyer-A");
            var other = f.ledger.accept(601, 12, "Buyer-A");
            assertTrue(second.created() && other.created());
            assertEquals(3, f.issues.pending(601));
            assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(),
                    assertThrows(BizException.class, () -> f.ledger.accept(601, 13, "third")).getCode());
            var input = List.of(f.snapshots.decode(same), f.snapshots.decode(other.issue()), f.snapshots.decode(second.issue()));
            List<Callable<Void>> work = List.of(() -> {
                f.consumer.onIssue(input);
                return null;
            }, () -> {
                f.delivery.recover(List.of(same, second.issue(), other.issue()));
                return null;
            });
            for (var call : pool.invokeAll(work, 20, TimeUnit.SECONDS)) {
                call.get();
            }
            assertEquals(3, f.received(601));
            assertEquals(3, f.copies(601));
            assertEquals(State.DELIVERED, f.ledger.receipt(601, 13, "Buyer-A").state());
            assertEquals(same.receipt().claimId(), f.ledger.receipt(601, 13, "Buyer-A").claimId());
            input.forEach(f::assertDelivered);
            f.physical.get(0).update("UPDATE coupon_template SET status=2 WHERE id=601");
            assertEquals(State.DELIVERED, f.ledger.accept(601, 13, "Buyer-A").issue().receipt().state());
            assertEquals(ResultCode.COUPON_ENDED.getCode(),
                    assertThrows(BizException.class, () -> f.ledger.accept(601, 12, "later")).getCode());
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private void ambiguousAcceptance(IssueShardFixture f) {
        f.createTemplate(602, 1);
        f.fail(0, 1, true);
        assertThrows(RuntimeException.class, () -> f.ledger.accept(602, 13, "retry"));
        f.assertConsumedFault();
        var retry = f.ledger.accept(602, 13, "retry");
        assertFalse(retry.created());
        assertEquals(1, f.issues.pending(602));
        assertEquals(ResultCode.COUPON_SOLD_OUT.getCode(),
                assertThrows(BizException.class, () -> f.ledger.accept(602, 21, "other")).getCode());
        var message = f.snapshots.decode(retry.issue());
        f.consumer.onIssue(List.of(message));
        f.assertDelivered(message);
        assertEquals(1, f.received(602));
        assertEquals(1, f.copies(602));
    }

    private void replayConflict(IssueShardFixture f) {
        f.createTemplate(603, 2);
        var first = f.ledger.accept(603, 13, "first").issue();
        var valid = f.ledger.accept(603, 9, "second").issue();
        var bad = f.snapshots.decode(first);
        bad.setMerchantId(101L);
        assertThrows(DataIntegrityViolationException.class,
                () -> f.consumer.onIssue(List.of(bad, f.snapshots.decode(valid))));
        assertEquals(1, f.received(603));
        assertEquals(1, f.issues.pending(603));
        assertFalse(f.issues.find(first.claimId()).delivered());
        f.consumer.onIssue(List.of(f.snapshots.decode(first)));
        assertEquals(2, f.received(603));
        assertEquals(2, f.copies(603));
    }

    private void recoverFromSql(IssueShardFixture f) {
        f.createTemplate(604, 5);
        assertEquals(new CouponIssueMapper.Quota(0, 0, null), f.issues.quota(604, 22, "unpublished"));
        var saved = f.ledger.accept(604, 22, "unpublished").issue();
        assertEquals(new CouponIssueMapper.Quota(1, 1, saved.claimId()), f.issues.quota(604, 22, "unpublished"));
        assertEquals(new CouponIssueMapper.Quota(1, 1, null), f.issues.quota(604, 22, "UNPUBLISHED"));
        assertEquals(new CouponIssueMapper.Quota(1, 0, null), f.issues.quota(604, 23, "unpublished"));
        assertEquals(0, f.copies(604));
        assertEquals(0, f.issues.expediteClockRetry(605, List.of(saved.claimId())));
        assertEquals(1, f.issues.expediteClockRetry(604, List.of(saved.claimId())));
        assertEquals(0, f.issues.expediteClockRetry(604, List.of(saved.claimId())));
        assertEquals(1L, f.physical.get(0).queryForObject("SELECT COUNT(*) FROM coupon_claim_issue "
                + "WHERE claim_id=? AND retry_at=accepted_at AND delivered_at IS NULL", Long.class, saved.claimId()));
        var claimed = f.ledger.lease(32);
        assertEquals(1, claimed.size());
        assertEquals(saved.claimId(), claimed.get(0).claimId());
        assertTrue(f.ledger.lease(32).isEmpty());
        assertEquals(0, f.issues.expediteClockRetry(604, List.of(saved.claimId())));
        doThrow(new IllegalStateException("cache unavailable")).doNothing().when(f.cache).evictIssuedWallet(22L);
        assertThrows(IllegalStateException.class, () -> f.delivery.recover(claimed));
        assertEquals(1, f.copies(604));
        assertEquals(0, f.received(604));
        assertEquals(1, f.issues.pending(604));
        assertTrue(f.issues.oldestMillis() >= 0);
        var backlog = f.issues.sampleBacklog();
        assertEquals(saved.claimId(), backlog.oldestClaimId());
        assertTrue(backlog.sampleEndAgeMillis() >= 0);
        var issuer = f.physical.get(0);
        var accepted = issuer.queryForObject("SELECT accepted_at FROM coupon_claim_issue WHERE claim_id=?",
                java.sql.Timestamp.class, saved.claimId());
        issuer.update("UPDATE coupon_claim_issue SET accepted_at=TIMESTAMPADD(SECOND,10,CURRENT_TIMESTAMP(3)) WHERE claim_id=?",
                saved.claimId());
        assertThrows(TransientDataAccessResourceException.class, () -> f.delivery.recover(claimed));
        assertEquals(0, f.issues.rescheduleLeasedClockRetry(605, claimed));
        f.delivery.recoverLeased(claimed);
        assertEquals(1L, issuer.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE claim_id=? "
                + "AND retry_at=accepted_at AND attempts=1", Long.class, saved.claimId()));
        assertEquals(0, f.issues.rescheduleLeasedClockRetry(604, claimed));
        assertTrue(f.ledger.lease(32).isEmpty());
        assertEquals(1, f.copies(604));
        assertEquals(0, f.received(604));
        assertEquals(1L, issuer.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE claim_id=? "
                + "AND delivered_at IS NULL AND retry_at IS NOT NULL AND last_failure IS NULL", Long.class, saved.claimId()));
        assertTrue(f.counters.get("mall.coupon.issue.operations").tag("outcome", "confirmation_clock_deferred")
                .counter().count() >= 1);
        issuer.update("UPDATE coupon_claim_issue SET accepted_at=?,retry_at=? WHERE claim_id=?", accepted, accepted, saved.claimId());
        var reclaimed = f.ledger.lease(32);
        assertEquals(1, reclaimed.size());
        assertEquals(1, reclaimed.get(0).attempts());
        assertEquals(0, f.issues.rescheduleLeasedClockRetry(604, claimed));
        assertTrue(f.ledger.lease(32).isEmpty());
        f.delivery.recoverLeased(reclaimed);
        assertEquals(0, f.issues.rescheduleLeasedClockRetry(604, reclaimed));
        f.delivery.recover(claimed);
        f.assertDelivered(f.snapshots.decode(saved));
        assertEquals(1L, issuer.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE claim_id=? "
                + "AND delivered_at>=accepted_at AND retry_at IS NULL", Long.class, saved.claimId()));
        assertEquals(1, f.received(604));
        assertEquals(1, f.copies(604));
        assertEquals(2, f.issues.find(saved.claimId()).attempts());
        assertEquals(new CouponIssueMapper.Quota(0, 1, saved.claimId()), f.issues.quota(604, 22, "unpublished"));
    }

    private void batchAdmission(IssueShardFixture f) {
        f.createTemplate(606, 4);
        var first = new Request(9, "A", "origin-a");
        var duplicate = new Request(9, "A", "retry");
        var other = new Request(13, "A", "origin-b");
        var lower = new Request(9, "a", "origin-c");
        var excess = new Request(9, "third", "excess");
        var requests = List.of(first, duplicate, other, lower, excess);
        var outcomes = f.ledger.acceptBatch(606, requests);
        var initial = outcomes.get(0).result();
        assertTrue(initial.created());
        assertFalse(outcomes.get(1).result().created());
        assertEquals(initial.issue(), outcomes.get(1).result().issue());
        assertEquals("origin-a", f.snapshots.decode(initial.issue()).getOriginTraceId());
        assertEquals("origin-b", outcomes.get(2).result().issue().traceId());
        assertEquals(2, outcomes.get(3).result().issue().userOrdinal());
        assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), assertThrows(BizException.class, outcomes.get(4)::result).getCode());
        assertEquals(3, f.issues.pending(606));
        var last = new Request(13, "last", "origin-d");
        f.fail(0, 1, true);
        var lost = f.ledger.acceptBatch(606, List.of(first, last));
        f.assertConsumedFault();
        assertEquals(initial.issue().claimId(), lost.get(0).result().issue().claimId());
        assertFalse(lost.get(0).result().created());
        assertThrows(RuntimeException.class, lost.get(1)::result);
        assertEquals(4, f.issues.pending(606));
        var replay = f.ledger.acceptBatch(606, List.of(last, other, lower, first, new Request(21, "more", "over")));
        assertEquals(ResultCode.COUPON_SOLD_OUT.getCode(), assertThrows(BizException.class, replay.get(4)::result).getCode());
        var committed = replay.subList(0, 4).stream().map(CouponIssueLedger.Outcome::result).toList();
        assertTrue(committed.stream().noneMatch(CouponIssueLedger.Acceptance::created));
        var messages = committed.stream().map(entry -> f.snapshots.decode(entry.issue())).toList();
        var issuer = f.physical.get(0);
        long shifted = messages.get(0).getId();
        var original = issuer.queryForObject("SELECT accepted_at FROM coupon_claim_issue WHERE claim_id=?",
                java.sql.Timestamp.class, shifted);
        issuer.update("UPDATE coupon_claim_issue SET accepted_at=TIMESTAMPADD(MINUTE,1,CURRENT_TIMESTAMP(3)), "
                + "retry_at=TIMESTAMPADD(MINUTE,2,CURRENT_TIMESTAMP(3)) WHERE claim_id=?", shifted);
        f.consumer.onIssue(messages.subList(0, 2));
        assertEquals(2, f.copies(606));
        assertEquals(0, f.received(606));
        assertEquals(4, f.issues.pending(606));
        assertEquals(2L, issuer.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE template_id=606 "
                + "AND user_id=13 AND retry_at=accepted_at AND attempts=0 AND delivered_at IS NULL", Long.class));
        issuer.update("UPDATE coupon_claim_issue SET accepted_at=?,retry_at=? WHERE claim_id=?", original, original, shifted);
        var due = f.ledger.lease(32).stream().filter(row -> row.templateId() == 606 && row.userId() == 13).toList();
        assertEquals(2, due.size());
        f.delivery.recover(due);
        assertEquals(2, f.received(606));
        assertEquals(2, f.copies(606));
        f.consumer.onIssue(messages);
        f.consumer.onIssue(messages);
        messages.forEach(f::assertDelivered);
        assertEquals(4, f.received(606));
        assertEquals(4, f.copies(606));
        assertEquals(0, f.issues.pending(606));
    }

    private void rejectWithoutHoldingQuota(IssueShardFixture f) {
        f.createTemplate(605, 2);
        doThrow(new BizException(ResultCode.COUPON_SOLD_OUT)).when(f.holds).reserve(any(), anyInt(), anyLong());
        assertThrows(BizException.class, () -> f.ledger.accept(605, 13, "rejected"));
        assertNull(f.ledger.lookup(605, 13, "rejected"));
        assertEquals(0, f.issues.pending(605));
        assertEquals(0, f.received(605));
        assertEquals(0, f.copies(605));
    }
}
