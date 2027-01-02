package com.mall.order.service;

import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.service.LocalPaymentTransactions.ConfirmedCapture;
import com.mall.order.service.LocalPaymentTransactions.PostingAction;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LocalCaptureBatcherTest {
    private final LocalPaymentTransactions tx = mock(LocalPaymentTransactions.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final java.util.concurrent.ExecutorService pool = Executors.newCachedThreadPool();
    private final CountDownLatch start = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private LocalCaptureBatcher batcher = new LocalCaptureBatcher(tx, true, metrics, 5000);

    @Test
    void guardedRolloutSpreadsSequentialBuyersAndKeepsTheSameBuyerOnOneStrategy() {
        for (int percent : List.of(0, 1, 25, 50, 100)) {
            int selected = 0;
            for (long userId = 510000000; userId < 510000100; userId++) {
                boolean guarded = LocalCaptureBatcher.inGuardedCohort(userId, percent);
                assertEquals(guarded, LocalCaptureBatcher.inGuardedCohort(userId, percent));
                if (guarded) {
                    selected++;
                }
            }
            assertEquals(percent, selected);
        }
        assertTrue(LocalCaptureBatcher.inGuardedCohort(Long.MAX_VALUE, 100));
        assertFalse(LocalCaptureBatcher.inGuardedCohort(-1, 100));
        for (var value : List.of("-1", "101")) {
            var env = new MockEnvironment().withProperty("mall.order.payment.guarded-capture-percent", value);
            assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(tx, env, metrics));
        }
    }

    @Test
    void guardedRolloutTimesBothStrategiesAndNeverRetriesUnknownWrites() {
        var env = new MockEnvironment().withProperty("mall.order.payment.guarded-capture-percent", "50");
        var client = new LocalCaptureBatcher(tx, env, metrics);
        var confirmed = new ConfirmedPayment(new BigDecimal("10.00"), null);
        when(tx.tryConfirmedCapture(1L, "fast", confirmed)).thenReturn(true);
        when(tx.tryConfirmedCapture(1L, "lost", confirmed)).thenThrow(new IllegalStateException("unknown commit"));
        when(tx.captureForDelivery(2L, "slow", confirmed)).thenReturn(PostingAction.PUBLISH);
        assertEquals(PostingAction.PUBLISH, client.captureForDelivery(1L, "fast", confirmed));
        assertEquals(PostingAction.PUBLISH, client.captureForDelivery(2L, "slow", confirmed));
        assertThrows(IllegalStateException.class, () -> client.captureForDelivery(1L, "lost", confirmed));
        verify(tx, never()).tryConfirmedCapture(2L, "slow", confirmed);
        verify(tx, never()).captureForDelivery(1L, "lost", confirmed);
        verify(tx, never()).captureForDelivery(1L, "fast", confirmed);
        assertEquals(2, metrics.timer("mall.order.payment.capture.single.duration", "strategy", "guarded").count());
        assertEquals(1, metrics.timer("mall.order.payment.capture.single.duration", "strategy", "locked").count());
    }

    @AfterEach
    void close() throws InterruptedException {
        release.countDown();
        pool.shutdownNow();
        assertTrue(pool.awaitTermination(5, SECONDS));
        metrics.close();
    }

    private Future<?> capture(int i) {
        return pool.submit(() -> batcher.capture(i, "o" + i));
    }

    private Future<?> blockFirst() throws Exception {
        return blockCapture(1, start, release);
    }

    private Future<?> blockCapture(int index, CountDownLatch entered, CountDownLatch unblock) throws InterruptedException {
        doAnswer(invocation -> {
            entered.countDown();
            assertTrue(unblock.await(7, SECONDS));
            return null;
        }).when(tx).capture(index, "o" + index, null);
        var result = capture(index);
        assertTrue(entered.await(3, SECONDS));
        return result;
    }

    private Future<?> enqueue(int index) {
        return enqueue(new Delivery(index, "o" + index), index - 1);
    }

    private Future<?> enqueue(int index, int queued) {
        return enqueue(new Delivery(index, "o" + index), queued);
    }

    private Future<?> enqueue(Delivery delivery, int queued) {
        var next = pool.submit(() -> batcher.capture(delivery.userId(), delivery.orderId()));
        await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == queued);
        return next;
    }

    private double count(String name) {
        return metrics.get("mall.order.payment.capture." + name).counter().count();
    }

    private Future<?> enqueueConfirmed(int index, ConfirmedPayment confirmation, int queued) {
        var next = pool.submit(() -> batcher.captureConfirmed(index, "o" + index, confirmation));
        await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == queued);
        return next;
    }

    @ParameterizedTest
    @ValueSource(strings = {"success", "fallback", "unknown"})
    void confirmedQueuePreservesSnapshotsThroughFallbackAndNeverRetriesAnUnknownCommit(String outcome) throws Exception {
        var first = blockFirst();
        var full = new ConfirmedPayment(new BigDecimal("19.99"), null);
        var reduced = new ConfirmedPayment(new BigDecimal("12.30"), 205L);
        var requests = List.of(new ConfirmedCapture(new Delivery(2, "o2"), full),
                new ConfirmedCapture(new Delivery(3, "o3"), reduced));
        when(tx.captureConfirmedBatch(requests)).thenAnswer(invocation -> {
            if (outcome.equals("unknown")) {
                throw new IllegalStateException("unknown commit");
            }
            return outcome.equals("success");
        });
        var second = enqueueConfirmed(2, full, 1);
        var third = enqueueConfirmed(3, reduced, 2);
        var legacy = enqueue(4);
        var fifth = enqueueConfirmed(5, full, 4);
        release.countDown();
        first.get(2, SECONDS);
        for (var pending : List.of(second, third)) {
            if (outcome.equals("unknown")) {
                assertThrows(ExecutionException.class, () -> pending.get(2, SECONDS));
            } else {
                pending.get(2, SECONDS);
            }
        }
        legacy.get(2, SECONDS);
        fifth.get(2, SECONDS);
        verify(tx).captureConfirmedBatch(requests);
        verify(tx, never()).captureBatch(anyList());
        verify(tx, never()).capture(2, "o2", null);
        verify(tx, never()).capture(3, "o3", null);
        var singles = times(outcome.equals("fallback") ? 1 : 0);
        verify(tx, singles).captureConfirmed(2, "o2", full.payAmount(), null);
        verify(tx, singles).captureConfirmed(3, "o3", reduced.payAmount(), 205L);
        verify(tx).capture(4, "o4", null);
        verify(tx).captureConfirmed(5, "o5", full.payAmount(), null);
        assertEquals(outcome.equals("success") ? 2 : 0, count("batched"));
        assertEquals(outcome.equals("fallback") ? 2 : 0, count("fallback"));
        assertEquals(outcome.equals("unknown") ? 2 : 0, count("failures"));
        assertEquals(0, batcher.queued());
    }

    @Test
    void timedOutConfirmedBuyerCannotBecomeALegacyPayment() throws Exception {
        batcher = new LocalCaptureBatcher(tx, true, metrics, 0);
        var first = blockFirst();
        var expected = new ConfirmedPayment(new BigDecimal("12.30"), 205L);
        batcher.captureConfirmed(2, "o2", expected);
        release.countDown();
        first.get(2, SECONDS);
        verify(tx).captureConfirmed(2, "o2", expected.payAmount(), 205L);
        verify(tx, never()).capture(2, "o2", null);
        assertEquals(1, queueExit("timeout"));
    }

    private double queueExit(String reason) {
        return metrics.get("mall.order.payment.capture.queue.exit").tag("reason", reason).counter().count();
    }

    @Test
    void noExtraWaitForAnIdleBuyerAndOnlyOneBatchForTheRest() throws Exception {
        var first = blockFirst();
        var second = enqueue(2);
        var third = enqueue(3);
        var entered = new CountDownLatch(1);
        var committed = new CountDownLatch(1);
        when(tx.captureBatch(List.of(new Delivery(2, "o2"), new Delivery(3, "o3")))).thenAnswer(inv -> {
            entered.countDown();
            assertTrue(committed.await(3, SECONDS));
            return true;
        });
        release.countDown();
        first.get(2, SECONDS);
        assertTrue(entered.await(2, SECONDS));
        assertFalse(second.isDone());
        assertFalse(third.isDone());
        committed.countDown();
        second.get(2, SECONDS);
        third.get(2, SECONDS);
        assertEquals(1, count("batches"));
        assertEquals(2, count("batched"));
        assertEquals(1, count("singles"));
        verify(tx, never()).capture(3, "o3", null);
        assertEquals(3, metrics.get("mall.order.payment.capture.queue").timer().count());
    }

    @Test
    void knownNoWriteReturnsEachRequestToItsOwnTransaction() throws Exception {
        var first = blockFirst();
        var second = enqueue(2);
        var third = enqueue(3);
        when(tx.captureBatch(anyList())).thenReturn(false);
        doAnswer(inv -> {
            throw new IllegalArgumentException("expired");
        }).when(tx).capture(2, "o2", null);
        release.countDown();
        first.get(2, SECONDS);
        assertThrows(ExecutionException.class, () -> second.get(2, SECONDS));
        third.get(2, SECONDS);
        verify(tx).capture(2, "o2", null);
        verify(tx).capture(3, "o3", null);
        assertEquals(2, count("fallback"));
        assertEquals(2, count("singles"));
    }

    @Test
    void commitFailureIsNeverSilentlyRetriedAndLaneCanProgress() throws Exception {
        var first = blockFirst();
        var second = enqueue(2);
        var third = enqueue(3);
        when(tx.captureBatch(anyList())).thenThrow(new IllegalStateException("commit unknown"));
        release.countDown();
        first.get(2, SECONDS);
        assertThrows(ExecutionException.class, () -> second.get(2, SECONDS));
        assertThrows(ExecutionException.class, () -> third.get(2, SECONDS));
        verify(tx, never()).capture(2, "o2", null);
        verify(tx, never()).capture(3, "o3", null);
        capture(4).get(2, SECONDS);
        assertEquals(2, count("failures"));
        assertEquals(0, count("fallback"));
        assertEquals(0, batcher.queued());
    }

    @Test
    void twoLeadersHandOffIndependentlyWhenOneBatchHasAnUnknownCommit() throws Exception {
        batcher = new LocalCaptureBatcher(tx, true, metrics, 5000, 2);
        var releaseSecond = new CountDownLatch(1);
        var failBatch = new CountDownLatch(1);
        var finishOther = new CountDownLatch(1);
        var failedBatchEntered = new CountDownLatch(1);
        var otherBatchEntered = new CountDownLatch(1);
        var failure = new IllegalStateException("commit unknown");
        try {
            var first = blockFirst();
            var second = blockCapture(2, new CountDownLatch(1), releaseSecond);
            var third = enqueue(3, 1);
            var fourth = enqueue(4, 2);
            when(tx.captureBatch(List.of(new Delivery(3, "o3"), new Delivery(4, "o4")))).thenAnswer(invocation -> {
                failedBatchEntered.countDown();
                assertTrue(failBatch.await(5, SECONDS));
                throw failure;
            });
            release.countDown();
            first.get(2, SECONDS);
            assertTrue(failedBatchEntered.await(2, SECONDS));

            var fifth = enqueue(5, 1);
            var sixth = enqueue(6, 2);
            when(tx.captureBatch(List.of(new Delivery(5, "o5"), new Delivery(6, "o6")))).thenAnswer(invocation -> {
                otherBatchEntered.countDown();
                assertTrue(finishOther.await(5, SECONDS));
                return true;
            });
            releaseSecond.countDown();
            second.get(2, SECONDS);
            assertTrue(otherBatchEntered.await(2, SECONDS));
            var seventh = enqueue(7, 1);
            assertFalse(seventh.isDone());

            failBatch.countDown();
            assertSame(failure, assertThrows(ExecutionException.class, () -> third.get(2, SECONDS)).getCause());
            assertSame(failure, assertThrows(ExecutionException.class, () -> fourth.get(2, SECONDS)).getCause().getCause());
            seventh.get(2, SECONDS);
            assertFalse(fifth.isDone());
            assertFalse(sixth.isDone());
            finishOther.countDown();
            fifth.get(2, SECONDS);
            sixth.get(2, SECONDS);

            verify(tx, never()).capture(3, "o3", null);
            verify(tx, never()).capture(4, "o4", null);
            assertEquals(2, count("failures"));
            assertEquals(1, count("batches"));
            assertEquals(2, count("batched"));
            assertEquals(3, count("singles"));
            assertEquals(0, count("fallback"));
        } finally {
            releaseSecond.countDown();
            failBatch.countDown();
            finishOther.countDown();
        }
    }

    @Test
    void replayAcrossTwoClaimedBatchesUsesSingleCaptureOnlyAfterKnownNoWrite() throws Exception {
        batcher = new LocalCaptureBatcher(tx, true, metrics, 5000, 2);
        var releaseSecond = new CountDownLatch(1);
        var finishFirstBatch = new CountDownLatch(1);
        var finishReplayBatch = new CountDownLatch(1);
        var firstBatchEntered = new CountDownLatch(1);
        var replayBatchEntered = new CountDownLatch(1);
        var repeated = new Delivery(31, "same-order");
        try {
            var first = blockFirst();
            var second = blockCapture(2, new CountDownLatch(1), releaseSecond);
            when(tx.captureBatch(List.of(repeated, new Delivery(4, "o4")))).thenAnswer(invocation -> {
                firstBatchEntered.countDown();
                assertTrue(finishFirstBatch.await(5, SECONDS));
                return true;
            });
            when(tx.captureBatch(List.of(repeated, new Delivery(6, "o6")))).thenAnswer(invocation -> {
                replayBatchEntered.countDown();
                assertTrue(finishReplayBatch.await(5, SECONDS));
                return false;
            });
            var original = enqueue(repeated, 1);
            var fourth = enqueue(4, 2);
            release.countDown();
            first.get(2, SECONDS);
            assertTrue(firstBatchEntered.await(2, SECONDS));

            var replay = enqueue(repeated, 1);
            var sixth = enqueue(6, 2);
            releaseSecond.countDown();
            second.get(2, SECONDS);
            assertTrue(replayBatchEntered.await(2, SECONDS));
            verify(tx, never()).capture(repeated.userId(), repeated.orderId(), null);

            finishFirstBatch.countDown();
            original.get(2, SECONDS);
            fourth.get(2, SECONDS);
            assertFalse(replay.isDone());
            finishReplayBatch.countDown();
            replay.get(2, SECONDS);
            sixth.get(2, SECONDS);

            verify(tx, times(1)).capture(repeated.userId(), repeated.orderId(), null);
            verify(tx).capture(6, "o6", null);
            assertEquals(1, count("batches"));
            assertEquals(2, count("fallback"));
        } finally {
            releaseSecond.countDown();
            finishFirstBatch.countDown();
            finishReplayBatch.countDown();
        }
    }

    @Test
    void onlyUnclaimedRequestsCanWithdraw() throws Exception {
        batcher = new LocalCaptureBatcher(tx, true, metrics, 0);
        var first = blockFirst();
        capture(2).get(2, SECONDS);
        assertEquals(0, batcher.queued());
        release.countDown();
        first.get(2, SECONDS);
        assertEquals(1, count("bypass"));
        assertEquals(1, queueExit("timeout"));
        assertEquals(0, queueExit("capacity"));
        assertEquals(2, metrics.get("mall.order.payment.capture.queue").timer().count());
        verify(tx).capture(2, "o2", null);
        verify(tx, never()).captureBatch(anyList());
    }

    @Test
    void timeoutCanWithdrawAWaitingTicketWithBothWorkersBusy() throws Exception {
        batcher = new LocalCaptureBatcher(tx, true, metrics, 0, 2);
        var releaseSecond = new CountDownLatch(1);
        try {
            var first = blockFirst();
            var second = blockCapture(2, new CountDownLatch(1), releaseSecond);
            capture(3).get(2, SECONDS);
            assertEquals(0, batcher.queued());
            assertEquals(1, queueExit("timeout"));
            assertEquals(0, queueExit("capacity"));
            verify(tx).capture(3, "o3", null);
            verify(tx, never()).captureBatch(anyList());
            release.countDown();
            releaseSecond.countDown();
            first.get(2, SECONDS);
            second.get(2, SECONDS);
        } finally {
            releaseSecond.countDown();
        }
    }

    @Test
    void interruptionCanWithdrawAWaitingTicketWithBothWorkersBusy() throws Exception {
        batcher = new LocalCaptureBatcher(tx, true, metrics, 5000, 2);
        var releaseSecond = new CountDownLatch(1);
        try {
            var first = blockFirst();
            var second = blockCapture(2, new CountDownLatch(1), releaseSecond);
            var waiter = new AtomicReference<Thread>();
            var third = pool.submit(() -> {
                waiter.set(Thread.currentThread());
                batcher.capture(3, "o3");
            });
            await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 1);
            waiter.get().interrupt();
            var error = assertThrows(ExecutionException.class, () -> third.get(2, SECONDS)).getCause();
            assertTrue(error.getCause() instanceof InterruptedException);
            assertEquals(0, batcher.queued());
            assertEquals(1, queueExit("interrupted"));
            verify(tx, never()).capture(3, "o3", null);
            verify(tx, never()).captureBatch(anyList());
            release.countDown();
            releaseSecond.countDown();
            first.get(2, SECONDS);
            second.get(2, SECONDS);
        } finally {
            releaseSecond.countDown();
        }
    }

    @Test
    void fullQueueCountsTheCapacityBypassBeforeItsSingleCapture() throws Exception {
        var first = blockFirst();
        var followers = new java.util.ArrayList<Future<?>>();
        for (int i = 2; i <= 65; i++) {
            followers.add(enqueue(i));
        }
        doAnswer(invocation -> {
            assertEquals(1, queueExit("capacity"));
            assertEquals(2, metrics.get("mall.order.payment.capture.queue").timer().count());
            return null;
        }).when(tx).capture(66, "o66", null);
        capture(66).get(2, SECONDS);
        assertEquals(1, count("bypass"));
        assertEquals(0, queueExit("timeout"));

        when(tx.captureBatch(anyList())).thenReturn(true);
        release.countDown();
        first.get(2, SECONDS);
        for (var follower : followers) {
            follower.get(2, SECONDS);
        }
        assertEquals(66, metrics.get("mall.order.payment.capture.queue").timer().count());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void claimedFollowerCannotAbandonAndResubmitEvenAfterInterruption(int workers) throws Exception {
        batcher = new LocalCaptureBatcher(tx, true, metrics, 5000, workers);
        var releaseOtherWorker = new CountDownLatch(1);
        var first = blockFirst();
        var started = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        try {
            var other = workers == 2 ? blockCapture(4, new CountDownLatch(1), releaseOtherWorker) : null;
            var leader = enqueue(2);
            var follower = new AtomicReference<Thread>();
            var done = pool.submit(() -> {
                follower.set(Thread.currentThread());
                batcher.capture(3, "o3");
                return Thread.interrupted();
            });
            await().atMost(2, SECONDS).until(() -> batcher.queued() == 2);
            when(tx.captureBatch(anyList())).thenAnswer(inv -> {
                started.countDown();
                assertTrue(finish.await(5, SECONDS));
                return true;
            });
            release.countDown();
            first.get(2, SECONDS);
            assertTrue(started.await(2, SECONDS));
            follower.get().interrupt();
            await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS)
                    .until(() -> follower.get().getState() == Thread.State.WAITING);
            assertFalse(done.isDone());
            finish.countDown();
            leader.get(2, SECONDS);
            assertTrue(done.get(2, SECONDS));
            if (other != null) {
                releaseOtherWorker.countDown();
                other.get(2, SECONDS);
            }
            verify(tx, never()).capture(3, "o3", null);
            assertEquals(2, count("batched"));
            assertEquals(0, queueExit("interrupted"));
            assertEquals(workers + 2, metrics.get("mall.order.payment.capture.queue").timer().count());
        } finally {
            finish.countDown();
            releaseOtherWorker.countDown();
        }
    }

    @Test
    void cappedBatchesHandOffToNextLeaderWithoutAnUnboundedDrainer() throws Exception {
        var first = blockFirst();
        var followers = new java.util.ArrayList<Future<?>>();
        for (int i = 2; i <= 19; i++) {
            followers.add(enqueue(i));
        }
        var sizes = new java.util.concurrent.ConcurrentLinkedQueue<Integer>();
        when(tx.captureBatch(anyList())).thenAnswer(inv -> {
            sizes.add(inv.getArgument(0, List.class).size());
            return true;
        });
        release.countDown();
        first.get(2, SECONDS);
        for (var follower : followers) {
            follower.get(2, SECONDS);
        }
        assertEquals(List.of(16, 2), List.copyOf(sizes));
        assertEquals(18, count("batched"));
    }

    @Test
    void defaultsAndShardedProfilesStayOnOriginalPath() {
        for (boolean sharding : List.of(true, false)) {
            var env = new MockEnvironment();
            if (sharding) {
                env.setActiveProfiles("sharding");
                env.setProperty("mall.order.payment.capture-batches", "true");
            }
            var registry = new SimpleMeterRegistry();
            try {
                var original = new LocalCaptureBatcher(tx, env, registry);
                original.capture(4, "o4");
                assertEquals(0, registry.get("mall.order.payment.capture.enabled").gauge().value());
                assertEquals(0, registry.get("mall.order.payment.capture.workers").gauge().value());
                assertEquals(0, registry.get("mall.order.payment.capture.queue").timer().count());
            } finally {
                registry.close();
            }
        }
        verify(tx, never()).captureBatch(anyList());
    }

    @Test
    void reportsOneWorkerByDefaultAndTwoOnlyWhenExplicitlyEnabled() {
        for (int expected : List.of(1, 2)) {
            var env = new MockEnvironment().withProperty("mall.order.payment.capture-batches", "true");
            if (expected == 2) {
                env.setProperty("mall.order.payment.capture-workers", "2");
            }
            var registry = new SimpleMeterRegistry();
            try {
                var configured = new LocalCaptureBatcher(tx, env, registry);
                configured.capture(4, "o4");
                assertEquals(1, registry.get("mall.order.payment.capture.enabled").gauge().value());
                assertEquals(expected, registry.get("mall.order.payment.capture.workers").gauge().value());
            } finally {
                registry.close();
            }
        }
    }

    @Test
    void rejectsMalformedWorkerCountAndTwoWorkersOnAnIneligibleProfile() {
        for (String value : List.of("0", "3", "1.0", "fast", "")) {
            var env = new MockEnvironment().withProperty("mall.order.payment.capture-batches", "true")
                    .withProperty("mall.order.payment.capture-workers", value);
            assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(tx, env, metrics));
        }
        var disabled = new MockEnvironment().withProperty("mall.order.payment.capture-workers", "2");
        assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(tx, disabled, metrics));
        var sharded = new MockEnvironment().withProperty("mall.order.payment.capture-workers", "2")
                .withProperty("mall.order.payment.capture-batches", "true");
        sharded.setActiveProfiles("sharding");
        assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(tx, sharded, metrics));
    }

    @Test
    void doesNotQueueWhenCallerAlreadyHoldsATransaction() throws Exception {
        var first = blockFirst();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            batcher.capture(2, "o2");
        } finally {
            TransactionSynchronizationManager.clear();
            release.countDown();
        }
        first.get(2, SECONDS);
        assertEquals(0, count("bypass"));
        verify(tx).capture(2, "o2", null);
    }

    @Test
    void guardedBatchesRequireOneDatabaseAndAnUnmixedRollout() {
        var env = new MockEnvironment().withProperty("mall.order.payment.guarded-batches", "true");
        assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(tx, env, metrics));
        env.setProperty("mall.order.payment.capture-batches", "true");
        env.setProperty("mall.order.payment.guarded-capture-percent", "99");
        assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(tx, env, metrics));
        env.setProperty("mall.order.payment.guarded-capture-percent", "100");
        var registry = new SimpleMeterRegistry();
        new LocalCaptureBatcher(tx, env, registry);
        assertEquals(1.0, registry.get("mall.order.payment.capture.guarded.batches.enabled").gauge().value());
        env.setActiveProfiles("sharding");
        assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(tx, env, metrics));
    }

    private static MockEnvironment wideProfile() {
        return new MockEnvironment().withProperty("mall.order.payment.capture-batches", "true")
                .withProperty("mall.order.payment.guarded-batches", "true")
                .withProperty("mall.order.payment.guarded-capture-percent", "100")
                .withProperty("mall.order.payment.async-posting", "true")
                .withProperty("mall.order.payment.guarded-batch-limit", "32");
    }

    private void rejectWidth(MockEnvironment env) {
        assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(tx, env, metrics));
        assertThrows(IllegalArgumentException.class, () -> new LocalPaymentTransactions(mock(), mock(), env, metrics));
    }

    @Test
    void wideLimitRequiresAnExplicitUnshardedAsynchronousGuardedProfileAtBothEntrypoints() {
        assertEquals(16, metrics.get("mall.order.payment.capture.guarded.batch.limit").gauge().value());
        assertEquals(16, LocalPaymentTransactions.configuredGuardedBatchLimit(
                new MockEnvironment().withProperty("mall.order.payment.guarded-batch-limit", "16")));
        for (String value : List.of("0", "15", "17", "31", "33", "32.0", "032", " 32", "")) {
            rejectWidth(wideProfile().withProperty("mall.order.payment.guarded-batch-limit", value));
        }
        for (String option : List.of("capture-batches", "guarded-batches", "async-posting")) {
            rejectWidth(wideProfile().withProperty("mall.order.payment." + option, "false"));
        }
        rejectWidth(wideProfile().withProperty("mall.order.payment.async-posting", "1"));
        rejectWidth(wideProfile().withProperty("mall.order.payment.guarded-capture-percent", "99"));
        var sharding = wideProfile();
        sharding.setActiveProfiles("sharding");
        rejectWidth(sharding);
    }

    @ParameterizedTest
    @CsvSource({"17,success", "32,success", "32,fallback", "32,unknown"})
    void wideDeferredQueueCountsOnlyAcknowledgedBatchesAndNeverReplaysAnUncertainCharge(int size, String outcome) throws Exception {
        var registry = new SimpleMeterRegistry();
        try {
            batcher = new LocalCaptureBatcher(tx, wideProfile(), registry, 5000);
            assertEquals(32, registry.get("mall.order.payment.capture.guarded.batch.limit").gauge().value());
            var first = blockFirst();
            var requests = new ArrayList<ConfirmedCapture>();
            var followers = new ArrayList<Future<PostingAction>>();
            for (int i = 2; i < size + 2; i++) {
                var buyer = new Delivery(i, "o" + i);
                var price = new ConfirmedPayment(BigDecimal.valueOf(i, 2), i % 2 == 0 ? null : 100L + i);
                requests.add(new ConfirmedCapture(buyer, price));
                when(tx.tryConfirmedCapture(buyer.userId(), buyer.orderId(), price)).thenReturn(true);
                followers.add(pool.submit(() -> batcher.captureForDelivery(buyer.userId(), buyer.orderId(), price)));
            }
            await().atMost(3, SECONDS).until(() -> batcher.queued() == size);
            when(tx.tryConfirmedCaptureBatch(anyList())).thenAnswer(invocation -> {
                List<ConfirmedCapture> received = invocation.getArgument(0);
                assertEquals(size, received.size());
                assertEquals(Set.copyOf(requests), Set.copyOf(received));
                if (outcome.equals("unknown")) {
                    throw new IllegalStateException("commit acknowledgement lost");
                }
                return outcome.equals("success");
            });
            var extra = new ConfirmedPayment(new BigDecimal("19.00"), null);
            Future<PostingAction> overflow = null;
            if (size == 32) {
                when(tx.tryConfirmedCapture(34L, "o34", extra)).thenReturn(true);
                overflow = pool.submit(() -> batcher.captureForDelivery(34L, "o34", extra));
                await().atMost(2, SECONDS).until(() -> batcher.queued() == 33);
            }
            release.countDown();
            first.get(2, SECONDS);
            for (var follower : followers) {
                if (outcome.equals("unknown")) {
                    assertThrows(ExecutionException.class, () -> follower.get(3, SECONDS));
                } else {
                    assertEquals(PostingAction.PUBLISH, follower.get(3, SECONDS));
                }
            }
            if (overflow != null) {
                assertEquals(PostingAction.PUBLISH, overflow.get(3, SECONDS));
                verify(tx).tryConfirmedCapture(34L, "o34", extra);
            }
            verify(tx).tryConfirmedCaptureBatch(anyList());
            verify(tx, never()).captureForDeliveryBatch(anyList());
            for (var request : requests) {
                var buyer = request.delivery();
                verify(tx, times(outcome.equals("fallback") ? 1 : 0))
                        .tryConfirmedCapture(buyer.userId(), buyer.orderId(), request.confirmation());
                verify(tx, never()).captureForDelivery(buyer.userId(), buyer.orderId(), request.confirmation());
            }
            int committed = outcome.equals("success") ? size : 0;
            String prefix = "mall.order.payment.capture.";
            assertEquals(committed, registry.get(prefix + "large.rows").counter().count());
            assertEquals(committed, registry.get(prefix + "batched").counter().count());
            assertEquals(committed > 0 ? 1 : 0, registry.get(prefix + "large.batches").counter().count());
            assertEquals(outcome.equals("fallback") ? size : 0, registry.get(prefix + "fallback").counter().count());
            assertEquals(outcome.equals("unknown") ? size : 0, registry.get(prefix + "failures").counter().count());
            assertEquals(0, batcher.queued());
            assertEquals(0, batcher.activeLanes());
        } finally {
            release.countDown();
            registry.close();
        }
    }

    @Test
    void wideProfileStillCapsLegacyAndSynchronousConfirmedAtSixteenPerTransaction() throws Exception {
        batcher = new LocalCaptureBatcher(tx, wideProfile(), metrics, 5000);
        var first = blockFirst();
        var followers = new ArrayList<Future<?>>();
        for (int i = 2; i <= 19; i++) {
            followers.add(capture(i));
        }
        await().atMost(2, SECONDS).until(() -> batcher.queued() == 18);
        var price = new ConfirmedPayment(new BigDecimal("19.00"), null);
        for (int i = 20; i <= 37; i++) {
            int buyer = i;
            followers.add(pool.submit(() -> batcher.captureConfirmed(buyer, "o" + buyer, price)));
        }
        await().atMost(2, SECONDS).until(() -> batcher.queued() == 36);
        var sizes = new java.util.concurrent.ConcurrentLinkedQueue<String>();
        when(tx.captureBatch(anyList())).thenAnswer(invocation -> sizes.add("legacy-" + invocation.getArgument(0, List.class).size()));
        when(tx.captureConfirmedBatch(anyList())).thenAnswer(invocation -> sizes.add("confirmed-" + invocation.getArgument(0, List.class).size()));
        release.countDown();
        first.get(3, SECONDS);
        for (var follower : followers) {
            follower.get(3, SECONDS);
        }
        assertEquals(List.of("legacy-16", "legacy-2", "confirmed-16", "confirmed-2"), List.copyOf(sizes));
        assertEquals(0, count("large.batches"));
        assertEquals(0, count("large.rows"));
        verify(tx, never()).tryConfirmedCaptureBatch(anyList());
    }

    @ParameterizedTest
    @CsvSource({"success,false", "fallback,false", "unknown,false",
            "success,true", "fallback,true", "unknown,true"})
    void deferredQueueIsolatesProtocolsAndPreservesExactPostingAction(String outcome, boolean guarded) throws Exception {
        if (guarded) {
            batcher = new LocalCaptureBatcher(tx, true, false, metrics, 5000, 1, 100, true);
        }
        var first = blockFirst();
        var full = new ConfirmedPayment(new BigDecimal("19.99"), null);
        var reduced = new ConfirmedPayment(new BigDecimal("12.30"), 205L);
        var requests = List.of(
                new ConfirmedCapture(new Delivery(2, "o2"), full),
                new ConfirmedCapture(new Delivery(3, "o3"), reduced));
        when(guarded ? tx.tryConfirmedCaptureBatch(requests) : tx.captureForDeliveryBatch(requests)).thenAnswer(invocation -> {
            if (outcome.equals("unknown")) {
                throw new IllegalStateException("unknown deferred commit");
            }
            return outcome.equals("success");
        });
        when(tx.captureForDelivery(2, "o2", full)).thenReturn(PostingAction.ALREADY_PENDING);
        when(tx.captureForDelivery(3, "o3", reduced)).thenReturn(PostingAction.CONFIRM);
        when(tx.captureForDelivery(5, "o5", full)).thenReturn(PostingAction.ALREADY_PENDING);

        var second = pool.submit(() -> batcher.captureForDelivery(2, "o2", full));
        await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 1);
        var third = pool.submit(() -> batcher.captureForDelivery(3, "o3", reduced));
        await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 2);
        var confirmed = enqueueConfirmed(4, full, 3);
        var fifth = pool.submit(() -> batcher.captureForDelivery(5, "o5", full));
        await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 4);

        release.countDown();
        first.get(2, SECONDS);
        if (outcome.equals("unknown")) {
            assertThrows(ExecutionException.class, () -> second.get(2, SECONDS));
            assertThrows(ExecutionException.class, () -> third.get(2, SECONDS));
        } else {
            assertEquals(outcome.equals("success") ? PostingAction.PUBLISH : PostingAction.ALREADY_PENDING,
                    second.get(2, SECONDS));
            assertEquals(outcome.equals("success") ? PostingAction.PUBLISH : PostingAction.CONFIRM,
                    third.get(2, SECONDS));
        }
        confirmed.get(2, SECONDS);
        assertEquals(PostingAction.ALREADY_PENDING, fifth.get(2, SECONDS));
        verify(tx, times(guarded ? 1 : 0)).tryConfirmedCaptureBatch(requests);
        verify(tx, times(guarded ? 0 : 1)).captureForDeliveryBatch(requests);
        assertEquals(guarded && outcome.equals("success") ? 2 : 0, count("guarded.committed"));
        verify(tx, never()).captureConfirmedBatch(anyList());
        verify(tx, never()).captureBatch(anyList());
        var singles = times(outcome.equals("fallback") ? 1 : 0);
        verify(tx, singles).captureForDelivery(2, "o2", full);
        verify(tx, singles).captureForDelivery(3, "o3", reduced);
        verify(tx).captureConfirmed(4, "o4", full.payAmount(), null);
        verify(tx).captureForDelivery(5, "o5", full);
    }

    private static MockEnvironment assistProfile(int limit) {
        var env = new MockEnvironment().withProperty("mall.order.payment.capture-batches", "true")
                .withProperty("mall.order.payment.guarded-batches", "true")
                .withProperty("mall.order.payment.guarded-capture-percent", "100")
                .withProperty("mall.order.payment.capture-workers", "2")
                .withProperty("mall.order.payment.capture-assist", "true");
        if (limit == 32) {
            env.setProperty("mall.order.payment.async-posting", "true");
            env.setProperty("mall.order.payment.guarded-batch-limit", "32");
        }
        return env;
    }

    private Future<PostingAction> blockDeferredLeader(int index, ConfirmedPayment price, CountDownLatch entered,
                                                      CountDownLatch unblock) throws InterruptedException {
        when(tx.tryConfirmedCapture(index, "o" + index, price)).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(unblock.await(7, SECONDS));
            return true;
        });
        var leader = pool.submit(() -> batcher.captureForDelivery(index, "o" + index, price));
        assertTrue(entered.await(3, SECONDS));
        return leader;
    }

    @Test
    void assistRejectsMismatchedProfilesAndReportsUpperBoundWorkers() {
        assertEquals(0, metrics.get("mall.order.payment.capture.assist.enabled").gauge().value());
        assertEquals(0, count("assist.starts"));
        for (int limit : List.of(16, 32)) {
            var registry = new SimpleMeterRegistry();
            try {
                batcher = new LocalCaptureBatcher(tx, assistProfile(limit), registry);
                assertEquals(1, registry.get("mall.order.payment.capture.assist.enabled").gauge().value());
                assertEquals(2, registry.get("mall.order.payment.capture.workers").gauge().value());
                assertEquals(limit, registry.get("mall.order.payment.capture.guarded.batch.limit").gauge().value());
                assertEquals(0, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            } finally {
                registry.close();
            }
        }
        assertThrows(IllegalArgumentException.class,
                () -> new LocalCaptureBatcher(tx, assistProfile(16).withProperty("mall.order.payment.capture-workers", "1"), metrics));
        assertThrows(IllegalArgumentException.class,
                () -> new LocalCaptureBatcher(tx, assistProfile(16).withProperty("mall.order.payment.guarded-batches", "false"), metrics));
        assertThrows(IllegalArgumentException.class,
                () -> new LocalCaptureBatcher(tx, assistProfile(16).withProperty("mall.order.payment.guarded-capture-percent", "99"), metrics));
        assertThrows(IllegalArgumentException.class,
                () -> new LocalCaptureBatcher(tx, assistProfile(16).withProperty("mall.order.payment.capture-batches", "false"), metrics));
        var sharded = assistProfile(16);
        sharded.setActiveProfiles("sharding");
        assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(tx, sharded, metrics));
        for (String malformed : List.of("", "1", "yes", "on")) {
            assertThrows(IllegalArgumentException.class, () -> new LocalCaptureBatcher(
                    tx, assistProfile(16).withProperty("mall.order.payment.capture-assist", malformed), metrics));
        }
    }

    @Test
    void assistStaysSingleLeaderForSparseOrNonDeferredPrefixTraffic() throws Exception {
        var registry = new SimpleMeterRegistry();
        var secondEntered = new CountDownLatch(1);
        var secondRelease = new CountDownLatch(1);
        try {
            batcher = new LocalCaptureBatcher(tx, assistProfile(16), registry, 5000);
            var price = new ConfirmedPayment(new BigDecimal("19.99"), null);
            var first = blockDeferredLeader(1, price, start, release);
            var followers = new ArrayList<Future<PostingAction>>();
            for (int i = 2; i <= 16; i++) {
                int buyer = i;
                followers.add(pool.submit(() -> batcher.captureForDelivery(buyer, "o" + buyer, price)));
            }
            await().atMost(2, SECONDS).until(() -> batcher.queued() == 15);
            var confirmed = enqueueConfirmed(17, price, 16);
            assertEquals(0, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            verify(tx, never()).tryConfirmedCaptureBatch(anyList());
            var sizes = new java.util.concurrent.ConcurrentLinkedQueue<Integer>();
            when(tx.tryConfirmedCaptureBatch(anyList())).thenAnswer(invocation -> {
                sizes.add(invocation.getArgument(0, List.class).size());
                return true;
            });
            release.countDown();
            assertEquals(PostingAction.PUBLISH, first.get(2, SECONDS));
            for (var follower : followers) {
                assertEquals(PostingAction.PUBLISH, follower.get(2, SECONDS));
            }
            confirmed.get(2, SECONDS);
            assertEquals(List.of(15), List.copyOf(sizes));
            assertEquals(0, registry.get("mall.order.payment.capture.assist.starts").counter().count());

            var second = blockDeferredLeader(20, price, secondEntered, secondRelease);
            var legacyHead = enqueue(21, 1);
            var blockedDeferred = new ArrayList<Future<PostingAction>>();
            for (int i = 22; i <= 37; i++) {
                int buyer = i;
                blockedDeferred.add(pool.submit(() -> batcher.captureForDelivery(buyer, "o" + buyer, price)));
            }
            await().atMost(2, SECONDS).until(() -> batcher.queued() == 17);
            assertEquals(0, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            secondRelease.countDown();
            assertEquals(PostingAction.PUBLISH, second.get(2, SECONDS));
            legacyHead.get(2, SECONDS);
            for (var deferred : blockedDeferred) {
                assertEquals(PostingAction.PUBLISH, deferred.get(2, SECONDS));
            }
            assertEquals(List.of(15, 16), List.copyOf(sizes));
            assertEquals(0, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            assertEquals(0, batcher.queued());
            assertEquals(0, batcher.activeLanes());
        } finally {
            release.countDown();
            secondRelease.countDown();
            registry.close();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {16, 32})
    void assistPromotesHeadOnFullDeferredPrefixRetiresBelowThresholdAndCanPromoteAgain(int limit) throws Exception {
        var registry = new SimpleMeterRegistry();
        var assistEntered = new CountDownLatch(1);
        var assistRelease = new CountDownLatch(1);
        var secondBurstStart = new CountDownLatch(1);
        var secondBurstRelease = new CountDownLatch(1);
        var secondAssistEntered = new CountDownLatch(1);
        try {
            batcher = new LocalCaptureBatcher(tx, assistProfile(limit), registry, 5000);
            var price = new ConfirmedPayment(new BigDecimal("19.99"), null);
            var first = blockDeferredLeader(1, price, start, release);
            var batchFollowers = new ArrayList<Future<PostingAction>>();
            batchFollowers.add(pool.submit(() -> batcher.captureForDelivery(2, "o2", price)));
            await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 1);
            for (int i = 3; i <= limit; i++) {
                int buyer = i;
                batchFollowers.add(pool.submit(() -> batcher.captureForDelivery(buyer, "o" + buyer, price)));
            }
            await().atMost(2, SECONDS).until(() -> batcher.queued() == limit - 1);
            assertEquals(0, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            var observedBatches = new java.util.concurrent.ConcurrentLinkedQueue<List<String>>();
            when(tx.tryConfirmedCaptureBatch(anyList())).thenAnswer(invocation -> {
                List<ConfirmedCapture> received = invocation.getArgument(0);
                var ids = received.stream().map(item -> item.delivery().orderId()).toList();
                observedBatches.add(ids);
                if (ids.size() == limit && "o2".equals(ids.get(0))) {
                    assistEntered.countDown();
                    assertTrue(assistRelease.await(5, SECONDS));
                } else if (ids.size() == limit && "o202".equals(ids.get(0))) {
                    secondAssistEntered.countDown();
                }
                return true;
            });

            int tailBuyer = limit + 1;
            batchFollowers.add(pool.submit(() -> batcher.captureForDelivery(tailBuyer, "o" + tailBuyer, price)));
            assertTrue(assistEntered.await(3, SECONDS));
            assertEquals(1, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            assertEquals(0, batcher.queued());

            var sparseA = pool.submit(() -> batcher.captureForDelivery(limit + 2, "o" + (limit + 2), price));
            var sparseB = pool.submit(() -> batcher.captureForDelivery(limit + 3, "o" + (limit + 3), price));
            await().atMost(2, SECONDS).until(() -> batcher.queued() == 2);
            release.countDown();
            assertEquals(PostingAction.PUBLISH, first.get(2, SECONDS));
            assertFalse(sparseA.isDone());
            assertFalse(sparseB.isDone());
            assertEquals(2, batcher.queued());
            assertEquals(1, registry.get("mall.order.payment.capture.assist.starts").counter().count());

            assistRelease.countDown();
            for (var follower : batchFollowers) {
                assertEquals(PostingAction.PUBLISH, follower.get(3, SECONDS));
            }
            assertEquals(PostingAction.PUBLISH, sparseA.get(3, SECONDS));
            assertEquals(PostingAction.PUBLISH, sparseB.get(3, SECONDS));
            var batches = List.copyOf(observedBatches);
            assertEquals(2, batches.size());
            assertEquals(limit, batches.get(0).size());
            assertEquals("o2", batches.get(0).get(0));
            assertEquals("o" + tailBuyer, batches.get(0).get(limit - 1));
            assertEquals(2, batches.get(1).size());
            assertEquals(0, batcher.queued());
            assertEquals(0, batcher.activeLanes());

            var fresh = blockDeferredLeader(201, price, secondBurstStart, secondBurstRelease);
            var secondBurst = new ArrayList<Future<PostingAction>>();
            secondBurst.add(pool.submit(() -> batcher.captureForDelivery(202, "o202", price)));
            await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 1);
            for (int i = 203; i <= 201 + limit; i++) {
                int buyer = i;
                secondBurst.add(pool.submit(() -> batcher.captureForDelivery(buyer, "o" + buyer, price)));
            }
            assertTrue(secondAssistEntered.await(3, SECONDS));
            assertEquals(2, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            secondBurstRelease.countDown();
            assertEquals(PostingAction.PUBLISH, fresh.get(2, SECONDS));
            for (var item : secondBurst) {
                assertEquals(PostingAction.PUBLISH, item.get(3, SECONDS));
            }
            assertEquals(0, batcher.queued());
            assertEquals(0, batcher.activeLanes());
        } finally {
            release.countDown();
            assistRelease.countDown();
            secondBurstRelease.countDown();
            registry.close();
        }
    }

    @Test
    void assistKeepsTwoLeadersAcrossFullHandoffWithoutRecountingStart() throws Exception {
        var registry = new SimpleMeterRegistry();
        var batch1Entered = new CountDownLatch(1);
        var batch1Release = new CountDownLatch(1);
        var batch2Entered = new CountDownLatch(1);
        var batch2Release = new CountDownLatch(1);
        try {
            batcher = new LocalCaptureBatcher(tx, assistProfile(16), registry, 5000);
            var price = new ConfirmedPayment(new BigDecimal("19.99"), null);
            var first = blockDeferredLeader(1, price, start, release);
            when(tx.tryConfirmedCaptureBatch(anyList())).thenAnswer(invocation -> {
                List<ConfirmedCapture> received = invocation.getArgument(0);
                assertEquals(16, received.size());
                if ("o2".equals(received.get(0).delivery().orderId())) {
                    batch1Entered.countDown();
                    assertTrue(batch1Release.await(5, SECONDS));
                } else {
                    batch2Entered.countDown();
                    assertTrue(batch2Release.await(5, SECONDS));
                }
                return true;
            });
            var group1 = new ArrayList<Future<PostingAction>>();
            group1.add(pool.submit(() -> batcher.captureForDelivery(2, "o2", price)));
            await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 1);
            for (int i = 3; i <= 17; i++) {
                int buyer = i;
                group1.add(pool.submit(() -> batcher.captureForDelivery(buyer, "o" + buyer, price)));
            }
            assertTrue(batch1Entered.await(3, SECONDS));
            assertEquals(1, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            assertEquals(0, batcher.queued());

            var group2 = new ArrayList<Future<PostingAction>>();
            for (int i = 18; i <= 33; i++) {
                int buyer = i;
                group2.add(pool.submit(() -> batcher.captureForDelivery(buyer, "o" + buyer, price)));
            }
            await().atMost(2, SECONDS).until(() -> batcher.queued() == 16);
            assertEquals(1, registry.get("mall.order.payment.capture.assist.starts").counter().count());

            release.countDown();
            assertEquals(PostingAction.PUBLISH, first.get(2, SECONDS));
            assertTrue(batch2Entered.await(3, SECONDS));
            assertEquals(1, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            assertEquals(0, batcher.queued());

            batch1Release.countDown();
            batch2Release.countDown();
            for (var item : group1) {
                assertEquals(PostingAction.PUBLISH, item.get(3, SECONDS));
            }
            for (var item : group2) {
                assertEquals(PostingAction.PUBLISH, item.get(3, SECONDS));
            }
            assertEquals(1, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            assertEquals(2, registry.get("mall.order.payment.capture.batches").counter().count());
            assertEquals(32, registry.get("mall.order.payment.capture.batched").counter().count());
            assertEquals(0, batcher.queued());
            assertEquals(0, batcher.activeLanes());
        } finally {
            release.countDown();
            batch1Release.countDown();
            batch2Release.countDown();
            registry.close();
        }
    }

    @Test
    void assistHandlesWithdrawAndFailedBatchWithoutLeakingWorkers() throws Exception {
        var registry = new SimpleMeterRegistry();
        var batchEntered = new CountDownLatch(1);
        var batchRelease = new CountDownLatch(1);
        var failure = new IllegalStateException("commit unknown");
        try {
            batcher = new LocalCaptureBatcher(tx, assistProfile(16), registry, 5000);
            var price = new ConfirmedPayment(new BigDecimal("19.99"), null);
            var first = blockDeferredLeader(1, price, start, release);
            var group = new ArrayList<Future<PostingAction>>();
            group.add(pool.submit(() -> batcher.captureForDelivery(2, "o2", price)));
            await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 1);
            for (int i = 3; i <= 15; i++) {
                int buyer = i;
                group.add(pool.submit(() -> batcher.captureForDelivery(buyer, "o" + buyer, price)));
            }
            await().atMost(2, SECONDS).until(() -> batcher.queued() == 14);

            var waiter = new AtomicReference<Thread>();
            var withdrawn = pool.submit(() -> {
                waiter.set(Thread.currentThread());
                return batcher.captureForDelivery(16, "o16", price);
            });
            await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 15);
            waiter.get().interrupt();
            var interrupted = assertThrows(ExecutionException.class, () -> withdrawn.get(2, SECONDS)).getCause();
            assertTrue(interrupted.getCause() instanceof InterruptedException);
            assertEquals(14, batcher.queued());
            assertEquals(1, registry.get("mall.order.payment.capture.queue.exit").tag("reason", "interrupted").counter().count());

            group.add(pool.submit(() -> batcher.captureForDelivery(17, "o17", price)));
            await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(2, SECONDS).until(() -> batcher.queued() == 15);
            assertEquals(0, registry.get("mall.order.payment.capture.assist.starts").counter().count());

            when(tx.tryConfirmedCaptureBatch(anyList())).thenAnswer(invocation -> {
                assertEquals(16, invocation.getArgument(0, List.class).size());
                batchEntered.countDown();
                assertTrue(batchRelease.await(5, SECONDS));
                throw failure;
            });
            group.add(pool.submit(() -> batcher.captureForDelivery(18, "o18", price)));
            assertTrue(batchEntered.await(3, SECONDS));
            assertEquals(1, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            assertEquals(0, batcher.queued());

            batchRelease.countDown();
            assertSame(failure, assertThrows(ExecutionException.class, () -> group.get(0).get(3, SECONDS)).getCause());
            for (int i = 1; i < group.size(); i++) {
                var follower = group.get(i);
                assertSame(failure, assertThrows(ExecutionException.class, () -> follower.get(3, SECONDS)).getCause().getCause());
            }
            release.countDown();
            assertEquals(PostingAction.PUBLISH, first.get(2, SECONDS));
            assertEquals(16, registry.get("mall.order.payment.capture.failures").counter().count());
            verify(tx, never()).tryConfirmedCapture(2L, "o2", price);
            verify(tx, never()).tryConfirmedCapture(16L, "o16", price);
            assertEquals(0, batcher.queued());
            assertEquals(0, batcher.activeLanes());

            when(tx.tryConfirmedCapture(19L, "o19", price)).thenReturn(true);
            assertEquals(PostingAction.PUBLISH, batcher.captureForDelivery(19L, "o19", price));
            assertEquals(1, registry.get("mall.order.payment.capture.assist.starts").counter().count());
            assertEquals(0, batcher.activeLanes());
        } finally {
            release.countDown();
            batchRelease.countDown();
            registry.close();
        }
    }
}
