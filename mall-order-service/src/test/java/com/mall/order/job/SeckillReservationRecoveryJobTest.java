package com.mall.order.job;

import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.ReleaseReason;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.SeckillReservationStore.QuarantinedReservation;
import com.mall.common.seckill.SeckillReservationStore.RecoveryBatch;
import com.mall.common.seckill.SeckillReservationStore.RecoveryResult;
import com.mall.common.seckill.SeckillReservationStore.ReleasedReservation;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.service.OrderService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class SeckillReservationRecoveryJobTest {

    private static final long HOT = 2701L;
    private static final long SMALL = 2702L;
    private static final String METRICS = "mall.order.seckill.recovery.";

    private final SeckillRecoveryDiscovery discovery = mock(SeckillRecoveryDiscovery.class);
    private final SeckillReservationStore store = mock(SeckillReservationStore.class);
    private final OrderService orders = mock(OrderService.class);
    private final ReleasedReservationMapper receipts = mock(ReleasedReservationMapper.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final SeckillReservationRecoveryJob job = new SeckillReservationRecoveryJob(discovery, store, orders, receipts, metrics);

    @Test
    void archivesAndResumesInBatchesAndRecordsQuarantine() {
        var released = List.of(receipt("release-1"), receipt("release-2"));
        var resumed = List.of(message("resume-1"), message("resume-2"));
        when(discovery.nextPage()).thenReturn(List.of(HOT));
        stubPage(HOT, List.of("release-1", "release-2", "resume-1", "resume-2", "poison"),
                new RecoveryResult(released, resumed, List.of(new QuarantinedReservation("poison", "INVALID_BUCKET"))));

        job.recoverDueReservations();

        verify(orders).createSeckillOrders(resumed);
        verify(orders, never()).createSeckillOrder(org.mockito.ArgumentMatchers.any());
        var archiveOrder = inOrder(receipts, store);
        archiveOrder.verify(receipts).archiveBatch(released);
        archiveOrder.verify(store).markArchivedBatch(HOT, released);
        assertEquals(5, count("attempted"));
        assertEquals(2, count("archived"));
        assertEquals(2, count("resumed"));
        assertEquals(1, count("quarantined"));
    }

    @Test
    void fallsBackPerItemAndOnlyMarksSuccessfullyArchivedReceipts() {
        var broken = receipt("bad-release");
        var healthy = receipt("good-release");
        var released = List.of(broken, healthy);
        var brokenMessage = message("bad-message");
        var healthyMessage = message("good-message");
        var resumed = List.of(brokenMessage, healthyMessage);
        when(discovery.nextPage()).thenReturn(List.of(HOT));
        stubPage(HOT, List.of("bad-release", "good-release", "bad-message", "good-message"),
                new RecoveryResult(released, resumed, List.of()));
        when(receipts.archiveBatch(released)).thenThrow(new IllegalStateException("archive batch failed"));
        when(receipts.archive(broken)).thenThrow(new IllegalStateException("bad receipt"));
        doThrow(new IllegalStateException("resume batch failed")).when(orders).createSeckillOrders(resumed);
        doThrow(new IllegalStateException("bad order")).when(orders).createSeckillOrder(brokenMessage);

        job.recoverDueReservations();

        verify(receipts).archive(healthy);
        verify(store).markArchivedBatch(HOT, List.of(healthy));
        verify(orders).createSeckillOrder(healthyMessage);
        assertEquals(4, count("failures"));
        assertEquals(1, count("archived"));
        assertEquals(1, count("resumed"));
    }

    @Test
    void smallActivityCompletesOnTheNextSweepEvenWithAHundredPagesOfHotBacklog() {
        List<String> hotOrders = IntStream.range(0, 64).mapToObj(i -> "hot-" + i).toList();
        var small = message("small");
        when(discovery.nextPage()).thenReturn(List.of(HOT), List.of(SMALL));
        stubPage(HOT, hotOrders, new RecoveryResult(List.of(), List.of(), List.of()));
        stubPage(SMALL, List.of("small"), new RecoveryResult(List.of(), List.of(small), List.of()));

        job.recoverDueReservations();
        job.recoverDueReservations();

        var sequence = inOrder(store, orders);
        sequence.verify(store).claimDueBatch(HOT, 64);
        sequence.verify(store).claimDueBatch(HOT, 64);
        sequence.verify(store).claimDueBatch(SMALL, 64);
        sequence.verify(orders).createSeckillOrders(List.of(small));
        assertEquals(2, count("saturated"));
    }

    @Test
    void discoveryAndActivityFailuresLeaveOtherActivitiesAvailable() {
        when(discovery.nextPage()).thenThrow(new IllegalStateException("catalog unavailable")).thenReturn(List.of(HOT, SMALL));
        when(store.claimDueBatch(HOT, 64)).thenThrow(new IllegalStateException("activity unavailable"));
        when(store.claimDueBatch(SMALL, 64)).thenReturn(new RecoveryBatch(SMALL, 100, List.of()));

        job.recoverDueReservations();
        job.recoverDueReservations();

        verify(store).claimDueBatch(SMALL, 64);
        verifyNoInteractions(receipts, orders);
        assertEquals(2, count("failures"));
    }

    @Test
    void dedicatedSchedulerRunsOnADaemonThread() throws InterruptedException {
        var workThread = new AtomicReference<Thread>();
        var ran = new CountDownLatch(1);
        when(discovery.nextPage()).thenAnswer(invocation -> {
            workThread.set(Thread.currentThread());
            ran.countDown();
            return List.of();
        });
        job.start();
        try {
            assertTrue(ran.await(3, TimeUnit.SECONDS));
            assertTrue(workThread.get().isDaemon());
            assertEquals("seckill-reservation-recovery", workThread.get().getName());
        } finally {
            job.stop();
        }
    }

    private void stubPage(long activityId, List<String> ids, RecoveryResult result) {
        var batch = new RecoveryBatch(activityId, 100, ids);
        when(store.claimDueBatch(activityId, 64)).thenReturn(batch);
        when(store.resolveBatch(batch)).thenReturn(result);
    }

    private double count(String name) {
        return metrics.get(METRICS + name).counter().count();
    }

    private static ReleasedReservation receipt(String id) {
        return new ReleasedReservation(HOT, id, 60, ReleaseReason.RESERVATION_EXPIRED);
    }

    private static SeckillOrderMessage message(String id) {
        SeckillOrderMessage message = new SeckillOrderMessage();
        message.setOrderId(id);
        return message;
    }
}
