package com.mall.gateway.filter;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AdaptiveConcurrencyLimiterTest {

    private static final Duration WINDOW = Duration.ofSeconds(10);
    private final AtomicLong time = new AtomicLong();
    private final AdaptiveConcurrencyLimiter limiter = new AdaptiveConcurrencyLimiter(
            new AdaptiveConcurrencyLimiter.Policy(2, 10, 12, WINDOW, 100, Duration.ofMillis(100)), time::get);

    @Test
    void limitsOutstandingRequestsAndReusesCompletedSlots() {
        for (int i = 0; i < 10; i++) {
            assertTrue(limiter.tryAcquire());
        }
        assertFalse(limiter.tryAcquire());
        limiter.complete(0L, AdaptiveConcurrencyLimiter.Outcome.FAILURE);
        assertTrue(limiter.tryAcquire());
        assertEquals(10, limiter.inFlight());
    }

    @Test
    void reducesAfterTwoSlowWindowsThenRaisesAfterThreeHealthyWindows() {
        window(2, 0);
        assertEquals(10, limiter.limit());
        window(2, 0);
        assertEquals(8, limiter.limit());
        window(0, 0);
        window(0, 0);
        assertEquals(8, limiter.limit());
        window(0, 0);
        assertEquals(9, limiter.limit());
    }

    @Test
    void reactsToFailuresAndIncompleteWindowsDoNotCountTowardsRecovery() {
        window(0, 10);
        assertEquals(8, limiter.limit());
        window(1, 0);
        time.addAndGet(WINDOW.toNanos());
        assertEquals(8, limiter.limit());
        window(0, 0);
        window(0, 0);
        assertEquals(8, limiter.limit());
    }

    @Test
    void detectsUnreadRecordsBeforeTheKafkaCutoff() {
        assertTrue(KafkaBacklogGuard.isOverdue(4, 8, 5));
        assertTrue(KafkaBacklogGuard.isOverdue(4, 8, -1));
        assertFalse(KafkaBacklogGuard.isOverdue(8, 8, -1));
        assertFalse(KafkaBacklogGuard.isOverdue(5, 8, 5));
    }

    @Test
    void backlogAdmissionClosesOnStaleOrOverdueSamplesAndRequiresThreeFreshObservationsToReopen() {
        long freshness = 750;
        KafkaBacklogGuard.Sample previous = null;
        for (int index = 1; index <= 3; index++) {
            long now = index * 250L;
            int healthy = KafkaBacklogGuard.nextHealthySamples(previous, false, now, freshness);
            previous = new KafkaBacklogGuard.Sample(healthy, 0, now, java.util.Map.of());
            assertEquals(index == 3, previous.admitting(now, freshness));
        }
        assertEquals(0, KafkaBacklogGuard.nextHealthySamples(previous, true, 1000, freshness));
        assertFalse(previous.admitting(1501, freshness));
        assertEquals(1, KafkaBacklogGuard.nextHealthySamples(previous, false, 1501, freshness));
        assertFalse(previous.unavailable().admitting(751, freshness));
        assertEquals(1, KafkaBacklogGuard.nextHealthySamples(previous.unavailable(), false, 1000, freshness));
    }

    private void window(int slow, int failed) {
        for (int i = 0; i < 100; i++) {
            assertTrue(limiter.tryAcquire());
            Duration latency = Duration.ofMillis(i < slow ? 110 : 20);
            limiter.complete(latency.toNanos(), i < failed
                    ? AdaptiveConcurrencyLimiter.Outcome.FAILURE : AdaptiveConcurrencyLimiter.Outcome.SUCCESS);
        }
        time.addAndGet(WINDOW.toNanos());
        limiter.limit();
    }
}
