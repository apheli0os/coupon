package com.mall.gateway.filter;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

import static com.mall.gateway.filter.AdaptiveConcurrencyLimiter.Outcome.FAILURE;
import static com.mall.gateway.filter.AdaptiveConcurrencyLimiter.Outcome.NEUTRAL;
import static com.mall.gateway.filter.AdaptiveConcurrencyLimiter.Outcome.SUCCESS;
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
        limiter.complete(0L, FAILURE);
        assertTrue(limiter.tryAcquire());
        assertEquals(10, limiter.inFlight());
    }

    @Test
    void reducesAfterTwoSlowWindowsAndRecoversAfterOneCleanWindow() {
        recordSlowWindow();
        assertEquals(10, endWindow());
        recordSlowWindow();
        assertEquals(8, endWindow());
        record(limiter, 100, 20, SUCCESS);
        assertEquals(9, endWindow());
    }

    @Test
    void reducesAtTenPercentFailuresWithoutRevokingActiveRequests() {
        record(limiter, 90, 20, SUCCESS);
        record(limiter, 10, 0, FAILURE);
        for (int i = 0; i < 10; i++) {
            assertTrue(limiter.tryAcquire());
        }
        assertEquals(8, endWindow());
        assertEquals(10, limiter.inFlight());
        for (int i = 0; i < 3; i++) {
            assertFalse(limiter.tryAcquire());
            limiter.complete(0, NEUTRAL);
        }
        assertTrue(limiter.tryAcquire());
    }

    @Test
    void neutralOutcomesPreserveAHealthyStreak() {
        recordHealthyWindowWithFailure();
        assertEquals(10, endWindow());
        record(limiter, 200, 1000, NEUTRAL);
        recordHealthyWindowWithFailure();
        assertEquals(11, endWindow());
    }

    @Test
    void lowSampleWindowClearsStreaks() {
        recordHealthyWindowWithFailure();
        assertEquals(10, endWindow());
        record(limiter, 99, 20, SUCCESS);
        assertEquals(10, endWindow());
        recordHealthyWindowWithFailure();
        assertEquals(10, endWindow());

        recordSlowWindow();
        assertEquals(10, endWindow());
        assertEquals(10, endWindow());
        recordSlowWindow();
        assertEquals(10, endWindow());
    }

    @Test
    void onePercentFailuresStopsRecoveryWithoutDecreasingCapacity() {
        recordHealthyWindowWithFailure();
        assertEquals(10, endWindow());
        record(limiter, 99, 20, SUCCESS);
        record(limiter, 1, 0, FAILURE);
        assertEquals(10, endWindow());
        recordHealthyWindowWithFailure();
        assertEquals(10, endWindow());
    }

    @Test
    void skippedWindowBreaksTheSlowStreak() {
        recordSlowWindow();
        assertEquals(10, endWindow());
        recordSlowWindow();
        time.addAndGet(WINDOW.toNanos());
        assertEquals(10, endWindow());
        recordSlowWindow();
        assertEquals(10, endWindow());
        recordSlowWindow();
        assertEquals(8, endWindow());
    }

    @Test
    void respectsPolicyBoundsAndUsesAProportionalRecoveryStep() {
        var recovering = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(4, 64, 75, WINDOW, 100, Duration.ofMillis(100)), time::get);
        var decreasing = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(3, 4, 4, WINDOW, 100, Duration.ofMillis(100)), time::get);
        int[] expectedLimits = {71, 75, 75};
        for (int expected : expectedLimits) {
            record(recovering, 100, 20, SUCCESS);
            record(decreasing, 100, 0, FAILURE);
            time.addAndGet(WINDOW.toNanos());
            assertEquals(expected, recovering.limit());
            assertEquals(3, decreasing.limit());
        }
    }

    @Test
    void unmatchedCompletionsDoNotUnderflowOrRecordSamples() {
        for (int i = 0; i < 100; i++) {
            limiter.complete(0, FAILURE);
        }
        assertEquals(0, limiter.inFlight());
        assertEquals(10, endWindow());
        assertTrue(limiter.tryAcquire());
        limiter.complete(0, NEUTRAL);
        assertEquals(0, limiter.inFlight());
    }

    @Test
    void concurrentAcquisitionsStayWithinCapacityAndRecordEveryCompletion() throws Exception {
        var workers = Executors.newFixedThreadPool(16);
        try {
            var acquisitions = workers.invokeAll(Collections.nCopies(32, (Callable<Boolean>) limiter::tryAcquire));
            int acquired = 0;
            for (var acquisition : acquisitions) {
                if (acquisition.get()) {
                    acquired++;
                }
            }
            assertEquals(10, acquired);
            assertEquals(10, limiter.inFlight());
            Callable<Void> completeAndSample = () -> {
                limiter.complete(0, NEUTRAL);
                record(limiter, 10, 20, SUCCESS);
                return null;
            };
            for (var completion : workers.invokeAll(Collections.nCopies(acquired, completeAndSample))) {
                completion.get();
            }
            assertEquals(0, limiter.inFlight());
            assertEquals(11, endWindow());
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void concurrentCompletionsDuringRotationReleasePermitsAndAllowRecovery() throws Exception {
        record(limiter, 100, 0, FAILURE);
        for (int i = 0; i < 8; i++) {
            assertTrue(limiter.tryAcquire());
        }
        time.addAndGet(WINDOW.toNanos());
        var workers = Executors.newFixedThreadPool(8);
        try {
            Callable<Void> complete = () -> {
                limiter.complete(Duration.ofMillis(20).toNanos(), SUCCESS);
                return null;
            };
            for (var completion : workers.invokeAll(Collections.nCopies(8, complete))) {
                completion.get();
            }
        } finally {
            workers.shutdownNow();
        }
        assertEquals(8, limiter.limit());
        assertEquals(0, limiter.inFlight());
        record(limiter, 100, 20, SUCCESS);
        assertEquals(9, endWindow());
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
            previous = new KafkaBacklogGuard.Sample(healthy, 0, now, java.util.Map.of(), "recovering");
            assertEquals(index == 3, previous.admitting(now, freshness));
        }
        assertEquals(0, KafkaBacklogGuard.nextHealthySamples(previous, true, 1000, freshness));
        assertFalse(previous.admitting(1501, freshness));
        assertEquals(1, KafkaBacklogGuard.nextHealthySamples(previous, false, 1501, freshness));
        assertFalse(previous.unavailable().admitting(751, freshness));
        assertEquals(1, KafkaBacklogGuard.nextHealthySamples(previous.unavailable(), false, 1000, freshness));
    }

    private void recordSlowWindow() {
        record(limiter, 98, 20, SUCCESS);
        record(limiter, 2, 110, SUCCESS);
    }

    private void recordHealthyWindowWithFailure() {
        record(limiter, 198, 20, SUCCESS);
        record(limiter, 1, 80, SUCCESS);
        record(limiter, 1, 0, FAILURE);
    }

    private static void record(AdaptiveConcurrencyLimiter limiter, int count, long millis,
                               AdaptiveConcurrencyLimiter.Outcome outcome) {
        long nanos = Duration.ofMillis(millis).toNanos();
        for (int i = 0; i < count; i++) {
            assertTrue(limiter.tryAcquire());
            limiter.complete(nanos, outcome);
        }
    }

    private int endWindow() {
        time.addAndGet(WINDOW.toNanos());
        return limiter.limit();
    }
}
