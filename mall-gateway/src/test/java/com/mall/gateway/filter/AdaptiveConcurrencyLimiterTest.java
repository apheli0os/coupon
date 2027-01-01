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
    void rejectionObserverUsesTheSamePermitSnapshotAndOnlyEnforcedCeilings() {
        var snapshots = new java.util.ArrayList<java.util.List<Integer>>();
        var observed = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(1, 2, 4, WINDOW, 100, Duration.ofMillis(100)), time::get,
                (held, local, allowance) -> snapshots.add(java.util.List.of(held, local, allowance)));
        assertTrue(observed.tryAcquire());
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, observed.acquire(1, 6, false));
        assertTrue(observed.tryAcquire());
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, observed.acquire(3, 6, false));
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, observed.acquire(2, 6, false));
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.OBSERVED, observed.acquire(1, 3, true));
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, observed.acquire(1, 3, true));
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.OBSERVED, observed.acquire(1, 6, true));
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, observed.acquire(1, 6, true));
        assertEquals(java.util.List.of(java.util.List.of(1, 2, 1), java.util.List.of(2, 2, 3),
                java.util.List.of(2, 2, 2), java.util.List.of(3, 4, 3), java.util.List.of(4, 4, 6)), snapshots);
        assertEquals(4, observed.inFlight());
        assertEquals(2, observed.limit());
        for (int i = 0; i < 4; i++) {
            observed.complete(5, NEUTRAL);
        }
        assertTrue(observed.retireIfIdle());
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.RETIRED, observed.acquire());
        assertEquals(5, snapshots.size());
    }

    @Test
    void metricsFailuresCannotChangeRejectionOrReturnASecondPermit() {
        var observed = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(1, 1, 2, WINDOW, 100, Duration.ofMillis(100)), time::get,
                (held, local, allowance) -> { throw new IllegalStateException("metrics unavailable"); });
        assertTrue(observed.tryAcquire());
        assertFalse(observed.tryAcquire());
        assertEquals(1, observed.inFlight());
        observed.complete(5, NEUTRAL);
        assertTrue(observed.tryAcquire());
        observed.complete(5, NEUTRAL);
        assertEquals(0, observed.inFlight());
    }

    @Test
    void deepPaymentCutReturnsIntakeGraduallyWithoutChangingPaymentLimits() {
        assertEquals(100, limiter.intakePercent());
        for (int i = 0; i < 5; i++) {
            record(limiter, 100, 10, FAILURE);
            endWindow();
        }
        assertEquals(2, limiter.limit());
        assertEquals(25, limiter.intakePercent());
        for (int expected : new int[]{25, 25, 37, 50, 62, 75, 87, 100}) {
            time.addAndGet(WINDOW.toNanos() / 2);
            assertEquals(expected, limiter.intakePercent());
        }
        assertEquals(2, limiter.limit());
        record(limiter, 100, 10, FAILURE);
        endWindow();
        assertEquals(25, limiter.intakePercent());
    }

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
    void reducesGentlyAfterTwoBusySlowWindowsAndRecoversAfterOneCleanWindow() {
        recordSlowWindow();
        assertEquals(10, endWindow());
        recordSlowWindow();
        assertEquals(9, endWindow());
        record(limiter, 100, 20, SUCCESS);
        assertEquals(10, endWindow());
    }

    @Test
    void stableExternalDelayDoesNotCauseRepeatedCutsEvenUnderDemand() {
        record(limiter, 100, 120, SUCCESS);
        assertEquals(10, endWindow());
        record(limiter, 100, 120, SUCCESS);
        assertEquals(10, endWindow());
        for (int i = 0; i < 6; i++) {
            recordBurst(limiter, 8, 120);
            record(limiter, 92, 120, SUCCESS);
            assertEquals(i == 0 ? 10 : 9, endWindow());
        }
        record(limiter, 100, 201, SUCCESS);
        assertEquals(7, endWindow());
    }

    @Test
    void baselineAdaptsOnlyUnderLightHealthyLoadAndCannotOverrideTheHardBound() {
        record(limiter, 100, 80, SUCCESS);
        assertEquals(10, endWindow());
        assertEquals(80.0, limiter.baselineMillis());
        assertEquals(120.0, limiter.thresholdMillis());
        record(limiter, 100, 96, SUCCESS);
        assertEquals(10, endWindow());
        assertEquals(82.0, limiter.baselineMillis());
        assertEquals(123.0, limiter.thresholdMillis());
        for (int i = 0; i < 3; i++) {
            recordBurst(limiter, 8, 120);
            record(limiter, 92, 120, SUCCESS);
            assertEquals(10, endWindow());
            assertEquals(82.0, limiter.baselineMillis());
        }
        for (int i = 0; i < 2; i++) {
            record(limiter, 94, 50, SUCCESS);
            record(limiter, 6, 210, SUCCESS);
            assertEquals(i == 0 ? 10 : 8, endWindow());
        }
        time.addAndGet(WINDOW.toNanos());
        assertEquals(8, endWindow());
        assertTrue(Double.isNaN(limiter.baselineMillis()));
        assertEquals(100.0, limiter.thresholdMillis());
    }

    @Test
    void throughputUsesActualElapsedTimeAndRisingCompletionsPreventSoftCuts() {
        recordSlowWindow();
        assertEquals(10, endWindow());
        assertEquals(10.0, limiter.successfulRate());
        recordBurst(limiter, 8, 120);
        record(limiter, 124, 120, SUCCESS);
        time.addAndGet(Duration.ofSeconds(12).toNanos());
        assertEquals(10, limiter.limit());
        assertEquals(11.0, limiter.successfulRate());
        record(limiter, 10, 500, NEUTRAL);
        record(limiter, 5, 0, FAILURE);
        record(limiter, 95, 20, SUCCESS);
        assertEquals(10, endWindow());
        assertEquals(9.5, limiter.successfulRate());
    }

    @Test
    void ineffectiveExpansionPausesForTwoWindowsThenAllowsAnotherProbe() {
        for (int expected : new int[]{11, 11, 11, 12}) {
            recordBurst(limiter, 10, 20);
            record(limiter, 90, 20, SUCCESS);
            assertEquals(expected, endWindow());
        }
    }

    @Test
    void shadowTracksActualInFlightAndNeverBypassesHardBounds() {
        for (int i = 0; i < 10; i++) {
            assertTrue(limiter.tryAcquire());
        }
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.OBSERVED, limiter.acquire(10, 11, true));
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, limiter.acquire(10, 11, true));
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.OBSERVED, limiter.acquire(10, 15, true));
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, limiter.acquire(10, 15, true));
        assertEquals(12, limiter.inFlight());
        for (int i = 0; i < 12; i++) {
            limiter.complete(0, NEUTRAL);
        }
        assertEquals(0, limiter.inFlight());
    }

    @Test
    void exactFivePercentSlowAndOccasionalOutliersDoNotReduceOrInflateTheLimit() {
        for (int i = 0; i < 3; i++) {
            record(limiter, 95, 20, SUCCESS);
            record(limiter, 5, 101, SUCCESS);
            assertEquals(10, endWindow());
        }
        record(limiter, 100, 20, SUCCESS);
        assertEquals(10, endWindow());
        recordBurst(limiter, 8, 20);
        record(limiter, 92, 20, SUCCESS);
        assertEquals(11, endWindow());
    }

    @Test
    void onlyAStrictMajorityAboveDoubleTargetTriggersImmediateLatencyReduction() {
        record(limiter, 50, 201, SUCCESS);
        record(limiter, 50, 200, SUCCESS);
        assertEquals(10, endWindow());
        assertEquals(10, endWindow());
        record(limiter, 51, 201, SUCCESS);
        record(limiter, 49, 20, SUCCESS);
        assertEquals(8, endWindow());
    }

    @Test
    void aServerAtCapacityNeedsAtLeastTwentySamplesEvenIfManyRequestsFail() {
        recordBurst(limiter, 8, 20);
        record(limiter, 11, 0, FAILURE);
        assertEquals(10, endWindow());
        recordBurst(limiter, 8, 20);
        record(limiter, 10, 20, SUCCESS);
        record(limiter, 2, 0, FAILURE);
        assertEquals(8, endWindow());
        recordBurst(limiter, 8, 20);
        record(limiter, 12, 20, SUCCESS);
        assertEquals(9, endWindow());
    }

    @Test
    void aStaleWindowCannotChangeCapacityAfterAnIdlePeriod() {
        record(limiter, 100, 0, FAILURE);
        time.addAndGet(WINDOW.toNanos());
        assertEquals(10, endWindow());
        recordBurst(limiter, 10, 20);
        record(limiter, 90, 20, SUCCESS);
        time.addAndGet(WINDOW.toNanos());
        assertEquals(10, endWindow());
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
        assertEquals(9, endWindow());
    }

    @Test
    void respectsPolicyBoundsAndUsesAProportionalRecoveryStep() {
        var recovering = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(4, 64, 75, WINDOW, 100, Duration.ofMillis(100)), time::get);
        var decreasing = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(3, 4, 4, WINDOW, 100, Duration.ofMillis(100)), time::get);
        int[] expectedLimits = {71, 75, 75};
        int count = 100;
        for (int expected : expectedLimits) {
            recordBurst(recovering, 64, 20);
            record(recovering, count - 64, 20, SUCCESS);
            count += 10;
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
        recordBurst(limiter, 10, 20);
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

    @Test
    void sparseSuccessfulWindowsRecoverToInitialOnlyAndRequireFreshEvidence() {
        record(limiter, 100, 1, FAILURE);
        assertEquals(8, endWindow());
        record(limiter, 1, 10, SUCCESS);
        assertEquals(8, endWindow());
        record(limiter, 1, 10, SUCCESS);
        assertEquals(8, endWindow());
        record(limiter, 1, 10, FAILURE);
        assertEquals(8, endWindow());
        record(limiter, 2, 10, SUCCESS);
        assertEquals(8, endWindow());
        assertEquals(8, endWindow());
        record(limiter, 1, 10, SUCCESS);
        assertEquals(8, endWindow());
        record(limiter, 1, 200, SUCCESS);
        assertEquals(8, endWindow());
        for (int i = 1; i <= 12; i++) {
            record(limiter, 1, 10, SUCCESS);
            assertEquals(Math.min(10, 8 + i / 3), endWindow());
        }
    }

    @Test
    void paymentReserveAttributesReservedSlotsAtCasTimeAndRespectsFailureAndSevereBounds() throws Exception {
        var payment = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(2, 8, 12, WINDOW, 100, Duration.ofMillis(100)), time::get);
        assertEquals(10, payment.protectedPaymentLimit());
        assertEquals(100, payment.intakePercent());

        var workers = Executors.newFixedThreadPool(16);
        try {
            var results = workers.invokeAll(Collections.nCopies(16,
                    (Callable<AdaptiveConcurrencyLimiter.Acquisition>) () -> payment.acquirePayment(true, false)));
            int acquired = 0;
            int reserved = 0;
            int saturated = 0;
            for (var result : results) {
                switch (result.get()) {
                    case ACQUIRED -> acquired++;
                    case RESERVED -> reserved++;
                    case SATURATED -> saturated++;
                    default -> throw new AssertionError("Unexpected acquisition " + result.get());
                }
            }
            assertEquals(8, acquired);
            assertEquals(2, reserved);
            assertEquals(6, saturated);
            assertEquals(10, payment.inFlight());
            assertEquals(25, payment.intakePercent());
        } finally {
            workers.shutdownNow();
        }
        for (int i = 0; i < 10; i++) {
            payment.complete(0, NEUTRAL);
        }
        assertEquals(0, payment.inFlight());
        assertEquals(100, payment.intakePercent());

        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED, payment.acquirePayment(true, false));
        payment.complete(Duration.ofMillis(201).toNanos(), SUCCESS);
        assertEquals(8, payment.protectedPaymentLimit());
        time.addAndGet(WINDOW.toNanos());
        assertEquals(10, payment.protectedPaymentLimit());

        recordBurst(payment, 8, 20);
        record(payment, 92, 20, SUCCESS);
        time.addAndGet(WINDOW.toNanos());
        assertEquals(9, payment.limit());
        record(payment, 100, 10, FAILURE);
        time.addAndGet(WINDOW.toNanos());
        assertEquals(7, payment.limit());
        assertEquals(77, payment.intakePercent());
        assertEquals(7, payment.protectedPaymentLimit());
    }

    @Test
    void livePaymentPressureLowersIntakeOnNearCapacitySlownessAndRestoresAfterCleanWindow() {
        for (int i = 0; i < 7; i++) {
            assertTrue(limiter.tryAcquire());
        }
        assertEquals(100, limiter.intakePercent());
        assertTrue(limiter.tryAcquire());
        assertEquals(75, limiter.intakePercent());
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertEquals(50, limiter.intakePercent());
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.RESERVED, limiter.acquirePayment(true, false));
        assertEquals(25, limiter.intakePercent());
        for (int i = 0; i < 11; i++) {
            limiter.complete(0, NEUTRAL);
        }
        assertEquals(0, limiter.inFlight());
        assertEquals(100, limiter.intakePercent());

        recordSlowWindow();
        assertEquals(75, limiter.intakePercent());
        assertEquals(10, endWindow());
        assertEquals(75, limiter.intakePercent());
        assertEquals(12, limiter.protectedPaymentLimit());
        record(limiter, 100, 20, SUCCESS);
        assertEquals(10, endWindow());
        assertEquals(100, limiter.intakePercent());
    }

    @Test
    void lowConcurrencySlowSamplesStayOpenWhileAcuteSustainedSevereAndActiveCutsRestrict() {
        var window = Duration.ofSeconds(2);
        var payment = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(4, 32, 64, window, 100, Duration.ofMillis(250)), time::get);

        recordBurst(payment, 10, 300);
        record(payment, 30, 300, SUCCESS);
        assertEquals(100, payment.intakePercent());
        record(payment, 60, 300, SUCCESS);
        assertEquals(100, payment.intakePercent());
        time.addAndGet(window.toNanos());
        assertEquals(32, payment.limit());
        assertEquals(100, payment.intakePercent());

        recordBurst(payment, 5, 50);
        record(payment, 13, 50, SUCCESS);
        record(payment, 2, 600, SUCCESS);
        assertEquals(100, payment.intakePercent());
        time.addAndGet(window.toNanos());
        assertEquals(32, payment.limit());
        assertEquals(100, payment.intakePercent());

        recordBurst(payment, 3, 50);
        record(payment, 6, 50, SUCCESS);
        record(payment, 11, 600, SUCCESS);
        assertEquals(50, payment.intakePercent());
        time.addAndGet(window.toNanos());
        assertEquals(32, payment.limit());
        assertEquals(100, payment.intakePercent());

        recordBurst(payment, 5, 50);
        record(payment, 89, 50, SUCCESS);
        record(payment, 6, 600, SUCCESS);
        assertEquals(100, payment.intakePercent());
        time.addAndGet(window.toNanos());
        assertEquals(32, payment.limit());
        assertEquals(75, payment.intakePercent());

        recordBurst(payment, 5, 50);
        record(payment, 89, 50, SUCCESS);
        record(payment, 6, 600, SUCCESS);
        time.addAndGet(window.toNanos());
        assertEquals(25, payment.limit());
        assertEquals(78, payment.intakePercent());
        assertEquals(25, payment.protectedPaymentLimit());

        time.addAndGet(window.toNanos());
        assertEquals(25, payment.limit());
        time.addAndGet(window.toNanos());
        assertEquals(25, payment.limit());
        assertEquals(100, payment.intakePercent());
        recordBurst(payment, 5, 50);
        record(payment, 89, 50, SUCCESS);
        record(payment, 6, 300, SUCCESS);
        assertEquals(75, payment.intakePercent());

        time.addAndGet(window.toNanos() * 2);
        assertEquals(100, payment.intakePercent());
    }

    @Test
    void holdsOnlyTimeRestorationWhenUrgentPaymentsStillUseMostSlots() {
        var policy = new AdaptiveConcurrencyLimiter.Policy(4, 32, 128, WINDOW, 100, Duration.ofMillis(250));
        var payment = new AdaptiveConcurrencyLimiter(policy, time::get);
        for (int target : new int[]{25, 20, 16}) {
            record(payment, 100, 600, SUCCESS);
            time.addAndGet(WINDOW.toNanos());
            assertEquals(target, payment.limit());
        }
        assertEquals(3, payment.severeCuts());
        assertEquals(0, payment.errorCuts());
        assertEquals(0, payment.tailCuts());
        for (int i = 0; i < 16; i++) {
            assertTrue(payment.tryAcquire());
        }
        time.addAndGet(WINDOW.toNanos() * 184 / 100);
        var full = payment.intake(false, true);
        assertEquals(16, full.inFlight());
        assertEquals(full.inFlight(), full.limit());
        assertEquals(50, full.percent());
        assertFalse(full.recoveryPressure());
        payment.complete(0, NEUTRAL);
        var normal = payment.intake(false, false);
        assertEquals(15, normal.inFlight());
        assertEquals(71, normal.percent());
        assertTrue(normal.recoveryPressure());
        var held = payment.intake(false, true);
        assertEquals(50, held.baseline());
        assertEquals(50, held.percent());
        assertEquals(16, payment.protectedPaymentLimit());
        assertEquals(16, full.inFlight());
        for (int i = 0; i < 3; i++) {
            payment.complete(0, NEUTRAL);
        }
        assertEquals(71, payment.intake(false, true).percent());
        assertFalse(payment.intake(false, true).recoveryPressure());
        time.addAndGet(4 * WINDOW.toNanos());
        assertEquals(100, payment.intake(false, true).percent());
        assertEquals(20, payment.protectedPaymentLimit());
    }

    @Test
    void emergencyCountsIdentifyTheTriggerAndIgnoreNormalRecovery() {
        record(limiter, 100, 10, FAILURE);
        assertEquals(8, endWindow());
        assertEquals(1, limiter.errorCuts());
        for (int i = 0; i < 2; i++) {
            record(limiter, 94, 10, SUCCESS);
            record(limiter, 6, 220, SUCCESS);
            endWindow();
        }
        assertEquals(1, limiter.tailCuts());
        assertEquals(0, limiter.severeCuts());
        record(limiter, 100, 10, SUCCESS);
        endWindow();
        assertEquals(1, limiter.errorCuts());
        assertEquals(1, limiter.tailCuts());
    }

    @Test
    void earlyIntakeLowersShareOnSevereOrHalfCapacitySlownessAndRecoversSmoothlyWithoutChangingLimits() {
        var window = Duration.ofSeconds(2);
        var payment = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(4, 32, 128, window, 100, Duration.ofMillis(250)), time::get);

        assertEquals(100, payment.intakePercent(false));
        assertEquals(100, payment.intakePercent(true));

        recordBurst(payment, 10, 300);
        record(payment, 10, 300, SUCCESS);
        assertEquals(100, payment.intakePercent(false));
        assertEquals(100, payment.intakePercent(true));
        time.addAndGet(window.toNanos());
        assertEquals(32, payment.limit());

        recordBurst(payment, 5, 50);
        record(payment, 13, 50, SUCCESS);
        record(payment, 2, 600, SUCCESS);
        assertEquals(100, payment.intakePercent(false));
        assertEquals(75, payment.intakePercent(true));
        assertEquals(32, payment.limit());
        time.addAndGet(window.toNanos());
        assertEquals(100, payment.intakePercent(true));

        recordBurst(payment, 16, 50);
        record(payment, 2, 50, SUCCESS);
        record(payment, 2, 300, SUCCESS);
        assertEquals(100, payment.intakePercent(false));
        assertEquals(75, payment.intakePercent(true));
        assertEquals(32, payment.limit());
        time.addAndGet(window.toNanos());
        assertEquals(100, payment.intakePercent(true));

        record(payment, 100, 600, SUCCESS);
        time.addAndGet(window.toNanos());
        assertEquals(25, payment.limit());
        assertEquals(78, payment.intakePercent(false));
        assertEquals(50, payment.intakePercent(true));
        assertEquals(25, payment.protectedPaymentLimit());
        for (int expected : new int[]{50, 50, 62, 75, 87, 100}) {
            time.addAndGet(window.toNanos() / 2);
            assertEquals(expected, payment.intakePercent(true));
            assertTrue(payment.intakePercent(true) <= payment.intakePercent(false));
        }
        assertEquals(25, payment.limit());
    }

    @Test
    void paymentReserveDenialReportsExactCauseForEveryGuard() {
        var reasons = new java.util.ArrayList<AdaptiveConcurrencyLimiter.ReserveDenial>();

        var capped = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(2, 4, 4, WINDOW, 100, Duration.ofMillis(100)), time::get);
        for (int i = 0; i < 4; i++) {
            assertEquals(AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED, capped.acquirePayment(true, false, reasons::add));
        }
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, capped.acquirePayment(true, false, reasons::add));
        assertEquals(java.util.List.of(AdaptiveConcurrencyLimiter.ReserveDenial.HARD_CAP), reasons);
        reasons.clear();

        var healthy = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(2, 4, 8, WINDOW, 100, Duration.ofMillis(100)), time::get);
        for (int i = 0; i < 4; i++) {
            assertEquals(AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED, healthy.acquirePayment(true, false, reasons::add));
        }
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.RESERVED, healthy.acquirePayment(true, false, reasons::add));
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, healthy.acquirePayment(true, false, reasons::add));
        assertEquals(java.util.List.of(AdaptiveConcurrencyLimiter.ReserveDenial.RESERVE_EXHAUSTED), reasons);
        for (int i = 0; i < 5; i++) {
            healthy.complete(0, NEUTRAL);
        }
        reasons.clear();

        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED, healthy.acquirePayment(true, false, reasons::add));
        healthy.complete(Duration.ofMillis(201).toNanos(), SUCCESS);
        for (int i = 0; i < 4; i++) {
            assertEquals(AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED, healthy.acquirePayment(true, false, reasons::add));
        }
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, healthy.acquirePayment(true, false, reasons::add));
        assertEquals(java.util.List.of(AdaptiveConcurrencyLimiter.ReserveDenial.SEVERE_LATENCY), reasons);
        for (int i = 0; i < 4; i++) {
            healthy.complete(0, NEUTRAL);
        }
        reasons.clear();

        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED, healthy.acquirePayment(true, false, reasons::add));
        healthy.complete(10, FAILURE);
        for (int i = 0; i < 4; i++) {
            assertEquals(AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED, healthy.acquirePayment(true, false, reasons::add));
        }
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, healthy.acquirePayment(true, false, reasons::add));
        assertEquals(java.util.List.of(AdaptiveConcurrencyLimiter.ReserveDenial.FAILURES), reasons);
        for (int i = 0; i < 4; i++) {
            healthy.complete(0, NEUTRAL);
        }
        reasons.clear();

        var gentle = new AdaptiveConcurrencyLimiter(
                new AdaptiveConcurrencyLimiter.Policy(2, 10, 12, WINDOW, 100, Duration.ofMillis(100)), time::get);
        for (int w = 0; w < 2; w++) {
            recordBurst(gentle, 8, 20);
            record(gentle, 86, 20, SUCCESS);
            record(gentle, 6, 110, SUCCESS);
            time.addAndGet(WINDOW.toNanos());
        }
        assertEquals(9, gentle.limit());
        for (int i = 0; i < 9; i++) {
            assertEquals(AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED, gentle.acquirePayment(true, false, reasons::add));
        }
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED, gentle.acquirePayment(true, false, reasons::add));
        assertEquals(java.util.List.of(AdaptiveConcurrencyLimiter.ReserveDenial.RECENT_CUT), reasons);
        for (int i = 0; i < 9; i++) {
            gentle.complete(0, NEUTRAL);
        }
        reasons.clear();

        record(gentle, 100, 10, FAILURE);
        time.addAndGet(WINDOW.toNanos());
        assertEquals(7, gentle.limit());
        for (int i = 0; i < 7; i++) {
            assertEquals(AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED, gentle.acquirePayment(true, false, reasons::add));
        }
        assertEquals(AdaptiveConcurrencyLimiter.Acquisition.SATURATED,
                gentle.acquirePayment(true, false, cause -> {
                    reasons.add(cause);
                    throw new IllegalStateException("counter unavailable");
                }));
        assertEquals(java.util.List.of(AdaptiveConcurrencyLimiter.ReserveDenial.URGENT_CUT), reasons);
        assertEquals(7, gentle.inFlight());
    }

    private void recordSlowWindow() {
        recordBurst(limiter, 8, 20);
        record(limiter, 86, 20, SUCCESS);
        record(limiter, 6, 110, SUCCESS);
    }

    private void recordHealthyWindowWithFailure() {
        recordBurst(limiter, 8, 20);
        record(limiter, 190, 20, SUCCESS);
        record(limiter, 1, 80, SUCCESS);
        record(limiter, 1, 0, FAILURE);
    }

    private static void recordBurst(AdaptiveConcurrencyLimiter target, int count, long millis) {
        for (int i = 0; i < count; i++) {
            assertTrue(target.tryAcquire());
        }
        for (int i = 0; i < count; i++) {
            target.complete(Duration.ofMillis(millis).toNanos(), SUCCESS);
        }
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
