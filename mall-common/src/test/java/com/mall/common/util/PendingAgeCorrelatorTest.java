package com.mall.common.util;

import com.mall.common.util.PendingAgeCorrelator.Anomaly;
import com.mall.common.util.PendingAgeCorrelator.RawSample;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PendingAgeCorrelatorTest {

    private static long ms(long millis) {
        return Duration.ofMillis(millis).toNanos();
    }

    @Test
    void detectsCrossTransactionSkewWithoutTriggeringClockJump() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        var first = correlator.evaluate(ms(0), ms(3), RawSample.empty(10_000L, 10_003L));
        assertEquals(0L, first.effectiveAgeMillis());
        assertTrue(first.anomalies().isEmpty());

        var second = correlator.evaluate(ms(250), ms(254),
                RawSample.pending(10_245L, 10_254L, "O1", 10_252L, -7L, 2L));
        assertEquals(2L, second.rawAgeMillis());
        assertEquals(2L, second.effectiveAgeMillis());
        assertEquals(0L, second.clockShiftMillis());
        assertFalse(second.uncalibrated());
        assertTrue(second.anomalies().contains(Anomaly.CROSS_TX_SKEW));
        assertFalse(second.anomalies().contains(Anomaly.CLOCK_BACKWARD));
    }

    @Test
    void backwardClockStepPreservesRawNegativeEvidenceAndReconstructsHealthyAge() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        correlator.evaluate(ms(0), ms(4), RawSample.pending(10_000L, 10_004L, "O1", 9_900L, 100L, 104L));

        var stepped = correlator.evaluate(ms(250), ms(255),
                RawSample.pending(9_800L, 9_804L, "O2", 10_100L, -300L, -296L));
        assertEquals(-296L, stepped.rawAgeMillis());
        assertEquals(159L, stepped.effectiveAgeMillis());
        assertTrue(stepped.clockShiftMillis() < 0);
        assertFalse(stepped.uncalibrated());
        assertTrue(stepped.anomalies().contains(Anomaly.CLOCK_BACKWARD));

        var followUp = correlator.evaluate(ms(500), ms(504),
                RawSample.pending(10_050L, 10_054L, "O3", 10_100L, -50L, -46L));
        assertEquals(-46L, followUp.rawAgeMillis());
        assertEquals(409L, followUp.effectiveAgeMillis());
        assertFalse(followUp.uncalibrated());

        var recovered = correlator.evaluate(ms(750), ms(754),
                RawSample.pending(10_300L, 10_304L, "O4", 10_280L, 20L, 24L));
        assertEquals(24L, recovered.effectiveAgeMillis());
        assertTrue(recovered.anomalies().isEmpty());
    }

    @Test
    void backwardClockStepNeverHidesRealBacklogOnSameOrEarlierPendingRow() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        correlator.evaluate(ms(0), ms(4), RawSample.pending(10_000L, 10_004L, "O1", 9_400L, 600L, 604L));

        var sameRow = correlator.evaluate(ms(250), ms(255),
                RawSample.pending(9_800L, 9_804L, "O1", 9_400L, 400L, 404L));
        assertEquals(404L, sameRow.rawAgeMillis());
        assertTrue(sameRow.effectiveAgeMillis() > 750L);
        assertTrue(sameRow.anomalies().contains(Anomaly.CLOCK_BACKWARD));

        var otherOldRow = correlator.evaluate(ms(500), ms(504),
                RawSample.pending(10_050L, 10_054L, "O2", 9_410L, 640L, 644L));
        assertTrue(otherOldRow.effectiveAgeMillis() > 750L);
    }

    @Test
    void forwardClockJumpAvoidsFalseBacklogYetStillCatchesRealBacklog() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        correlator.evaluate(ms(0), ms(5), RawSample.pending(10_000L, 10_005L, "O1", 9_950L, 50L, 55L));

        var jumpedHealthy = correlator.evaluate(ms(250), ms(255),
                RawSample.pending(11_250L, 11_255L, "O1", 9_950L, 1_300L, 1_305L));
        assertEquals(1_305L, jumpedHealthy.rawAgeMillis());
        assertTrue(jumpedHealthy.effectiveAgeMillis() >= 250L && jumpedHealthy.effectiveAgeMillis() <= 320L);
        assertTrue(jumpedHealthy.clockShiftMillis() > 0);
        assertTrue(jumpedHealthy.anomalies().contains(Anomaly.CLOCK_FORWARD));

        var sameRowStillWaiting = correlator.evaluate(ms(500), ms(505),
                RawSample.pending(11_500L, 11_505L, "O1", 9_950L, 1_550L, 1_555L));
        assertTrue(sameRowStillWaiting.effectiveAgeMillis() >= 500L && sameRowStillWaiting.effectiveAgeMillis() <= 570L);

        var sameRowOverdue = correlator.evaluate(ms(750), ms(755),
                RawSample.pending(11_750L, 11_755L, "O1", 9_950L, 1_800L, 1_805L));
        assertTrue(sameRowOverdue.effectiveAgeMillis() > 750L);
    }

    @Test
    void uncalibratedNegativeAgeStaleGapAndOscillatingClockFailClosed() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        var coldNegative = correlator.evaluate(ms(0), ms(4),
                RawSample.pending(10_000L, 10_004L, "O1", 10_200L, -200L, -196L));
        assertTrue(coldNegative.uncalibrated());
        assertEquals(-1L, coldNegative.effectiveAgeMillis());
        assertTrue(coldNegative.anomalies().contains(Anomaly.UNCALIBRATED));

        correlator.evaluate(ms(250), ms(254), RawSample.empty(10_250L, 10_254L));
        var staleNegative = correlator.evaluate(ms(1_500), ms(1_504),
                RawSample.pending(11_000L, 11_004L, "O2", 11_100L, -100L, -96L));
        assertTrue(staleNegative.staleGap());
        assertTrue(staleNegative.uncalibrated());
        assertTrue(staleNegative.anomalies().contains(Anomaly.SCHEDULE_DELAY));

        correlator.reset();
        correlator.evaluate(ms(2_000), ms(2_004), RawSample.pending(20_000L, 20_004L, "O3", 19_950L, 50L, 54L));
        correlator.evaluate(ms(2_250), ms(2_254), RawSample.pending(21_250L, 21_254L, "O3", 19_950L, 1_300L, 1_304L));
        var oscillating = correlator.evaluate(ms(2_500), ms(2_504),
                RawSample.pending(20_500L, 20_504L, "O3", 19_950L, 550L, 554L));
        assertTrue(oscillating.uncalibrated());
        assertEquals(-1L, oscillating.effectiveAgeMillis());
    }

    @Test
    void vmForwardRateSlewFollowedByBackwardSnapStaysCalibratedAndPostJumpFreshRowStaysHealthy() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        long mono = 0L;
        long db = 10_000L;
        correlator.evaluate(ms(mono), ms(mono + 4), RawSample.empty(db, db + 4));
        for (int i = 1; i <= 6; i++) {
            mono += 250L;
            db += 270L;
            var sample = correlator.evaluate(ms(mono), ms(mono + 4),
                    RawSample.pending(db, db + 4, "S" + i, db - 22L, 22L, 26L));
            assertFalse(sample.uncalibrated());
            assertEquals(26L, sample.effectiveAgeMillis());
        }
        mono += 250L;
        long beforeSnapDb = db;
        db = beforeSnapDb + 250L - 400L;
        var snapped = correlator.evaluate(ms(mono), ms(mono + 4),
                RawSample.pending(db, db + 4, "S7", beforeSnapDb + 120L, -270L, -266L));
        assertFalse(snapped.uncalibrated());
        assertTrue(snapped.anomalies().contains(Anomaly.CLOCK_BACKWARD));
        assertTrue(snapped.effectiveAgeMillis() >= 130L && snapped.effectiveAgeMillis() <= 150L);

        correlator.reset();
        correlator.evaluate(ms(0), ms(4), RawSample.empty(30_000L, 30_004L));
        correlator.evaluate(ms(250), ms(254), RawSample.pending(31_250L, 31_254L, "F1", 30_200L, 1_050L, 1_054L));
        var freshAfterJump = correlator.evaluate(ms(500), ms(504),
                RawSample.pending(31_500L, 31_504L, "F2", 31_478L, 22L, 26L));
        assertFalse(freshAfterJump.uncalibrated());
        assertEquals(26L, freshAfterJump.effectiveAgeMillis());
    }

    @Test
    void postStepFreshRowAfterLargeBackwardStepRespectsBoundedPreStepUpperBoundAndRecoversOnDrain() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        correlator.evaluate(ms(0), ms(2), RawSample.pending(10_000L, 10_002L, "O1", 9_660L, 340L, 342L));
        var postStepFresh = correlator.evaluate(ms(200), ms(202),
                RawSample.pending(9_553L, 9_555L, "O2", 9_383L, 170L, 172L));
        assertFalse(postStepFresh.uncalibrated());
        assertTrue(postStepFresh.anomalies().contains(Anomaly.CLOCK_BACKWARD));
        assertEquals(172L, postStepFresh.rawAgeMillis());
        assertEquals(544L, postStepFresh.effectiveAgeMillis());
        assertTrue(postStepFresh.clockShiftMillis() <= -600L);
        assertTrue(postStepFresh.backwardAdjustmentMillis() >= 600L);

        var drained = correlator.evaluate(ms(400), ms(402), RawSample.empty(9_753L, 9_755L));
        assertEquals(0L, drained.effectiveAgeMillis());
        assertEquals(0L, drained.backwardAdjustmentMillis());

        var healthyAfterDrain = correlator.evaluate(ms(600), ms(602),
                RawSample.pending(9_953L, 9_955L, "O3", 9_900L, 53L, 55L));
        assertEquals(55L, healthyAfterDrain.effectiveAgeMillis());
        assertEquals(0L, healthyAfterDrain.backwardAdjustmentMillis());
    }

    @Test
    void backwardClockStepCannotMaskOlderPreStepRowOrMultipleHiddenRows() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        for (long i = 0; i < 3; i++) {
            long db = 9_500L + i * 250L;
            long t = ms(i * 250L);
            var eval = correlator.evaluate(t, t, RawSample.pending(db, db, "A", 9_400L, db - 9_400L, db - 9_400L));
            assertEquals(db - 9_400L, eval.effectiveAgeMillis());
        }
        var maskedByB = correlator.evaluate(ms(750), ms(750),
                RawSample.pending(9_450L, 9_450L, "B", 9_300L, 150L, 150L));
        assertEquals(150L, maskedByB.rawAgeMillis());
        assertEquals(850L, maskedByB.effectiveAgeMillis());
        assertEquals(800L, maskedByB.backwardAdjustmentMillis());
        assertTrue(maskedByB.anomalies().contains(Anomaly.CLOCK_BACKWARD));

        var resurfacedA = correlator.evaluate(ms(1_000), ms(1_000),
                RawSample.pending(9_700L, 9_700L, "A", 9_400L, 300L, 300L));
        assertEquals(300L, resurfacedA.rawAgeMillis());
        assertEquals(1_100L, resurfacedA.effectiveAgeMillis());
        assertEquals(800L, resurfacedA.backwardAdjustmentMillis());

        var hiddenA2 = correlator.evaluate(ms(1_250), ms(1_250),
                RawSample.pending(9_950L, 9_950L, "A2", 9_450L, 500L, 500L));
        assertEquals(500L, hiddenA2.rawAgeMillis());
        assertEquals(1_300L, hiddenA2.effectiveAgeMillis());
        assertEquals(800L, hiddenA2.backwardAdjustmentMillis());

        var beyondCeiling = correlator.evaluate(ms(1_750), ms(1_750),
                RawSample.pending(10_450L, 10_450L, "C", 10_410L, 40L, 40L));
        assertEquals(40L, beyondCeiling.effectiveAgeMillis());
        assertEquals(0L, beyondCeiling.backwardAdjustmentMillis());
    }

    @Test
    void sampleFailureSlowSampleAndStaleGapPreserveUnverifiedBackwardEpochUntilDrain() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        correlator.evaluate(ms(0), ms(2), RawSample.pending(10_000L, 10_002L, "A", 9_400L, 600L, 602L));
        var stepped = correlator.evaluate(ms(250), ms(252),
                RawSample.pending(8_250L, 8_252L, "A", 9_400L, -1_150L, -1_148L));
        assertTrue(stepped.effectiveAgeMillis() > 750L);

        correlator.onSampleFailure();
        var afterFailureStillOld = correlator.evaluate(ms(500), ms(502),
                RawSample.pending(9_500L, 9_502L, "A", 9_400L, 100L, 102L));
        assertTrue(afterFailureStillOld.uncalibrated());
        assertEquals(-1L, afterFailureStillOld.effectiveAgeMillis());
        assertTrue(afterFailureStillOld.anomalies().contains(Anomaly.UNCALIBRATED));

        var slowSample = correlator.evaluate(ms(750), ms(1_600),
                RawSample.pending(10_400L, 11_250L, "C", 10_350L, 50L, 900L));
        assertTrue(slowSample.uncalibrated());
        assertEquals(-1L, slowSample.effectiveAgeMillis());
        assertTrue(slowSample.anomalies().contains(Anomaly.SCHEDULE_DELAY));

        var staleGapStillOld = correlator.evaluate(ms(3_000), ms(3_002),
                RawSample.pending(10_100L, 10_102L, "A", 9_400L, 700L, 702L));
        assertTrue(staleGapStillOld.uncalibrated());
        assertEquals(-1L, staleGapStillOld.effectiveAgeMillis());

        var drained = correlator.evaluate(ms(3_250), ms(3_252), RawSample.empty(10_350L, 10_352L));
        assertFalse(drained.uncalibrated());
        assertEquals(0L, drained.effectiveAgeMillis());
    }

    @Test
    void slowSampleOnNormalQueueFailsClosedEvenWhenEmpty() {
        var correlator = new PendingAgeCorrelator(750L, ms(750));
        correlator.evaluate(ms(0), ms(2), RawSample.empty(10_000L, 10_002L));
        var slow = correlator.evaluate(ms(250), ms(1_100), RawSample.empty(10_250L, 11_100L));
        assertTrue(slow.uncalibrated());
        assertEquals(-1L, slow.effectiveAgeMillis());
        assertTrue(slow.anomalies().contains(Anomaly.SCHEDULE_DELAY));
        assertTrue(slow.anomalies().contains(Anomaly.UNCALIBRATED));
    }

    @Test
    void backwardStepAcrossFailureStaleGapOrSlowSampleCannotReopenForSameOrMaskedOldRow() {
        for (String kind : new String[]{"failed", "stale", "slow"}) {
            var correlator = new PendingAgeCorrelator(750L, ms(750));
            correlator.evaluate(ms(0), ms(0), RawSample.pending(9_500L, 9_500L, "A", 9_400L, 100L, 100L));
            correlator.evaluate(ms(250), ms(250), RawSample.pending(9_750L, 9_750L, "A", 9_400L, 350L, 350L));
            correlator.evaluate(ms(500), ms(500), RawSample.pending(10_000L, 10_000L, "A", 9_400L, 600L, 600L));
            if ("failed".equals(kind)) {
                correlator.onSampleFailure();
            } else if ("slow".equals(kind)) {
                var slow = correlator.evaluate(ms(750), ms(1_600),
                        RawSample.pending(10_000L, 10_100L, "A", 9_400L, 600L, 700L));
                assertTrue(slow.uncalibrated());
            }
            long next = "failed".equals(kind) ? 1_000L : 1_850L;
            for (int k = 0; k < 3; k++) {
                long t = ms(next + 250L * k);
                long db = 9_450L + 250L * k;
                var sameRow = correlator.evaluate(t, t, RawSample.pending(db, db, "A", 9_400L, db - 9_400L, db - 9_400L));
                assertTrue(sameRow.effectiveAgeMillis() > 750L, kind + " k=" + k + " age=" + sameRow.effectiveAgeMillis());
            }
            var drained = correlator.evaluate(ms(next + 750L), ms(next + 750L), RawSample.empty(10_200L, 10_200L));
            assertEquals(0L, drained.effectiveAgeMillis());
            assertFalse(drained.uncalibrated());
            var fresh = correlator.evaluate(ms(next + 1_000L), ms(next + 1_000L),
                    RawSample.pending(10_450L, 10_450L, "N", 10_420L, 30L, 30L));
            assertEquals(30L, fresh.effectiveAgeMillis());
            assertFalse(fresh.uncalibrated());
        }

        for (String kind : new String[]{"failed", "stale", "slow"}) {
            var correlator = new PendingAgeCorrelator(750L, ms(750));
            correlator.evaluate(ms(0), ms(0), RawSample.pending(9_500L, 9_500L, "A", 9_400L, 100L, 100L));
            correlator.evaluate(ms(250), ms(250), RawSample.pending(9_750L, 9_750L, "A", 9_400L, 350L, 350L));
            correlator.evaluate(ms(500), ms(500), RawSample.pending(10_000L, 10_000L, "A", 9_400L, 600L, 600L));
            if ("failed".equals(kind)) {
                correlator.onSampleFailure();
            } else if ("slow".equals(kind)) {
                correlator.evaluate(ms(750), ms(1_600), RawSample.pending(10_000L, 10_100L, "A", 9_400L, 600L, 700L));
            }
            long next = "failed".equals(kind) ? 1_000L : 1_850L;
            var masked = correlator.evaluate(ms(next), ms(next),
                    RawSample.pending(9_450L, 9_450L, "B", 9_300L, 150L, 150L));
            assertTrue(masked.effectiveAgeMillis() > 750L, kind + " masked age=" + masked.effectiveAgeMillis());
            assertTrue(masked.anomalies().contains(Anomaly.CLOCK_BACKWARD));
            var resurfaced = correlator.evaluate(ms(next + 250L), ms(next + 250L),
                    RawSample.pending(9_700L, 9_700L, "A", 9_400L, 300L, 300L));
            assertTrue(resurfaced.effectiveAgeMillis() > 750L);
        }
    }
}
