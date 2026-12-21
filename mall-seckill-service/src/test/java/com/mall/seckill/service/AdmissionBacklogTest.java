package com.mall.seckill.service;

import com.mall.common.exception.BizException;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.AdmissionMapper.BacklogSample;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AdmissionBacklogTest {

    private static long ms(long millis) {
        return Duration.ofMillis(millis).toNanos();
    }

    private static BacklogSample emptySample(long dbNowMs) {
        return new BacklogSample(dbNowMs, dbNowMs, null, null, null, null);
    }

    private static BacklogSample pendingSample(long dbNowMs, String orderId, long ageMs) {
        return new BacklogSample(dbNowMs, dbNowMs, orderId, dbNowMs - ageMs, ageMs, ageMs);
    }

    @Test
    void onlyProvenRecordFailuresCanIsolateAScopeAndRecoveryNeedsThreeObservations() {
        var mapper = mock(AdmissionMapper.class);
        var metrics = new SimpleMeterRegistry();
        var clock = new AtomicLong(ms(1_000));
        var guard = new AdmissionBacklog(mapper, metrics, Duration.ofMillis(750), Duration.ofSeconds(5),
                true, new MockEnvironment(), clock::get);
        when(mapper.sampleBacklog()).thenReturn(
                pendingSample(10_000, "O1", 1000),
                pendingSample(10_250, "O1", 1250),
                pendingSample(10_500, "O1", 1500),
                emptySample(10_750),
                emptySample(11_000),
                emptySample(11_250),
                pendingSample(11_500, "O2", 1000),
                pendingSample(11_750, "O2", 1250),
                pendingSample(12_000, "O2", 1500),
                pendingSample(12_250, "O2", 1750));
        var poison = new AdmissionMapper.Overdue(10, true);
        when(mapper.overdue(750, 257)).thenReturn(List.of(poison));
        for (int i = 0; i < 3; i++) {
            guard.sample();
            clock.addAndGet(ms(250));
        }
        assertNotNull(guard.capacityRejection(10));
        assertNull(guard.capacityRejection(20));
        assertDoesNotThrow(guard::requireCapacity);
        assertEquals(1, metrics.get("mall.seckill.admission.isolated.scopes").gauge().value());

        guard.sample();
        clock.addAndGet(ms(250));
        guard.sample();
        clock.addAndGet(ms(250));
        assertNotNull(guard.capacityRejection(10));
        guard.sample();
        assertNull(guard.capacityRejection(10));

        clock.addAndGet(ms(250));
        when(mapper.overdue(750, 257)).thenReturn(List.of(poison, new AdmissionMapper.Overdue(20, false)));
        guard.sample();
        assertNotNull(guard.capacityRejection(30));
        assertThrows(BizException.class, guard::requireCapacity);

        when(mapper.overdue(750, 257)).thenReturn(Collections.nCopies(257, poison));
        for (int i = 0; i < 3; i++) {
            clock.addAndGet(ms(250));
            guard.sample();
        }
        assertNotNull(guard.capacityRejection(30));
        metrics.close();
    }

    @Test
    void blocksBeforeKafkaSeesOverdueReceiptsAndRequiresFreshRecoverySamples() {
        var mapper = mock(AdmissionMapper.class);
        var registry = new SimpleMeterRegistry();
        var clock = new AtomicLong(ms(1_000));
        try {
            var guard = new AdmissionBacklog(mapper, registry, Duration.ofMillis(750), Duration.ofMillis(750),
                    true, new MockEnvironment(), clock::get);
            assertFalse(guard.draining());
            when(mapper.sampleBacklog()).thenReturn(
                    emptySample(10_000),
                    pendingSample(10_250, "O1", 730),
                    pendingSample(10_500, "O2", 750),
                    pendingSample(10_750, "O3", 751),
                    emptySample(11_000),
                    emptySample(12_000),
                    emptySample(12_250),
                    emptySample(12_500))
                    .thenThrow(new IllegalStateException("DB unavailable"));
            assertThrows(BizException.class, guard::requireCapacity);
            guard.sample();
            clock.addAndGet(ms(250));
            guard.sample();
            assertFalse(guard.permits(clock.get()));
            clock.addAndGet(ms(250));
            guard.sample();
            assertTrue(guard.permits(clock.get()));
            assertDoesNotThrow(guard::requireCapacity);
            assertFalse(guard.permits(clock.get() + ms(751)));

            clock.addAndGet(ms(250));
            guard.sample();
            assertFalse(guard.permits(clock.get()));

            clock.addAndGet(ms(250));
            guard.sample();
            clock.addAndGet(ms(1_000));
            guard.sample();
            clock.addAndGet(ms(250));
            guard.sample();
            assertFalse(guard.permits(clock.get()));
            clock.addAndGet(ms(250));
            guard.sample();
            assertTrue(guard.permits(clock.get()));

            clock.addAndGet(ms(250));
            guard.sample();
            assertFalse(guard.permits(clock.get()));
            assertEquals(1.0, registry.get("mall.seckill.admission.backlog.sample.errors").counter().count());
            assertFalse(guard.draining());
        } finally {
            registry.close();
        }
    }

    @Test
    void backwardClockStepDoesNotFalselyRejectHealthyQueueAndStillBlocksRealBacklog() {
        var mapper = mock(AdmissionMapper.class);
        var registry = new SimpleMeterRegistry();
        var clock = new AtomicLong(ms(1_000));
        try {
            var guard = new AdmissionBacklog(mapper, registry, Duration.ofMillis(750), Duration.ofMillis(750),
                    true, new MockEnvironment(), clock::get);
            when(mapper.sampleBacklog()).thenReturn(
                    emptySample(10_000),
                    pendingSample(10_250, "O1", 120),
                    pendingSample(10_500, "O2", 109),
                    new BacklogSample(10_300, 10_300, "O3", 10_576L, -276L, -276L),
                    emptySample(10_550),
                    pendingSample(10_800, "O4", 600),
                    new BacklogSample(10_600, 10_600, "O4", 10_200L, 400L, 400L));
            for (int i = 0; i < 3; i++) {
                guard.sample();
                clock.addAndGet(ms(250));
            }
            assertTrue(guard.permits(clock.get() - ms(250)));

            guard.sample();
            assertTrue(guard.permits(clock.get()));
            assertNull(guard.capacityRejection(1));
            assertEquals(-276.0, registry.get("mall.seckill.admission.oldest.pending.raw.ms").gauge().value());
            assertEquals(174.0, registry.get("mall.seckill.admission.oldest.pending.ms").gauge().value());
            assertEquals(1.0, registry.get("mall.seckill.admission.clock.anomalies").tag("kind", "backward").counter().count());

            clock.addAndGet(ms(250));
            guard.sample();
            assertTrue(guard.permits(clock.get()));

            clock.addAndGet(ms(250));
            guard.sample();
            assertTrue(guard.permits(clock.get()));

            clock.addAndGet(ms(250));
            guard.sample();
            assertFalse(guard.permits(clock.get()));
            assertThrows(BizException.class, guard::requireCapacity);
            assertEquals(400.0, registry.get("mall.seckill.admission.oldest.pending.raw.ms").gauge().value());
            assertTrue(registry.get("mall.seckill.admission.oldest.pending.ms").gauge().value() > 750.0);
        } finally {
            registry.close();
        }
    }

    @Test
    void forwardClockJumpAvoidsFalseTripWhilePreservingOverdueProtectionAndIsolation() {
        var mapper = mock(AdmissionMapper.class);
        var registry = new SimpleMeterRegistry();
        var clock = new AtomicLong(ms(1_000));
        try {
            var guard = new AdmissionBacklog(mapper, registry, Duration.ofMillis(750), Duration.ofMillis(750),
                    true, new MockEnvironment(), clock::get);
            when(mapper.sampleBacklog()).thenReturn(
                    emptySample(10_000),
                    pendingSample(10_250, "O1", 50),
                    pendingSample(10_500, "O2", 80),
                    new BacklogSample(11_750, 11_750, "O2", 10_420L, 1_330L, 1_330L),
                    new BacklogSample(12_000, 12_000, "O2", 10_420L, 1_580L, 1_580L),
                    new BacklogSample(12_250, 12_250, "O2", 10_420L, 1_830L, 1_830L));
            when(mapper.overdue(750, 257)).thenReturn(List.of(new AdmissionMapper.Overdue(42, true)));
            for (int i = 0; i < 3; i++) {
                guard.sample();
                clock.addAndGet(ms(250));
            }
            guard.sample();
            assertTrue(guard.permits(clock.get()));
            assertEquals(1_330.0, registry.get("mall.seckill.admission.oldest.pending.raw.ms").gauge().value());
            assertEquals(330.0, registry.get("mall.seckill.admission.oldest.pending.ms").gauge().value());
            assertEquals(1.0, registry.get("mall.seckill.admission.clock.anomalies").tag("kind", "forward").counter().count());

            clock.addAndGet(ms(250));
            guard.sample();
            assertTrue(guard.permits(clock.get()));

            clock.addAndGet(ms(250));
            guard.sample();
            assertNotNull(guard.capacityRejection(42));
            assertNull(guard.capacityRejection(99));
        } finally {
            registry.close();
        }
    }

    @Test
    void uncalibratedNegativeAgeAndCrossTxSkewFollowSafetyBoundaries() {
        var mapper = mock(AdmissionMapper.class);
        var registry = new SimpleMeterRegistry();
        var clock = new AtomicLong(ms(1_000));
        try {
            var guard = new AdmissionBacklog(mapper, registry, Duration.ofMillis(750), Duration.ofMillis(750),
                    true, new MockEnvironment(), clock::get);
            when(mapper.sampleBacklog()).thenReturn(
                    new BacklogSample(10_000, 10_000, "O1", 10_150L, -150L, -150L),
                    emptySample(10_250),
                    new BacklogSample(10_490, 10_500, "O2", 10_498L, -8L, 2L),
                    emptySample(10_750));
            guard.sample();
            assertFalse(guard.permits(clock.get()));
            assertEquals(1.0, registry.get("mall.seckill.admission.clock.anomalies").tag("kind", "uncalibrated").counter().count());

            for (int i = 0; i < 3; i++) {
                clock.addAndGet(ms(250));
                guard.sample();
            }
            assertTrue(guard.permits(clock.get()));
            assertEquals(1.0, registry.get("mall.seckill.admission.clock.anomalies").tag("kind", "cross_tx").counter().count());
        } finally {
            registry.close();
        }
    }

    @Test
    void deploymentDrainKeepsNewAdmissionClosedWithHealthySamples() {
        var registry = new SimpleMeterRegistry();
        var mapper = mock(AdmissionMapper.class);
        when(mapper.sampleBacklog()).thenReturn(emptySample(10_000), emptySample(10_250), emptySample(10_500));
        try {
            var guard = new AdmissionBacklog(mapper, registry, Duration.ofSeconds(1), Duration.ofSeconds(1), false, new MockEnvironment());
            guard.sample();
            guard.sample();
            guard.sample();
            assertTrue(guard.draining());
            assertThrows(BizException.class, guard::requireCapacity);
        } finally {
            registry.close();
        }
    }

    @Test
    void rawDrillObservesUnhealthyReceiptsButCannotOverrideDrainOrProduction() {
        var profiles = new MockEnvironment();
        profiles.setActiveProfiles("dev", "bench-raw");
        var registry = new SimpleMeterRegistry();
        try {
            var mapper = mock(AdmissionMapper.class);
            var observing = new AdmissionBacklog(mapper, registry, Duration.ZERO, Duration.ZERO, true, profiles);
            assertDoesNotThrow(observing::requireCapacity);
            assertEquals(0.0, registry.get("mall.seckill.admission.backlog.healthy").gauge().value());
            assertEquals(0.0, registry.get("mall.seckill.admission.backlog.enforcing").gauge().value());
            var drained = new AdmissionBacklog(mapper, registry, Duration.ZERO, Duration.ZERO, false, profiles);
            assertTrue(drained.draining());
            assertThrows(BizException.class, drained::requireCapacity);
            profiles.addActiveProfile("prod");
            var production = new AdmissionBacklog(mapper, registry, Duration.ZERO, Duration.ZERO, true, profiles);
            assertThrows(BizException.class, production::requireCapacity);
        } finally {
            registry.close();
        }
    }

    @Test
    void backwardClockStepCannotMaskHiddenBacklogAndRequiresDrainPlusThreeHealthySamples() {
        var mapper = mock(AdmissionMapper.class);
        var registry = new SimpleMeterRegistry();
        var clock = new AtomicLong(ms(1_000));
        try {
            var guard = new AdmissionBacklog(mapper, registry, Duration.ofMillis(750), Duration.ofMillis(750),
                    true, new MockEnvironment(), clock::get);
            when(mapper.sampleBacklog()).thenReturn(
                    pendingSample(9_500, "A", 100),
                    pendingSample(9_750, "A", 350),
                    pendingSample(10_000, "A", 600),
                    new BacklogSample(9_450, 9_450, "B", 9_300L, 150L, 150L),
                    new BacklogSample(9_700, 9_700, "A", 9_400L, 300L, 300L),
                    emptySample(9_950),
                    pendingSample(10_200, "C", 20),
                    pendingSample(10_450, "D", 30));
            when(mapper.overdue(-50L, 257)).thenReturn(List.of(new AdmissionMapper.Overdue(10L, false)));
            for (int i = 0; i < 3; i++) {
                guard.sample();
                clock.addAndGet(ms(250));
            }
            assertTrue(guard.permits(clock.get() - ms(250)));

            guard.sample();
            assertFalse(guard.permits(clock.get()));
            assertEquals(150.0, registry.get("mall.seckill.admission.oldest.pending.raw.ms").gauge().value());
            assertEquals(850.0, registry.get("mall.seckill.admission.oldest.pending.ms").gauge().value());

            clock.addAndGet(ms(250));
            guard.sample();
            assertFalse(guard.permits(clock.get()));
            assertEquals(300.0, registry.get("mall.seckill.admission.oldest.pending.raw.ms").gauge().value());
            assertEquals(1_100.0, registry.get("mall.seckill.admission.oldest.pending.ms").gauge().value());

            clock.addAndGet(ms(250));
            guard.sample();
            assertFalse(guard.permits(clock.get()));
            clock.addAndGet(ms(250));
            guard.sample();
            assertFalse(guard.permits(clock.get()));
            clock.addAndGet(ms(250));
            guard.sample();
            assertTrue(guard.permits(clock.get()));
        } finally {
            registry.close();
        }
    }

    @Test
    void databaseOutageDuringBackwardShiftCannotSilentlyReopenWithStaleOldRows() {
        var mapper = mock(AdmissionMapper.class);
        var registry = new SimpleMeterRegistry();
        var clock = new AtomicLong(ms(1_000));
        try {
            var guard = new AdmissionBacklog(mapper, registry, Duration.ofMillis(750), Duration.ofMillis(750),
                    true, new MockEnvironment(), clock::get);
            when(mapper.sampleBacklog())
                    .thenReturn(
                            pendingSample(9_500, "A", 100),
                            pendingSample(9_750, "A", 350),
                            pendingSample(10_000, "A", 600),
                            new BacklogSample(8_250, 8_250, "A", 9_400L, -1_150L, -1_150L))
                    .thenThrow(new IllegalStateException("db timeout"))
                    .thenReturn(
                            new BacklogSample(9_500, 9_500, "A", 9_400L, 100L, 100L),
                            new BacklogSample(9_750, 9_750, "A", 9_400L, 350L, 350L),
                            new BacklogSample(10_000, 10_000, "A", 9_400L, 600L, 600L),
                            emptySample(10_250),
                            emptySample(10_500),
                            emptySample(10_750));
            for (int i = 0; i < 4; i++) {
                guard.sample();
                clock.addAndGet(ms(250));
            }
            assertFalse(guard.permits(clock.get() - ms(250)));

            guard.sample();
            assertFalse(guard.permits(clock.get()));
            for (int i = 0; i < 3; i++) {
                clock.addAndGet(ms(250));
                guard.sample();
                assertFalse(guard.permits(clock.get()));
            }
            for (int i = 0; i < 2; i++) {
                clock.addAndGet(ms(250));
                guard.sample();
                assertFalse(guard.permits(clock.get()));
            }
            clock.addAndGet(ms(250));
            guard.sample();
            assertTrue(guard.permits(clock.get()));
        } finally {
            registry.close();
        }
    }
}
