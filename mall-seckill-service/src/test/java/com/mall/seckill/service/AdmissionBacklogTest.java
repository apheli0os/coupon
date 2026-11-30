package com.mall.seckill.service;

import com.mall.common.exception.BizException;
import com.mall.seckill.mapper.AdmissionMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AdmissionBacklogTest {
    @Test
    void blocksBeforeKafkaSeesOverdueReceiptsAndRequiresFreshRecoverySamples() {
        var mapper = mock(AdmissionMapper.class);
        var registry = new SimpleMeterRegistry();
        try {
            var guard = new AdmissionBacklog(mapper, registry, Duration.ofMillis(750), Duration.ofMillis(750), true, new MockEnvironment());
            when(mapper.oldestPendingMillis()).thenReturn(0L, 730L, 750L, 751L, 0L, 0L, 0L)
                    .thenThrow(new IllegalStateException("DB unavailable"));
            assertThrows(BizException.class, guard::requireCapacity);
            long now = System.nanoTime();
            guard.sample(now);
            guard.sample(now);
            assertFalse(guard.permits(now));
            guard.sample(now);
            assertTrue(guard.permits(now));
            assertDoesNotThrow(guard::requireCapacity);
            assertFalse(guard.permits(now + Duration.ofMillis(751).toNanos()));
            guard.sample(now);
            assertFalse(guard.permits(now));
            guard.sample(now);
            long fresh = now + Duration.ofSeconds(1).toNanos();
            guard.sample(fresh);
            guard.sample(fresh);
            assertFalse(guard.permits(fresh));
            guard.sample(fresh);
            assertFalse(guard.permits(fresh));
        } finally {
            registry.close();
        }
    }

    @Test
    void deploymentDrainKeepsNewAdmissionClosedWithHealthySamples() {
        var registry = new SimpleMeterRegistry();
        try {
            var guard = new AdmissionBacklog(mock(AdmissionMapper.class), registry, Duration.ofSeconds(1), Duration.ofSeconds(1), false, new MockEnvironment());
            guard.sample();
            guard.sample();
            guard.sample();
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
            assertThrows(BizException.class, drained::requireCapacity);
            profiles.addActiveProfile("prod");
            var production = new AdmissionBacklog(mapper, registry, Duration.ZERO, Duration.ZERO, true, profiles);
            assertThrows(BizException.class, production::requireCapacity);
        } finally {
            registry.close();
        }
    }
}
