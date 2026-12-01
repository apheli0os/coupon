package com.mall.seckill.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.seckill.mapper.AdmissionMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class ActivityAdmissionGateTest {
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    @Test
    void boundedWaitersKeepIndependentActivitiesRunningAndRecycleTheIdleEntry() throws Exception {
        var gate = gate(1, 1, Duration.ofSeconds(10), "dev");
        var workers = Executors.newFixedThreadPool(2);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try {
            var active = workers.submit(() -> gate.execute(1, () -> {
                entered.countDown();
                await().atMost(Duration.ofSeconds(10)).until(() -> release.getCount() == 0);
                return "first";
            }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var queued = workers.submit(() -> gate.execute(1, () -> "second"));
            await().atMost(Duration.ofSeconds(5)).until(() -> gauge("waiting") == 1);
            assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(),
                    assertThrows(BizException.class, () -> gate.execute(1, () -> "overflow")).getCode());
            assertEquals("other", gate.execute(2, () -> "other"));
            assertEquals(1, gauge("tracked"));
            assertEquals(1, rejected("full"));
            assertEquals(1, gauge("waiting"));
            release.countDown();
            assertEquals("first", active.get(5, TimeUnit.SECONDS));
            assertEquals("second", queued.get(5, TimeUnit.SECONDS));
            assertEquals(0, gauge("tracked"));
            assertEquals(0, gauge("waiting"));
            assertEquals(3, waitCount("acquired"));
        } finally {
            release.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    void timeoutInterruptionAndTransactionFailureReleaseTheirPlaces() {
        var gate = gate(1, 1, Duration.ofMillis(15), "dev");
        gate.execute(1, () -> {
            assertThrows(BizException.class, () -> gate.execute(1, () -> "timed out"));
            Thread.currentThread().interrupt();
            try {
                assertThrows(BizException.class, () -> gate.execute(1, () -> "interrupted"));
            } finally {
                assertTrue(Thread.interrupted());
            }
            return null;
        });
        assertEquals(1, rejected("timeout"));
        assertEquals(1, rejected("interrupted"));
        assertEquals(1, waitCount("acquired"));
        assertEquals(1, waitCount("timeout"));
        assertEquals(1, waitCount("interrupted"));
        assertThrows(IllegalStateException.class, () -> gate.execute(1, () -> {
            throw new IllegalStateException("transaction failed");
        }));
        assertEquals("next", gate.execute(1, () -> "next"));
        assertEquals(0, gauge("tracked"));
        assertEquals(0, gauge("waiting"));
    }

    @Test
    void onlyTheExplicitLocalRawCombinationBypassesAdmission() {
        var raw = gate(1, 0, Duration.ZERO, "dev", "bench-raw");
        assertEquals(0, gauge("enabled"));
        assertEquals("nested", raw.execute(1, () -> raw.execute(1, () -> "nested")));
        assertEquals(0, waitCount("acquired"));
        for (String[] profiles : new String[][] {{"bench-raw"}, {"prod", "bench-raw"}, {"dev", "bench-raw", "cluster"}}) {
            metrics.clear();
            var protectedGate = gate(1, 0, Duration.ZERO, profiles);
            assertEquals(1, gauge("enabled"));
            protectedGate.execute(1, () -> assertThrows(BizException.class, () -> protectedGate.execute(1, () -> "full")));
        }
    }

    private ActivityAdmissionGate gate(int active, int waiting, Duration maxWait, String... profiles) {
        var environment = new MockEnvironment();
        environment.setActiveProfiles(profiles);
        var backlog = new AdmissionBacklog(mock(AdmissionMapper.class), metrics, Duration.ofMillis(750),
                Duration.ofMillis(750), true, environment);
        return new ActivityAdmissionGate(active, waiting, maxWait, backlog, metrics);
    }

    private double gauge(String name) {
        return metrics.get("mall.seckill.admission.activity." + name).gauge().value();
    }

    private long waitCount(String outcome) {
        return metrics.get("mall.seckill.admission.activity.wait").tag("outcome", outcome).timer().count();
    }

    private double rejected(String reason) {
        return metrics.get("mall.seckill.admission.activity.rejected").tag("reason", reason).counter().count();
    }
}
