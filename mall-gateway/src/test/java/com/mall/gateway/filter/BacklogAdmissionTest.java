package com.mall.gateway.filter;

import com.mall.gateway.filter.BacklogAdmission.SalesPolicy;
import com.mall.gateway.filter.BacklogAdmission.State;
import com.mall.gateway.filter.BacklogAdmission.Step;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BacklogAdmissionTest {
    private final KafkaDeliveryMonitor.Snapshot ready = observation(0, 0, true, true, false);
    private final KafkaDeliveryMonitor.Snapshot slow = observation(12, 2, true, false, false);
    private final KafkaDeliveryMonitor.Snapshot expired = observation(15, 2, true, false, true);

    private KafkaDeliveryMonitor.Snapshot observation(long orders, long sales, boolean covered, boolean healthy, boolean hard) {
        return new KafkaDeliveryMonitor.Snapshot(healthy, orders, Map.of(), "test", covered, hard, sales);
    }

    @Test
    void onlyWarmFullyCoveredConsumersCanReceiveProbes() {
        var missing = observation(3, 0, false, false, true);
        State open = State.COLD.next(ready, 3);
        assertEquals(Step.OPEN, open.step());
        for (State state : new State[]{State.COLD, open.next(missing, 0), open.next(slow, 0).next(missing, 0)}) {
            assertEquals(Step.COLD, state.next(ready, 1).next(ready, 2).step());
            assertEquals(Step.COLD, state.next(slow, 0).step());
        }
    }

    @Test
    void sustainedLagTightensPressureAndOnlyDrainingBothStagesCanEaseIt() {
        State initial = State.COLD.next(ready, 3).next(slow, 0);
        assertEquals(Step.LIMITED, initial.step());
        State growing = initial.next(observation(10, 3, true, false, false), 0);
        assertEquals(Step.PROBE, growing.step());
        assertEquals(Step.PROBE, initial.next(slow, 0).step());
        assertEquals(Step.LIMITED, growing.next(observation(10, 2, true, false, false), 0).step());
        State paused = growing.next(expired, 0);
        assertEquals(Step.PAUSED, paused.step());
        assertEquals(Step.PAUSED, paused.next(slow, 0).step());
        var one = paused.next(ready, 1);
        var two = one.next(ready, 2);
        assertEquals(Step.PROBE, one.step());
        assertEquals(Step.LIMITED, two.step());
        assertEquals(Step.OPEN, two.next(ready, 3).step());
        assertEquals(Step.PAUSED, one.next(expired, 0).step());
    }

    @Test
    void negativeLagOrContradictoryHardStopCannotOpenOrEaseAdmission() {
        State open = State.COLD.next(ready, 3);
        State limited = open.next(slow, 0);
        assertEquals(Step.COLD, limited.next(observation(-1, 0, true, false, false), 0).step());
        assertEquals(Step.COLD, limited.next(observation(0, -1, true, false, false), 0).step());
        assertEquals(Step.COLD, open.next(observation(-1, 0, true, true, false), 3).step());
        assertEquals(Step.PAUSED, limited.next(observation(0, 0, true, true, true), 3).step());
        assertEquals(Step.LIMITED, limited.next(observation(10, 2, true, false, false), 3).step());
        assertEquals(Step.COLD, State.COLD.next(observation(0, 0, true, false, false), 3).step());
    }

    @Test
    void perInstancePermitSpacingIsSharedBetweenStepsAndDoesNotBankIdleTime() {
        var policy = new BacklogAdmission(50);
        assertFalse(policy.tryPermit(Step.COLD, 0));
        assertFalse(policy.tryPermit(Step.PAUSED, 0));
        assertTrue(policy.tryPermit(Step.LIMITED, 0));
        assertFalse(policy.tryPermit(Step.LIMITED, 19_999_999));
        assertTrue(policy.tryPermit(Step.LIMITED, 20_000_000));
        assertFalse(policy.tryPermit(Step.PROBE, 40_000_000));
        assertTrue(policy.tryPermit(Step.PROBE, 60_000_000));
        assertTrue(policy.tryPermit(Step.PROBE, 900_000_000));
        assertFalse(policy.tryPermit(Step.PROBE, 900_000_001));
        assertThrows(IllegalArgumentException.class, () -> new BacklogAdmission(1));
    }

    @Test
    void replaysAStallWithBoundedProbesAndNoPermitsDuringHardFailure() {
        State state = State.COLD.next(ready, 3);
        var policy = new BacklogAdmission(50);
        var signals = new KafkaDeliveryMonitor.Snapshot[]{slow, slow, expired, slow, ready, ready, ready};
        int[] healthy = {0, 0, 0, 0, 1, 2, 3};
        int[] expected = {13, 6, 0, 0, 7, 12, 25};
        for (int sample = 0; sample < signals.length; sample++) {
            state = state.next(signals[sample], healthy[sample]);
            int passed = 0;
            for (int i = 0; i < 25; i++) {
                long time = (sample * 25L + i) * 10_000_000;
                if (policy.tryPermit(state.step(), time)) {
                    passed++;
                }
            }
            assertEquals(expected[sample], passed);
        }
    }

    @Test
    void salesPolicyParsingAcceptsConfiguredModesAndRejectsInvalidValues() {
        assertEquals(SalesPolicy.ENFORCE, SalesPolicy.parse("enforce"));
        assertEquals(SalesPolicy.OBSERVE, SalesPolicy.parse(" OBSERVE "));
        assertThrows(IllegalArgumentException.class, () -> SalesPolicy.parse("bypass"));
        assertThrows(IllegalArgumentException.class, () -> SalesPolicy.parse(null));
    }

    @Test
    void observeSalesPolicyIgnoresSalesLagAndDrainsOnOrderLagOnly() {
        var readyWithoutSales = observation(0, -1, true, true, false);
        State open = State.COLD.next(readyWithoutSales, 3, SalesPolicy.OBSERVE);
        assertEquals(Step.OPEN, open.step());

        State limited = open.next(observation(12, -1, true, false, false), 0, SalesPolicy.OBSERVE);
        assertEquals(Step.LIMITED, limited.step());
        State drainingOrdersWithGrowingSales = limited.next(observation(10, 9, true, false, false), 0, SalesPolicy.OBSERVE);
        assertEquals(Step.LIMITED, drainingOrdersWithGrowingSales.step());
        State flatOrdersWithDrainingSales = drainingOrdersWithGrowingSales.next(
                observation(10, 1, true, false, false), 0, SalesPolicy.OBSERVE);
        assertEquals(Step.PROBE, flatOrdersWithDrainingSales.step());

        State paused = flatOrdersWithDrainingSales.next(observation(15, -1, true, false, true), 0, SalesPolicy.OBSERVE);
        assertEquals(Step.PAUSED, paused.step());
        assertEquals(Step.PAUSED, paused.next(observation(12, 0, true, false, false), 0, SalesPolicy.OBSERVE).step());
        State one = paused.next(readyWithoutSales, 1, SalesPolicy.OBSERVE);
        State two = one.next(readyWithoutSales, 2, SalesPolicy.OBSERVE);
        assertEquals(Step.PROBE, one.step());
        assertEquals(Step.LIMITED, two.step());
        assertEquals(Step.OPEN, two.next(readyWithoutSales, 3, SalesPolicy.OBSERVE).step());

        assertEquals(Step.COLD, open.next(observation(0, 0, false, false, true), 0, SalesPolicy.OBSERVE).step());
        assertEquals(Step.COLD, open.next(observation(-1, 0, true, false, false), 0, SalesPolicy.OBSERVE).step());
        assertEquals(Step.COLD, State.COLD.next(readyWithoutSales, 1, SalesPolicy.OBSERVE).step());
        assertEquals(Step.COLD, State.COLD.next(observation(12, -1, true, false, false), 0, SalesPolicy.OBSERVE).step());
    }

    @Test
    void concurrentRequestsCannotSpendTheSamePermit() throws Exception {
        var policy = new BacklogAdmission(50);
        var start = new CountDownLatch(1);
        var passed = new AtomicInteger();
        var pool = Executors.newFixedThreadPool(6);
        try {
            for (int i = 0; i < 64; i++) {
                pool.submit(() -> {
                    start.await();
                    if (policy.tryPermit(Step.PROBE, 100)) {
                        passed.incrementAndGet();
                    }
                    return null;
                });
            }
            start.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(3, TimeUnit.SECONDS));
            assertEquals(1, passed.get());
        } finally {
            pool.shutdownNow();
        }
    }
}
