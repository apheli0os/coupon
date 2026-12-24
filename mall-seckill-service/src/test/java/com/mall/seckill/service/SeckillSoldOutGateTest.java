package com.mall.seckill.service;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SeckillSoldOutGateTest {

    @Test
    void emptyLaneNeverBlocksOtherLanesAndOnlyItsReleaseInvalidatesIt() {
        var gate = new SeckillSoldOutGate(Duration.ofSeconds(1), () -> 0L);
        gate.markSoldOut(42, 1);
        gate.markSoldOut(42, 7);
        gate.markSoldOut(43, 7);
        assertFalse(gate.isSoldOut(42, 0));
        assertTrue(gate.isSoldOut(42, 1));
        gate.clear(42, 1);
        assertFalse(gate.isSoldOut(42, 1));
        assertTrue(gate.isSoldOut(42, 7));
        gate.clear(42);
        assertFalse(gate.isSoldOut(42, 7));
        assertTrue(gate.isSoldOut(43, 7));
    }

    @Test
    void expirationAndImmediateInvalidationAreActivityScoped() {
        AtomicLong clock = new AtomicLong(Long.MAX_VALUE);
        SeckillSoldOutGate gate = new SeckillSoldOutGate(Duration.ofMillis(100), clock::get);
        gate.markSoldOut(1);
        gate.markSoldOut(2);
        gate.clear(2);
        assertFalse(gate.isSoldOut(2));
        clock.addAndGet(99_999_999);
        assertTrue(gate.isSoldOut(1));
        clock.incrementAndGet();
        assertFalse(gate.isSoldOut(1));
        gate.markSoldOut(1);
        gate.evictExpired();
        assertTrue(gate.isSoldOut(1));
        clock.addAndGet(100_000_000);
        gate.evictExpired();
        clock.addAndGet(-100_000_000);
        assertFalse(gate.isSoldOut(1));
    }

    @Test
    void ttlCanBeDisabledAndCannotExceedOneSecond() {
        SeckillSoldOutGate disabled = new SeckillSoldOutGate(Duration.ZERO, () -> 0);
        disabled.markSoldOut(1);
        assertFalse(disabled.isSoldOut(1));
        assertThrows(IllegalArgumentException.class, () -> new SeckillSoldOutGate(Duration.ofMillis(1001), () -> 0));
        assertThrows(IllegalArgumentException.class, () -> new SeckillSoldOutGate(Duration.ofMillis(-1), () -> 0));
    }
}
