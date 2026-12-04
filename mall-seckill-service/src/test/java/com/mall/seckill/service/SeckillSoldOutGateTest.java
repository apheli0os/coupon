package com.mall.seckill.service;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SeckillSoldOutGateTest {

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
