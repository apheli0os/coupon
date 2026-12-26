package com.mall.gateway.filter;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static com.mall.gateway.filter.AdaptiveConcurrencyLimiter.Outcome.FAILURE;
import static com.mall.gateway.filter.AdaptiveConcurrencyLimiter.Outcome.SUCCESS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClaimPermitWaitTest {
    private final MockClock clock = new MockClock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
    private final AdaptiveConcurrencyLimiter limiter = new AdaptiveConcurrencyLimiter(
            new AdaptiveConcurrencyLimiter.Policy(1, 2, 2, Duration.ofSeconds(2), 100, Duration.ofMillis(500)), clock::monotonicTime);
    private final Sinks.One<Long> tick = Sinks.one();
    private final AtomicInteger forwarded = new AtomicInteger();
    private final AtomicInteger refused = new AtomicInteger();

    @AfterEach
    void close() {
        registry.close();
    }

    private void saturate() {
        for (int k = 0; k < 30; k++) {
            assertTrue(limiter.tryAcquire());
            limiter.complete(25_000_000L, SUCCESS);
        }
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
    }

    private Mono<Void> attempt(ClaimPermitWait wait) {
        return wait.defer(limiter, () -> true, () -> {
            forwarded.incrementAndGet();
            return Mono.empty();
        }, () -> {
            refused.incrementAndGet();
            return Mono.empty();
        }, signal -> SUCCESS);
    }

    private double count(String tag) {
        return registry.get("mall.gateway.claim.wait.events").tag("outcome", tag).functionCounter().count();
    }

    @Test
    void closedByDefaultAndNeverWaitsWithoutCleanCompletions() {
        assertThrows(IllegalArgumentException.class, () -> new ClaimPermitWait(61, registry));
        assertThrows(IllegalArgumentException.class, () -> new ClaimPermitWait(-1, registry));
        assertFalse(new ClaimPermitWait(0, registry).enabled());
        assertFalse(limiter.canAwaitClaim(true));
    }

    @Test
    void boundedWaitRechecksOriginalLimitAndOnlyForwardsOnce() {
        saturate();
        var wait = new ClaimPermitWait(48, registry, pause -> tick.asMono());
        var result = attempt(wait).toFuture();
        assertEquals(1, wait.pending());
        assertFalse(result.isDone());
        attempt(wait).block();
        assertEquals(1, refused.get());
        assertEquals(1.0, count("overflow"));
        assertEquals(2, limiter.inFlight());
        limiter.complete(1_000_000L, SUCCESS);
        tick.tryEmitValue(1L);
        result.join();
        assertEquals(1, forwarded.get());
        assertEquals(1, limiter.inFlight());
        assertEquals(0, wait.pending());
        assertEquals(1.0, count("admitted"));
        assertEquals(2, limiter.limit());
    }

    @Test
    void deadlineDoesNotLeakOrForwardARejectedRequest() {
        saturate();
        var wait = new ClaimPermitWait(48, registry, pause -> {
            clock.add(pause);
            return Mono.just(1L);
        });
        attempt(wait).block();
        assertEquals(0, wait.pending());
        assertEquals(1, refused.get());
        assertEquals(1.0, count("expired"));
        assertEquals(0, forwarded.get());
        assertEquals(2, limiter.inFlight());
    }

    @Test
    void declineWhenFeedbackTurnsBadDuringWait() {
        saturate();
        var wait = new ClaimPermitWait(48, registry, pause -> tick.asMono());
        var result = attempt(wait).toFuture();
        limiter.complete(1_000_000L, FAILURE);
        tick.tryEmitValue(1L);
        result.join();
        assertEquals(1.0, count("unhealthy"));
        attempt(wait).block();
        assertEquals(1.0, count("skipped"));
        assertEquals(0, forwarded.get());
        assertEquals(2, refused.get());
        assertEquals(0, wait.pending());
        assertEquals(1, limiter.inFlight());
    }

    @Test
    void cancellationReleasesOnlyTheWaitSlot() {
        saturate();
        var wait = new ClaimPermitWait(48, registry, pause -> tick.asMono());
        var pending = attempt(wait).subscribe();
        pending.dispose();
        limiter.complete(1_000_000L, SUCCESS);
        tick.tryEmitValue(1L);
        assertEquals(0, wait.pending());
        assertEquals(1.0, count("cancelled"));
        assertEquals(1, limiter.inFlight());
        assertEquals(0, refused.get() + forwarded.get());
    }

    @Test
    void admittedFailureIsNeverRetriedAndAlwaysReleasesThePermit() {
        saturate();
        var wait = new ClaimPermitWait(48, registry, pause -> {
            limiter.complete(1_000_000L, SUCCESS);
            return Mono.just(1L);
        });
        Mono<Void> call = wait.defer(limiter, () -> true, () -> {
            forwarded.incrementAndGet();
            throw new IllegalStateException("failure");
        }, Mono::empty, signal -> FAILURE);
        assertThrows(IllegalStateException.class, call::block);
        assertEquals(1, forwarded.get());
        assertEquals(1, limiter.inFlight());
        assertEquals(0, wait.pending());
        assertFalse(limiter.canAwaitClaim(true));
    }
}
