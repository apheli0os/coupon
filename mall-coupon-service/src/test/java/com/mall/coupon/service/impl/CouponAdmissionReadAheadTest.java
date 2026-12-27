package com.mall.coupon.service.impl;

import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponAdmissionReadAheadTest {
    private final CouponIssueLedger ledger = mock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CouponAdmissionReadAhead reader = new CouponAdmissionReadAhead(ledger, registry);
    private final Request a = new Request(12L, "a", "trace-a");
    private final Request b = new Request(13L, "b", "trace-b");
    private final List<Request> requests = List.of(a, b);

    @AfterEach
    void close() {
        reader.close();
        registry.close();
    }

    private double counter(String outcome) {
        return registry.get("mall.coupon.issue.ahead").tag("outcome", outcome).counter().count();
    }

    @Test
    void bindsTheReadToTheSameRequestsAndUsesTheResultOnlyOnce() {
        when(ledger.preflightAvailable()).thenReturn(true);
        when(ledger.readUpcomingWallet(4L, requests)).thenReturn(Optional.of(Map.of(12L, 1L)));
        var pending = reader.plan(4L, requests);
        pending.submit();
        await().atMost(Duration.ofSeconds(5)).until(pending::finished);
        assertEquals(Map.of(12L, 1L), pending.take(4L, List.of(a, b)).orElseThrow());
        assertTrue(pending.take(4L, requests).isEmpty());
        assertEquals(2, counter("used"));
        assertEquals(2, counter("started"));
    }

    @Test
    void withdrawalReorderingOrAnEqualButLaterRequestInvalidatesTheRead() {
        for (var replacement : List.of(List.of(a), List.of(b, a), List.of(a, new Request(13L, "b", "trace-b")), requests)) {
            var mockLedger = mock(CouponIssueLedger.class);
            when(mockLedger.preflightAvailable()).thenReturn(true);
            when(mockLedger.readUpcomingWallet(4L, requests)).thenReturn(Optional.of(Map.of(12L, 1L)));
            try (var worker = new CouponAdmissionReadAhead(mockLedger, registry)) {
                var pending = worker.plan(4L, requests);
                pending.submit();
                await().atMost(Duration.ofSeconds(5)).until(pending::finished);
                assertTrue(pending.take(replacement == requests ? 5L : 4L, replacement).isEmpty());
                assertTrue(pending.take(4L, requests).isEmpty());
            }
        }
        assertEquals(0, counter("used"));
    }

    @Test
    void busyOrClosedReaderNeverQueuesWorkAndLateReadsCannotReplaceAnAdmission() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(ledger.preflightAvailable()).thenReturn(true);
        when(ledger.readUpcomingWallet(4L, requests)).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return Optional.of(Map.of(12L, 1L));
        });
        var pending = reader.plan(4L, requests);
        pending.submit();
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var second = reader.plan(4L, requests);
            second.submit();
            assertTrue(second.take(4L, requests).isEmpty());
            assertTrue(pending.take(4L, requests).isEmpty());
        } finally {
            release.countDown();
        }
        await().atMost(Duration.ofSeconds(5)).until(pending::finished);
        assertTrue(pending.take(4L, requests).isEmpty());
        reader.close();
        var last = reader.plan(4L, requests);
        last.submit();
        assertTrue(last.take(4L, requests).isEmpty());
        verify(ledger, times(1)).readUpcomingWallet(4L, requests);
        assertEquals(4, counter("skipped"));
        assertEquals(0, counter("used"));
    }

    @Test
    void datasourceFailureNeverBecomesAnEmptyWallet() {
        when(ledger.preflightAvailable()).thenReturn(true);
        when(ledger.readUpcomingWallet(4L, requests)).thenThrow(new IllegalStateException("offline"));
        var pending = reader.plan(4L, requests);
        pending.submit();
        await().atMost(Duration.ofSeconds(5)).until(pending::finished);
        assertTrue(pending.take(4L, requests).isEmpty());
        assertEquals(2, counter("unavailable"));
        assertEquals(0, counter("used"));
    }
}
