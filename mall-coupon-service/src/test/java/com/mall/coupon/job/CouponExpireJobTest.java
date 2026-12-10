package com.mall.coupon.job;

import com.mall.common.constants.RedisKey;
import com.mall.coupon.service.CouponService;
import com.mall.coupon.service.CouponService.ExpirationResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponExpireJobTest {

    private final CouponService coupons = mock(CouponService.class);
    private final RedissonClient redisson = mock(RedissonClient.class);
    private final RLock lock = mock(RLock.class);
    private final CouponExpireJob job = new CouponExpireJob(coupons, redisson);

    @BeforeEach
    void wireLock() {
        when(redisson.getLock(RedisKey.couponExpireJobLock())).thenReturn(lock);
    }

    @Test
    void capturesCutoffAfterLockAcquisition() throws InterruptedException {
        var acquired = new AtomicReference<LocalDateTime>();
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenAnswer(call -> {
            acquired.set(LocalDateTime.now());
            return true;
        });
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        when(coupons.expireDueCoupons(any())).thenAnswer(call -> {
            LocalDateTime cutoff = call.getArgument(0);
            assertTrue(!cutoff.isBefore(acquired.get()) && !cutoff.isAfter(LocalDateTime.now()));
            return new ExpirationResult(501, 1);
        });

        job.expire();

        verify(coupons).expireDueCoupons(any());
        verify(lock).unlock();
    }

    @Test
    void skipsWhenAnotherWorkerHoldsLock() {
        job.expire();

        verifyNoInteractions(coupons);
        verify(lock, never()).unlock();
    }

    @Test
    void restoresInterruptionWhenLockAcquisitionIsInterrupted() throws InterruptedException {
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenThrow(new InterruptedException());

        try {
            job.expire();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        verifyNoInteractions(coupons);
        verify(lock, never()).unlock();
    }

    @Test
    void releasesLockWhenDatabaseFails() throws InterruptedException {
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        when(coupons.expireDueCoupons(any())).thenThrow(new IllegalStateException("database unavailable"));

        assertThrows(IllegalStateException.class, job::expire);

        verify(lock).unlock();
    }
}
