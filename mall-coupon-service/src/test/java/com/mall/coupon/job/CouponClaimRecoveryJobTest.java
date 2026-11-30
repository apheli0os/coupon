package com.mall.coupon.job;

import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.consumer.CouponClaimConsumer;
import com.mall.coupon.service.CouponClaimReservations;
import org.junit.jupiter.api.Test;
import org.redisson.api.RKeys;
import org.redisson.api.RedissonClient;

import java.util.List;
import java.util.Optional;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponClaimRecoveryJobTest {
    @Test
    void malformedPayloadDoesNotBlockRecoveryOfAnotherTemplate() {
        var redis = mock(RedissonClient.class);
        var keys = mock(RKeys.class);
        var claims = mock(CouponClaimReservations.class);
        var consumer = mock(CouponClaimConsumer.class);
        when(redis.getKeys()).thenReturn(keys);
        when(keys.getKeysByPattern("coupon:{*}:claim:due", 100)).thenReturn(List.of(
                "other", "coupon:{1}:claim:due", "coupon:{9999999999999999999}:claim:due",
                "coupon:{3}:claim:due", "coupon:{2}:claim:due"));
        when(claims.due(3, 100)).thenThrow(new IllegalStateException("invalid due queue"));
        when(claims.due(1, 100)).thenReturn(List.of("bad", "orphan"));
        when(claims.deferIfDue(1, "orphan")).thenReturn(true);
        when(claims.recover(1, "bad")).thenThrow(new IllegalStateException("invalid payload"));
        when(claims.due(2, 100)).thenReturn(List.of("2"));
        var second = new CouponClaimMessage();
        when(claims.recover(2, "2")).thenReturn(Optional.of(second));
        new CouponClaimRecoveryJob(redis, claims, consumer).recover();
        verify(claims).deferIfDue(1, "bad");
        verify(claims).deferIfDue(1, "orphan");
        verify(consumer).onMessage(List.of(second));
    }
}
