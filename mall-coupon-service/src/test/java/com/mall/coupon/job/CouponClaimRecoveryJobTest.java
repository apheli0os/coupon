package com.mall.coupon.job;

import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.consumer.CouponClaimConsumer;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.impl.CouponIssueMetrics;
import org.junit.jupiter.api.Test;
import org.redisson.api.RKeys;
import org.redisson.api.RedissonClient;

import java.util.List;
import java.util.Optional;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponClaimRecoveryJobTest {
    @Test
    void recoversOneTemplateAsABatchAndIsolatesBadRowsOnFailure() {
        var redis = mock(RedissonClient.class);
        var keys = mock(RKeys.class);
        var claims = mock(CouponClaimReservations.class);
        var consumer = mock(CouponClaimConsumer.class);
        var good = new CouponClaimMessage();
        good.setId(1L);
        var bad = new CouponClaimMessage();
        bad.setId(2L);
        when(redis.getKeys()).thenReturn(keys);
        when(keys.getKeysByPattern("coupon:{*}:claim:[dp]*", 100)).thenReturn(List.of("coupon:{1}:claim:due"));
        when(claims.due(1, 100)).thenReturn(List.of("2", "1"));
        when(claims.recover(1, "1")).thenReturn(Optional.of(good));
        when(claims.recover(1, "2")).thenReturn(Optional.of(bad));
        doThrow(new org.springframework.dao.DataIntegrityViolationException("bad"))
                .when(consumer).onMessage(List.of(bad, good));
        doThrow(new org.springframework.dao.DataIntegrityViolationException("bad")).when(consumer).onMessage(List.of(bad));
        new CouponClaimRecoveryJob(redis, claims, consumer, mock(), mock()).recover();
        verify(consumer).onMessage(List.of(bad, good));
        verify(consumer).onMessage(List.of(bad));
        verify(consumer).onMessage(List.of(good));
    }

    @Test
    void payloadsRemainDiscoverableAfterLossOfTheDeadlineIndex() {
        var redis = mock(RedissonClient.class);
        var keys = mock(RKeys.class);
        var claims = mock(CouponClaimReservations.class);
        var metrics = mock(CouponIssueMetrics.class);
        when(redis.getKeys()).thenReturn(keys);
        when(keys.getKeysByPattern("coupon:{*}:claim:[dp]*", 100)).thenReturn(List.of(
                "coupon:{11}:claim:payloads", "coupon:{12}:claim:payloads", "coupon:{13}:claim:due"));
        when(claims.restoreMissingDeadlines(11, 100)).thenThrow(new IllegalStateException());
        when(claims.restoreMissingDeadlines(12, 100)).thenReturn(2);
        new CouponClaimRecoveryJob(redis, claims, mock(), mock(), metrics).recover();
        verify(metrics).record("recovery_error", 1);
        verify(metrics).record("reindexed", 2);
        verify(claims).due(13, 100);
    }

    @Test
    void sharedOutageLeavesTheBatchForRecoveryWithoutPerRowRetries() {
        var redis = mock(RedissonClient.class);
        var keys = mock(RKeys.class);
        var claims = mock(CouponClaimReservations.class);
        var consumer = mock(CouponClaimConsumer.class);
        var one = new CouponClaimMessage();
        var two = new CouponClaimMessage();
        when(redis.getKeys()).thenReturn(keys);
        when(keys.getKeysByPattern("coupon:{*}:claim:[dp]*", 100)).thenReturn(List.of("coupon:{1}:claim:due"));
        when(claims.due(1, 100)).thenReturn(List.of("1", "2"));
        when(claims.recover(1, "1")).thenReturn(Optional.of(one));
        when(claims.recover(1, "2")).thenReturn(Optional.of(two));
        doThrow(new org.springframework.dao.DataAccessResourceFailureException("offline"))
                .when(consumer).onMessage(List.of(one, two));
        new CouponClaimRecoveryJob(redis, claims, consumer, mock(), mock()).recover();
        verify(consumer).onMessage(List.of(one, two));
        org.mockito.Mockito.verifyNoMoreInteractions(consumer);
    }

    @Test
    void malformedPayloadDoesNotBlockRecoveryOfAnotherTemplate() {
        var redis = mock(RedissonClient.class);
        var keys = mock(RKeys.class);
        var claims = mock(CouponClaimReservations.class);
        var consumer = mock(CouponClaimConsumer.class);
        when(redis.getKeys()).thenReturn(keys);
        when(keys.getKeysByPattern("coupon:{*}:claim:[dp]*", 100)).thenReturn(List.of(
                "other", "coupon:{1}:claim:due", "coupon:{9999999999999999999}:claim:due",
                "coupon:{3}:claim:due", "coupon:{2}:claim:due"));
        when(claims.due(3, 100)).thenThrow(new IllegalStateException("invalid due queue"));
        when(claims.due(1, 100)).thenReturn(List.of("bad", "orphan"));
        when(claims.deferIfDue(1, "orphan")).thenReturn(true);
        when(claims.recover(1, "bad")).thenThrow(new IllegalStateException("invalid payload"));
        when(claims.due(2, 100)).thenReturn(List.of("2"));
        var second = new CouponClaimMessage();
        when(claims.recover(2, "2")).thenReturn(Optional.of(second));
        new CouponClaimRecoveryJob(redis, claims, consumer, mock(), mock()).recover();
        verify(claims).deferIfDue(1, "bad");
        verify(claims).deferIfDue(1, "orphan");
        verify(consumer).onMessage(List.of(second));
    }
}
