package com.mall.coupon.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponIssuerReadinessCheckTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CouponIssueMapper mapper = mock();
    private final CouponTemplateMapper templates = mock();
    private final StringRedisTemplate redis = mock();
    private final HashOperations<String, String, String> hash = mock();
    private final CouponIssueWallet wallet = mock();
    private final CouponIssueSnapshot snapshots = new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules());

    private CouponIssuerReadinessCheck probe(long id) {
        return new CouponIssuerReadinessCheck(id, mapper, templates, snapshots, wallet, redis, registry);
    }

    @AfterEach
    void close() {
        registry.close();
    }

    private CouponIssue configure() {
        var template = new CouponTemplate();
        template.setId(42L);
        template.setType(1);
        template.setDiscountValue(new BigDecimal("1.20"));
        template.setName("Readiness");
        template.setValidDays(1);
        var now = LocalDateTime.of(2026, 1, 1, 10, 30);
        template.setEndTime(now.plusDays(2));
        var message = CouponIssueSnapshot.create(template, 7L, 51L, now, "warm");
        var row = new CouponIssue(51, 42, 7, null, "key", 1, snapshots.encode(message), "warm", 0, true);
        when(mapper.entries(List.of(51L))).thenReturn(List.of(row));
        when(mapper.request(42, 7, "key")).thenReturn(row);
        when(templates.selectById(42L)).thenReturn(template);
        when(wallet.existing(anyList())).thenReturn(Map.of(51L, CouponIssueSnapshot.wallet(message)));
        when(wallet.counts(42L, List.of(7L))).thenReturn(Map.of(7L, 1L));
        when(redis.<String, String>opsForHash()).thenReturn(hash);
        when(hash.get(RedisKey.couponClaimHash(42L), "7")).thenReturn("1");
        return row;
    }

    @Test
    void verifiesExistingCanaryWithoutIssuingOrDelivering() {
        configure();
        probe(51).afterSingletonsInstantiated();
        verify(wallet, never()).materialize(anyList());
        verify(mapper, never()).insert(anyList());
        assertEquals(1L, registry.get("mall.coupon.issue.startup.check").timer().count());
    }

    @Test
    void ambiguousOrUnconfirmedInputCannotDeclareReadiness() {
        assertThrows(IllegalArgumentException.class, () -> probe(0));
        var pending = new CouponIssue(51, 42, 7, null, "key", 1, "{}", "warm", 0, false);
        when(mapper.entries(List.of(51L))).thenReturn(List.of(), List.of(pending, pending), List.of(pending));
        for (int index = 0; index < 3; index++) {
            assertThrows(IllegalStateException.class, () -> probe(51).afterSingletonsInstantiated());
        }
        verifyNoInteractions(wallet, templates, redis);
        assertNull(registry.find("mall.coupon.issue.startup.check").timer());
    }

    @Test
    void conflictingRequestWalletOrProjectionStopsStartup() {
        var entry = configure();
        when(mapper.request(42, 7, "key")).thenReturn(null, entry);
        assertThrows(IllegalStateException.class, () -> probe(51).afterSingletonsInstantiated());
        when(hash.get(RedisKey.couponClaimHash(42L), "7")).thenReturn("2");
        assertThrows(IllegalStateException.class, () -> probe(51).afterSingletonsInstantiated());
        when(wallet.counts(42L, List.of(7L))).thenReturn(Map.of());
        assertThrows(IllegalStateException.class, () -> probe(51).afterSingletonsInstantiated());
        when(wallet.existing(anyList())).thenReturn(Map.of());
        assertThrows(DataIntegrityViolationException.class, () -> probe(51).afterSingletonsInstantiated());
        assertNull(registry.find("mall.coupon.issue.startup.check").timer());
    }
}
