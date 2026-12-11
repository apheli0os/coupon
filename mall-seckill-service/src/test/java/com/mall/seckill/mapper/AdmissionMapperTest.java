package com.mall.seckill.mapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class AdmissionMapperTest {
    private static final LocalDateTime START = LocalDateTime.of(2026, 1, 1, 12, 0);
    private static final LocalDateTime END = START.plusHours(1);
    private final AdmissionMapper mapper = mock(AdmissionMapper.class, CALLS_REAL_METHODS);

    @Test
    void matchedHintReadsActivityAndSkuTogether() {
        var expected = info("sku", 42L, true, false);
        when(mapper.activityInfoForCode(10, "sku")).thenReturn(expected);

        assertSame(expected, mapper.activityInfo(10, "sku"));

        verify(mapper).activityInfo(10, "sku");
        verify(mapper).activityInfoForCode(10, "sku");
        verifyNoMoreInteractions(mapper);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = "stale")
    void absentOrMismatchedHintLoadsTheActivitySkuAndKeepsLegacyQuota(String hint) {
        when(mapper.activityInfoForCode(10, hint)).thenReturn(info("sku", null, false, true));
        when(mapper.skuInfo("sku")).thenReturn(new AdmissionMapper.SkuInfo(42L, true));

        assertEquals(info("sku", 42L, true, true), mapper.activityInfo(10, hint));

        verify(mapper).activityInfo(10, hint);
        verify(mapper).activityInfoForCode(10, hint);
        verify(mapper).skuInfo("sku");
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void missingActivitySkipsTheSkuLookup() {
        assertNull(mapper.activityInfo(10, "hint"));

        verify(mapper).activityInfo(10, "hint");
        verify(mapper).activityInfoForCode(10, "hint");
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void missingProductCodeSkipsTheSkuLookup() {
        var expected = info(null, null, false, true);
        when(mapper.activityInfoForCode(10, "hint")).thenReturn(expected);

        assertSame(expected, mapper.activityInfo(10, "hint"));

        verify(mapper).activityInfo(10, "hint");
        verify(mapper).activityInfoForCode(10, "hint");
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void missingSkuLeavesTheActivityUnverifiedWithoutAMerchant() {
        var expected = info("sku", null, false, true);
        when(mapper.activityInfoForCode(10, "stale")).thenReturn(expected);

        assertEquals(expected, mapper.activityInfo(10, "stale"));

        verify(mapper).skuInfo("sku");
    }

    private AdmissionMapper.ActivityInfo info(String code, Long merchantId, boolean verified, boolean legacyQuota) {
        return new AdmissionMapper.ActivityInfo(1, START, END, code, merchantId, verified, legacyQuota);
    }
}
