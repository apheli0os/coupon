package com.mall.coupon.service;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.mapper.CouponMerchantMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponMerchantAccessTest {
    private final CouponMerchantMapper members = mock(CouponMerchantMapper.class);
    private final CouponTemplateMapper templates = mock(CouponTemplateMapper.class);
    private final CouponMerchantAccess access = new CouponMerchantAccess(members, templates);

    @AfterEach
    void clear() {
        UserContext.clear();
    }

    @Test
    void rotatingPersonalKeyRevokesPreviousMerchantTokenAndAccountCannotPromoteItself() {
        UserContext.set(12L, CommonConstant.ROLE_USER);
        assertThrows(BizException.class, () -> access.bind(12, 8));
        assertThrows(BizException.class, access::issuerForManagement);
        UserContext.set(1L, CommonConstant.ROLE_ADMIN);
        String secret = access.bind(12, 8);
        var hash = ArgumentCaptor.forClass(String.class);
        var version = ArgumentCaptor.forClass(String.class);
        verify(members).bind(eq(12L), eq(8L), hash.capture(), version.capture());
        assertNotEquals(secret, hash.getValue());
        when(members.credentials(12L)).thenReturn(new CouponMerchantMapper.Credential(hash.getValue(), version.getValue()));
        assertEquals(version.getValue(), access.authenticate(12, secret));
        assertThrows(BizException.class, () -> access.authenticate(12, "x".repeat(43)));
        assertThrows(BizException.class, () -> access.authenticate(44, secret));
        UserContext.set(12L, CommonConstant.ROLE_MERCHANT, version.getValue());
        when(members.findMerchant(12L, version.getValue())).thenReturn(8L, (Long) null);
        assertEquals(8L, access.issuerForManagement());
        assertThrows(BizException.class, access::issuerForManagement);
    }

    @Test
    void merchantCatalogAndWritesIncludeImmutableIssuerAndTemplateScope() {
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), CouponTemplate.class);
        UserContext.set(12L, CommonConstant.ROLE_MERCHANT, "binding");
        when(members.findMerchant(12L, "binding")).thenReturn(8L);
        var visible = access.visibleTemplates();
        assertTrue(visible.getSqlSegment().contains("merchant_id"));
        assertTrue(visible.getParamNameValuePairs().containsValue(8L));
        when(templates.selectCount(any())).thenReturn(0L, 1L);
        assertThrows(BizException.class, () -> access.requireManagement(99));
        access.requireManagement(100);
        UserContext.set(12L, CommonConstant.ROLE_USER);
        LambdaQueryWrapper<CouponTemplate> publicCatalog = access.visibleTemplates();
        assertTrue(publicCatalog.getSqlSegment().contains("status"));
        assertTrue(publicCatalog.getSqlSegment().contains("end_time"));
    }
}
