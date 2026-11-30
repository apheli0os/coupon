package com.mall.coupon.controller;

import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.dto.CouponTemplateIncreaseStockDTO;
import com.mall.coupon.domain.entity.CouponTemplateAuditLog;
import com.mall.coupon.job.CouponStockReconcileJob;
import com.mall.coupon.service.CouponMerchantAccess;
import com.mall.coupon.service.CouponTemplateAuditService;
import com.mall.coupon.service.CouponTemplateService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class MerchantTemplateManagementTest {
    private final CouponTemplateService templates = mock();
    private final CouponStockReconcileJob reconciliation = mock();
    private final CouponTemplateAuditService audit = mock();
    private final CouponMerchantAccess access = mock();
    private final CouponTemplateController management = new CouponTemplateController(templates, reconciliation, audit, access);

    @AfterEach
    void clearUser() {
        UserContext.clear();
    }

    @Test
    void ownershipAppliesToAllManagementOperationsIncludingAuditHistory() {
        var terms = new CouponTemplateCreateDTO();
        var increase = new CouponTemplateIncreaseStockDTO();
        increase.setDelta(3);
        var entry = new CouponTemplateAuditLog();
        when(access.issuerForManagement()).thenReturn(81L);
        when(templates.create(terms, 81L)).thenReturn(101L);
        when(templates.listAudits(101L)).thenReturn(List.of(entry));
        doThrow(new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND)).when(access).requireManagement(202L);
        assertEquals(101L, management.create(terms).getData());
        assertThrows(BizException.class, () -> management.publish(202L));
        assertThrows(BizException.class, () -> management.increaseStock(202L, increase));
        assertThrows(BizException.class, () -> management.terminate(202L));
        assertThrows(BizException.class, () -> management.audits(202L));
        management.publish(101L);
        management.increaseStock(101L, increase);
        management.terminate(101L);
        assertEquals(List.of(entry), management.audits(101L).getData());
        verify(templates).create(terms, 81L);
        verify(templates).publish(101L);
        verify(templates).increaseStock(101L, 3);
        verify(templates).terminate(101L);
        verify(templates).listAudits(101L);
        verifyNoMoreInteractions(templates);
    }

    @Test
    void onlyPlatformAdminCanRecoverFrozenInventoryAndTheDecisionIsAudited() {
        UserContext.set(91L, CommonConstant.ROLE_MERCHANT, "active");
        assertEquals(ResultCode.FORBIDDEN.getCode(), assertThrows(BizException.class, () -> management.recoverStock(101L)).getCode());
        verifyNoInteractions(reconciliation, audit);
        UserContext.set(1L, CommonConstant.ROLE_ADMIN);
        when(reconciliation.prepareReviewedStock(101L)).thenReturn(7L);
        assertEquals(7L, management.recoverStock(101L).getData());
        verify(audit).record(101L, "RECOVER_STOCK", "remain=7");
        when(reconciliation.prepareReviewedStock(102L)).thenThrow(new BizException(ResultCode.PARAM_ERROR));
        assertThrows(BizException.class, () -> management.recoverStock(102L));
        verifyNoMoreInteractions(audit);
    }
}
