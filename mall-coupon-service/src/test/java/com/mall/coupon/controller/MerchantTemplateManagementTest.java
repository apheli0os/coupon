package com.mall.coupon.controller;

import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.dto.CouponTemplateIncreaseStockDTO;
import com.mall.coupon.domain.entity.CouponTemplateAuditLog;
import com.mall.coupon.domain.vo.CouponStockReceipt;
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
    void dedicatedStockOperationsRouteCannotFallBackToAKeylessIncrease() {
        var request = new CouponTemplateIncreaseStockDTO();
        request.setDelta(7);
        var receipt = new CouponStockReceipt("operation", 107, CouponStockReceipt.State.APPLIED);
        when(templates.increaseStock(101L, 7, "client-key")).thenReturn(receipt);
        assertEquals(400, assertThrows(BizException.class, () -> management.stockOperation(101L, request, null, null)).getCode());
        assertEquals(400, assertThrows(BizException.class, () -> management.stockOperation(101L, request, "client key", "2")).getCode());
        assertEquals(400, assertThrows(BizException.class, () -> management.stockOperation(101L, request, "client-key", "1")).getCode());
        verifyNoInteractions(templates);
        assertSame(receipt, management.stockOperation(101L, request, "client-key", null).getData());
        assertSame(receipt, management.stockOperation(101L, request, "client-key", "2").getData());
        verify(templates, times(2)).increaseStock(101L, 7, "client-key");
        verifyNoMoreInteractions(templates);
    }

    @Test
    void stockReceiptVersionRequiresAKeyAndAlwaysRechecksManagementAccess() {
        var request = new CouponTemplateIncreaseStockDTO();
        request.setDelta(17);
        var receipt = new CouponStockReceipt("operation", 117, CouponStockReceipt.State.PENDING);
        when(templates.increaseStock(101L, 17, "key")).thenReturn(receipt);
        doThrow(new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND)).when(access).requireManagement(202L);
        assertEquals(1001, assertThrows(BizException.class, () -> management.increaseStock(202L, request, "key", "2")).getCode());
        assertEquals(1001, assertThrows(BizException.class, () -> management.increaseStock(202L, request, null, "2")).getCode());
        assertEquals(400, assertThrows(BizException.class, () -> management.increaseStock(101L, request, null, "2")).getCode());
        assertEquals(400, assertThrows(BizException.class, () -> management.increaseStock(101L, request, " ", "2")).getCode());
        assertEquals(400, assertThrows(BizException.class, () -> management.increaseStock(101L, request, "key", "3")).getCode());
        verifyNoInteractions(templates);
        assertEquals(receipt, management.increaseStock(101L, request, "key", "2").getData());
        assertNull(management.increaseStock(101L, request, "key", null).getData());
        assertNull(management.increaseStock(101L, request, null, "1").getData());
        assertNull(management.increaseStock(101L, request, null, null).getData());
        verify(templates, times(2)).increaseStock(101L, 17, "key");
        verify(templates, times(2)).increaseStock(101L, 17);
        verify(access, times(7)).requireManagement(101L);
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
