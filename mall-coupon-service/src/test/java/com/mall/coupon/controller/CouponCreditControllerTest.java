package com.mall.coupon.controller;

import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.mapper.CouponCreditNoticeMapper;
import com.mall.coupon.mapper.CouponCreditNoticeMapper.Grant;
import com.mall.coupon.service.CouponCreditService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponCreditControllerTest {
    private final CouponCreditNoticeMapper notices = mock(CouponCreditNoticeMapper.class);
    private final CouponCreditController api = new CouponCreditController(new CouponCreditService(notices));

    @AfterEach
    void reset() {
        UserContext.clear();
    }

    @Test
    void onlyTheAuthenticatedOwnerCanReadTheirCursor() {
        assertThrows(BizException.class, () -> api.inbox(70, 5));
        UserContext.set(3L);
        assertThrows(BizException.class, () -> api.inbox(0, 5));
        assertThrows(BizException.class, () -> api.inbox(70, 0));
        assertThrows(BizException.class, () -> api.inbox(70, 101));
        assertThrows(BizException.class, () -> api.count(6L));
        verifyNoInteractions(notices);
        when(notices.inbox(3L, 70L, 5)).thenReturn(List.of(new Grant(12, 3, 6)));
        assertEquals(List.of(new CouponCreditService.Notice("12", "6")), api.inbox(70, 5).getData());
        UserContext.set(4L);
        assertEquals(List.of(), api.inbox(70, 5).getData());
    }

    @Test
    void aggregateRequiresAnAdministrator() {
        UserContext.set(7L, CommonConstant.ROLE_ADMIN);
        assertThrows(BizException.class, () -> api.count(-1L));
        when(notices.credited(6L)).thenReturn(20L);
        assertEquals(20L, api.count(6L).getData());
    }
}
