package com.mall.coupon.domain.dto;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CouponQuoteRequestDTOTest {

    @Test
    void omittedSelectionPreservesWalletChoiceAndDecimalIdsStayExact() throws Exception {
        var mapper = new ObjectMapper();
        var request = mapper.readValue("{}", CouponQuoteRequestDTO.class);
        assertNull(request.selectedCouponId());
        request.setOrderId("order");
        request.setUserCouponId(Long.toString(Long.MAX_VALUE));
        var wire = mapper.writeValueAsString(request);
        assertFalse(wire.contains("selectedCouponId"));
        assertEquals(Long.MAX_VALUE, mapper.readValue(wire, CouponQuoteRequestDTO.class).selectedCouponId());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "-1", "0", "01", "+3", "1.2", "9223372036854775808", "10000000000000000000"})
    void invalidSelectionIsNeverAnUnfilteredRequest(String value) {
        var request = new CouponQuoteRequestDTO();
        request.setOrderId("order");
        request.setUserCouponId(value);
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class, request::selectedCouponId).getCode());
    }

    @Test
    void exactCouponNeedsAnOrderForServerSidePricing() {
        var request = new CouponQuoteRequestDTO();
        request.setUserCouponId("42");
        assertThrows(BizException.class, request::selectedCouponId);
        request.setOrderId("  ");
        assertThrows(BizException.class, request::selectedCouponId);
        request.setOrderId("order");
        assertEquals(42L, request.selectedCouponId());
    }
}
