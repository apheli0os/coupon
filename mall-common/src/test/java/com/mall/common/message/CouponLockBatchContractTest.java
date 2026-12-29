package com.mall.common.message;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Validation;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CouponLockBatchContractTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void validatesEveryRequestAndPreservesIdentityAndMoney() throws Exception {
        var request = new CouponLockRequest();
        request.setUserId(901000000000000001L);
        request.setOrderId("Checkout-A1");
        request.setUserCouponId(902000000000000011L);
        request.setOrderAmount(new BigDecimal("19.35"));
        request.setMerchantId(1234L);
        request.setProductCode("SKU-100");
        var rows = new ArrayList<>(List.of(request, request));
        var original = new CouponLockBatchRequest(rows);
        rows.clear();
        var copy = mapper.readValue(mapper.writeValueAsBytes(original), CouponLockBatchRequest.class);
        assertEquals(original, copy);
        assertEquals(2, copy.items().size());
        assertThrows(UnsupportedOperationException.class, copy.items()::clear);
        try (var factory = Validation.buildDefaultValidatorFactory()) {
            var validator = factory.getValidator();
            assertTrue(validator.validate(copy).isEmpty());
            assertTrue(validator.validate(new CouponLockBatchRequest(Collections.nCopies(16, request))).isEmpty());
            assertFalse(validator.validate(new CouponLockBatchRequest(null)).isEmpty());
            assertFalse(validator.validate(new CouponLockBatchRequest(List.of(request))).isEmpty());
            assertFalse(validator.validate(new CouponLockBatchRequest(Collections.nCopies(17, request))).isEmpty());
            copy.items().get(1).setOrderAmount(BigDecimal.ZERO);
            assertFalse(validator.validate(copy).isEmpty());
        }
    }

    @Test
    void preservesExplicitRollbackAndCorrelatedResultsAcrossSerialization() throws Exception {
        var reply = CouponLockBatchResult.retryIndividually();
        assertEquals(CouponLockBatchResult.Status.RETRY_INDIVIDUALLY, reply.status());
        assertTrue(reply.entries().isEmpty());
        assertEquals(reply, mapper.readValue(mapper.writeValueAsBytes(reply), CouponLockBatchResult.class));
        var a = entry(910000000000000001L, "same-prefix-A", 920000000000000001L);
        var b = entry(910000000000000002L, "same-prefix-B", 920000000000000002L);
        var mutable = new ArrayList<>(List.of(a, b));
        var locked = CouponLockBatchResult.locked(mutable);
        mutable.clear();
        var restored = mapper.readValue(mapper.writeValueAsBytes(locked), CouponLockBatchResult.class);
        assertEquals(CouponLockBatchResult.Status.LOCKED, restored.status());
        assertEquals(List.of(a, b), restored.entries());
        assertThrows(UnsupportedOperationException.class, restored.entries()::clear);
        assertThrows(IllegalArgumentException.class, () -> CouponLockBatchResult.locked(null));
        assertThrows(IllegalArgumentException.class, () -> CouponLockBatchResult.locked(List.of(a)));
        assertThrows(IllegalArgumentException.class, () -> CouponLockBatchResult.locked(Collections.nCopies(17, a)));
    }

    private static CouponLockBatchResult.Entry entry(long user, String order, long coupon) {
        var result = new CouponLockResult();
        result.setUserCouponId(coupon);
        result.setDiscountAmount(new BigDecimal("3.50"));
        result.setPayAmount(new BigDecimal("15.85"));
        return new CouponLockBatchResult.Entry(user, order, coupon, result);
    }
}
