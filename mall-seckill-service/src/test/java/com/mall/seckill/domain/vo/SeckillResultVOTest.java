package com.mall.seckill.domain.vo;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.seckill.ReleaseReason;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

class SeckillResultVOTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void serializesContextOnlyForAPayableResult() throws Exception {
        var result = new SeckillResultVO();
        result.setQuoteContext("preview");
        assertHidden(result);
        result.setOrderId("  ");
        result.setOrderStatus(0);
        assertHidden(result);
        result.setOrderId("123");
        assertEquals("preview", result.getQuoteContext());
        assertEquals("preview", mapper.readTree(mapper.writeValueAsBytes(result)).path("quoteContext").asText());
        assertFalse(result.toString().contains("preview"));
        for (Integer status : new Integer[]{null, 1, 2, 3}) {
            result.setOrderStatus(status);
            assertHidden(result);
        }
        result.setOrderStatus(0);
        result.setReleaseReason(ReleaseReason.RESERVATION_EXPIRED);
        assertHidden(result);
        result.setReleaseReason(null);
        result.setQuoteContext(null);
        assertHidden(result);
    }

    private void assertHidden(SeckillResultVO result) throws Exception {
        assertNull(result.getQuoteContext());
        assertFalse(mapper.readTree(mapper.writeValueAsBytes(result)).has("quoteContext"));
    }
}
