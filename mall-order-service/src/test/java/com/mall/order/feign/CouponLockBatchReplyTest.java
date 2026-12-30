package com.mall.order.feign;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.R;
import com.mall.common.config.JacksonConfig;
import com.mall.common.message.CouponLockBatchRequest;
import com.mall.common.message.CouponLockBatchResult;
import com.mall.common.message.CouponLockResult;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.mock.http.MockHttpInputMessage;

import java.math.BigDecimal;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CouponLockBatchReplyTest {
    private static final String RETRY = "{\"status\":\"RETRY_INDIVIDUALLY\",\"entries\":[]}";
    private static final String ENVELOPE = "{\"code\":0,\"data\":" + RETRY + "}";
    private static final ObjectMapper HTTP = httpMapper();

    private static ObjectMapper httpMapper() {
        var builder = Jackson2ObjectMapperBuilder.json();
        new JacksonConfig().longToStringCustomizer().customize(builder);
        return builder.build();
    }

    private static CouponLockBatchResult.Entry row(long buyer, String order, long coupon) {
        var lock = new CouponLockResult();
        lock.setUserCouponId(coupon);
        lock.setDiscountAmount(new BigDecimal("10.00"));
        lock.setPayAmount(new BigDecimal("9999999989.99"));
        lock.setType(1);
        lock.setDiscountValue(new BigDecimal("10.00"));
        lock.setTarget(0);
        lock.setMerchantId(910000000000000001L);
        return new CouponLockBatchResult.Entry(buyer, order, coupon, lock);
    }

    private static CouponLockBatchResult locked() {
        return CouponLockBatchResult.locked(List.of(row(910000000000000002L, "Order-B", 920000000000000002L),
                row(910000000000000001L, "Order-A", 920000000000000001L)));
    }

    @Test
    void feignReadsTheActualEnvelopeWithQuotedLongsAndExactMoney() throws Exception {
        var type = CouponFeignClient.class.getMethod("lockCouponBatch", CouponLockBatchRequest.class).getReturnType();
        assertEquals(CouponLockBatchReply.class, type);
        var converter = new MappingJackson2HttpMessageConverter(HTTP);
        for (var result : List.of(locked(), CouponLockBatchResult.retryIndividually())) {
            byte[] response = HTTP.writeValueAsBytes(R.ok(result));
            var tree = HTTP.readTree(response);
            assertTrue(tree.get("code").isIntegralNumber());
            assertTrue(tree.get("success").booleanValue());
            if (result.status() == CouponLockBatchResult.Status.LOCKED) {
                assertTrue(tree.at("/data/entries/0/userId").isTextual());
                assertTrue(tree.at("/data/entries/0/userCouponId").isTextual());
                assertTrue(tree.at("/data/entries/0/result/userCouponId").isTextual());
            }
            var input = new MockHttpInputMessage(response);
            input.getHeaders().setContentType(MediaType.APPLICATION_JSON);
            var reply = (CouponLockBatchReply) converter.read(type, input);
            assertTrue(reply.isSuccess());
            assertEquals(result, reply.data());
        }
        var numeric = new ObjectMapper().findAndRegisterModules().writeValueAsBytes(R.ok(locked()));
        assertEquals(locked(), HTTP.readValue(numeric, CouponLockBatchReply.class).data());
        assertEquals(CouponLockBatchResult.retryIndividually(), HTTP.readValue(ENVELOPE, CouponLockBatchReply.class).data());
    }

    private static void reject(String json) {
        try {
            var reply = HTTP.readValue(json, CouponLockBatchReply.class);
            assertTrue(reply == null || !reply.isSuccess() && reply.data() == null);
        } catch (JsonProcessingException malformed) {
            assertNotNull(malformed.getOriginalMessage());
        }
    }

    @Test
    void requiresAnUnambiguousIntegerZeroAndAnExplicitRetryArray() throws Exception {
        for (String code : List.of("null", "false", "true", "1", "-1", "4294967296", "0.0", "0e0", "\"0\"", "[]", "{}")) {
            reject(ENVELOPE.replace("\"code\":0", "\"code\":" + code));
        }
        reject(ENVELOPE.replace("\"code\":0,", ""));
        for (String status : List.of("null", "1", "true", "\"1\"", "\"retry_individually\"", "\"RETRY_INDIVIDUALLY \"",
                "\" RETRY_INDIVIDUALLY\"", "\"LOCKED\"", "[\"RETRY_INDIVIDUALLY\"]")) {
            reject(ENVELOPE.replace("\"RETRY_INDIVIDUALLY\"", status));
        }
        for (String entries : List.of("null", "false", "0", "\"[]\"", "{}", "[null]", "[{}]")) {
            reject(ENVELOPE.replace("[]", entries));
        }
        reject(ENVELOPE.replace(",\"entries\":[]", ""));
        reject(ENVELOPE.replace("\"status\":\"RETRY_INDIVIDUALLY\",", ""));
        for (String success : List.of("null", "false", "0", "\"true\"")) {
            reject(ENVELOPE.replace("\"code\":0", "\"code\":0,\"success\":" + success));
        }
        assertFalse(HTTP.readValue(HTTP.writeValueAsBytes(R.fail(503, "unavailable")), CouponLockBatchReply.class).isSuccess());
    }

    @Test
    void duplicateConflictingOrTrailingFieldsCannotOverwriteTheDecision() throws Exception {
        for (String extra : List.of("\"code\":0", "\"code\":503", "\"Code\":1", "\"data\":null",
                "\"success\":false,\"success\":true", "\"message\":\"x\",\"message\":\"y\"")) {
            reject("{" + extra + "," + ENVELOPE.substring(1));
        }
        for (String extra : List.of("\"status\":\"LOCKED\"", "\"status\":\"RETRY_INDIVIDUALLY\"",
                "\"Status\":\"LOCKED\"", "\"entries\":null", "\"entries\":[]", "\"entries\":[{}]")) {
            reject(ENVELOPE.replace("\"data\":{", "\"data\":{" + extra + ","));
        }
        reject(ENVELOPE + ENVELOPE);
        String valid = HTTP.writeValueAsString(R.ok(locked()));
        reject(valid.replace("\"orderId\":\"Order-B\"", "\"orderId\":\"Order-A\",\"orderId\":\"Order-B\""));
        reject(valid.replace("\"userCouponId\":", "\"userCouponId\":1,\"userCouponId\":"));
        reject(valid.replace("\"Order-B\"", "17"));
        for (String buyer : List.of("910000000000000002.0", "0", "null", "\"0910000000000000002\"", "\"+910000000000000002\"",
                "\"9223372036854775808\"")) {
            reject(valid.replace("\"910000000000000002\"", buyer));
        }
    }
}
