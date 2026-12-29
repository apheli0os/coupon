package com.mall.order.feign;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.mall.common.ResultCode;
import com.mall.common.message.CouponLockBatchRequest;
import com.mall.common.message.CouponLockBatchResult;

import java.io.IOException;
import java.util.Set;
import java.util.regex.Pattern;

@JsonDeserialize(using = CouponLockBatchReply.Decoder.class)
public record CouponLockBatchReply(Integer code, CouponLockBatchResult data) {
    public static CouponLockBatchReply unavailable() {
        return new CouponLockBatchReply(ResultCode.SYSTEM_ERROR.getCode(), null);
    }

    public boolean isSuccess() {
        return Integer.valueOf(0).equals(code) && data != null;
    }

    public static final class Decoder extends JsonDeserializer<CouponLockBatchReply> {
        private static final Set<String> FIELDS = Set.of("code", "message", "timestamp", "success", "data");
        private static final Pattern ID = Pattern.compile("[1-9][0-9]{0,18}");
        private static final ObjectMapper STRICT = JsonMapper.builder()
                .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY, DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                        DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
                .build();

        @Override
        public CouponLockBatchReply deserialize(JsonParser parser, DeserializationContext context) throws IOException {
            JsonNode root = STRICT.readTree(parser);
            if (!validEnvelope(root)) {
                return unavailable();
            }
            var data = root.path("data");
            var status = data.path("status");
            var entries = data.path("entries");
            if (!data.isObject() || data.size() != 2 || !status.isTextual() || !entries.isArray()) {
                return unavailable();
            }
            if ("RETRY_INDIVIDUALLY".equals(status.textValue()) && entries.isEmpty()) {
                return new CouponLockBatchReply(0, CouponLockBatchResult.retryIndividually());
            }
            if (!"LOCKED".equals(status.textValue()) || entries.size() < 2 || entries.size() > CouponLockBatchRequest.MAX_SIZE) {
                return unavailable();
            }
            for (var row : entries) {
                if (!validEntry(row)) {
                    return unavailable();
                }
            }
            return new CouponLockBatchReply(0, STRICT.treeToValue(data, CouponLockBatchResult.class));
        }

        private static boolean validEnvelope(JsonNode root) {
            if (root == null || !root.isObject()) {
                return false;
            }
            var code = root.path("code");
            if (!code.isIntegralNumber() || !code.canConvertToInt() || code.intValue() != 0) {
                return false;
            }
            for (var names = root.fieldNames(); names.hasNext();) {
                if (!FIELDS.contains(names.next())) {
                    return false;
                }
            }
            var success = root.get("success");
            return success == null || success.isBoolean() && success.booleanValue();
        }

        private static boolean validEntry(JsonNode row) {
            var coupon = row.path("userCouponId");
            var result = row.path("result");
            var returned = result.path("userCouponId");
            return row.isObject() && row.size() == 4 && row.path("orderId").isTextual()
                    && id(row.path("userId")) && id(coupon) && id(returned) && coupon.asText().equals(returned.asText())
                    && result.path("discountAmount").isNumber() && result.path("payAmount").isNumber()
                    && (!result.hasNonNull("merchantId") || id(result.path("merchantId")));
        }

        private static boolean id(JsonNode node) {
            return (node.isIntegralNumber() || node.isTextual()) && ID.matcher(node.asText()).matches();
        }
    }
}
