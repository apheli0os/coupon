package com.mall.coupon.config;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.mall.common.message.OrderRefundedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.support.converter.MessagingMessageConverter;
import org.springframework.kafka.support.mapping.AbstractJavaTypeMapper;

import java.io.IOException;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Set;
import java.util.regex.Pattern;

final class RefundRecordConverter extends MessagingMessageConverter {
    static final Set<String> FORMAT_FAILURES = Set.of("wrong_type", "missing_value", "invalid_json", "wrong_shape", "invalid_identifiers");
    private static final byte[] REFUND_TYPE = OrderRefundedMessage.class.getName().getBytes(StandardCharsets.UTF_8);
    private static final Pattern DECIMAL_USER_ID = Pattern.compile("[1-9][0-9]{0,18}");
    private static final ObjectReader JSON = new ObjectMapper().reader()
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    RefundRecordConverter() {
        setHeaderMapper(null);
    }

    @Override
    protected OrderRefundedMessage extractAndConvertValue(ConsumerRecord<?, ?> record, Type type) {
        var typeHeader = record.headers().lastHeader(AbstractJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME);
        if (typeHeader != null && !Arrays.equals(typeHeader.value(), REFUND_TYPE)) {
            throw new InvalidRefundRecord("wrong_type");
        }
        if (!(record.value() instanceof byte[] bytes)) {
            throw new InvalidRefundRecord("missing_value");
        }
        JsonNode json;
        try {
            json = JSON.readTree(bytes);
        } catch (IOException ex) {
            throw new InvalidRefundRecord("invalid_json");
        }
        if (json == null || !json.isObject()) {
            throw new InvalidRefundRecord("wrong_shape");
        }
        long userId = userId(json.path("userId"));
        var order = json.path("orderId");
        var refund = json.path("refundId");
        if (!validId(order, 64) || !validId(refund, 96)) {
            throw new InvalidRefundRecord("invalid_identifiers");
        }
        var event = new OrderRefundedMessage();
        event.setUserId(userId);
        event.setOrderId(order.textValue());
        event.setRefundId(refund.textValue());
        return event;
    }

    private long userId(JsonNode user) {
        if (user.isIntegralNumber() && user.canConvertToLong() && user.longValue() > 0) {
            return user.longValue();
        }
        if (user.isTextual() && DECIMAL_USER_ID.matcher(user.textValue()).matches()) {
            try {
                return Long.parseLong(user.textValue());
            } catch (NumberFormatException overflow) {
                throw new InvalidRefundRecord("invalid_identifiers");
            }
        }
        throw new InvalidRefundRecord("invalid_identifiers");
    }

    private boolean validId(JsonNode node, int maxLength) {
        return node.isTextual() && !node.textValue().isBlank() && node.textValue().length() <= maxLength;
    }

    static final class InvalidRefundRecord extends RuntimeException {
        private static final long serialVersionUID = 1L;

        InvalidRefundRecord(String reason) {
            super(reason);
        }
    }
}
