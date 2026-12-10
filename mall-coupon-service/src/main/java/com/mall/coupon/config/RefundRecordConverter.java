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

final class RefundRecordConverter extends MessagingMessageConverter {
    static final Set<String> FORMAT_FAILURES = Set.of("wrong_type", "missing_value", "invalid_json", "wrong_shape", "invalid_identifiers");
    private static final byte[] REFUND_TYPE = OrderRefundedMessage.class.getName().getBytes(StandardCharsets.UTF_8);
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
        var user = json.path("userId");
        var order = json.path("orderId");
        var refund = json.path("refundId");
        if (!user.isIntegralNumber() || !user.canConvertToLong() || user.longValue() <= 0
                || !validId(order, 64) || !validId(refund, 96)) {
            throw new InvalidRefundRecord("invalid_identifiers");
        }
        var event = new OrderRefundedMessage();
        event.setUserId(user.longValue());
        event.setOrderId(order.textValue());
        event.setRefundId(refund.textValue());
        return event;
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
