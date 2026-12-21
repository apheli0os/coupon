package com.mall.common.constants;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class KafkaTopicContractTest {
    @Test
    void durableOrderAndCancelTopicsMustMatchTheirOwnListeners() {
        String orders = CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER;
        String cancellations = CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL;
        assertDoesNotThrow(() -> CommonConstant.requireKafkaDurableTopics(" " + orders, cancellations + " "));
        assertThrows(IllegalArgumentException.class, () -> CommonConstant.requireKafkaDurableTopics(null, cancellations));
        assertThrows(IllegalArgumentException.class, () -> CommonConstant.requireKafkaDurableTopics(" ", cancellations));
        assertThrows(IllegalArgumentException.class, () -> CommonConstant.requireKafkaDurableTopics(orders, null));
        assertThrows(IllegalArgumentException.class, () -> CommonConstant.requireKafkaDurableTopics(orders, " "));
        assertThrows(IllegalArgumentException.class, () -> CommonConstant.requireKafkaDurableTopics(cancellations, cancellations));
        assertThrows(IllegalArgumentException.class, () -> CommonConstant.requireKafkaDurableTopics(orders, orders));
    }
}
