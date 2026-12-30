package com.mall.common.constants;

public final class CommonConstant {

    private CommonConstant() {
    }

    /** 演示环境用户直通请求头；生产环境由网关覆盖注入 */
    public static final String USER_ID_HEADER = "X-User-Id";
    /** 用户角色请求头，由网关从 JWT 解析并覆盖注入 */
    public static final String USER_ROLE_HEADER = "X-User-Role";
    public static final String INTERNAL_AUTH_HEADER = "X-Internal-Key";
    public static final String DEFAULT_INTERNAL_KEY = "mall-coupon-platform-default-internal-key-2026";
    public static final String TRACE_ID_HEADER = "X-Trace-Id";
    public static final String MDC_TRACE_ID = "traceId";
    public static final String ROLE_USER = "USER";
    public static final String ROLE_ADMIN = "ADMIN";
    public static final String ROLE_MERCHANT = "MERCHANT";

    public static final String MQ_TAG_SECKILL_ORDER = "seckill-order";
    public static final String MQ_TAG_ORDER_TIMEOUT = "order-timeout";
    public static final String MQ_TOPIC_COUPON = "coupon-topic";
    public static final String MQ_TOPIC_SECKILL = "seckill-topic";
    public static final String MQ_TOPIC_DURABLE_ORDER = "seckill-admission-v2";
    public static final String MQ_TOPIC_DURABLE_ORDER_DLQ = MQ_TOPIC_DURABLE_ORDER + ".DLQ";
    public static final String MQ_TOPIC_DURABLE_CREATED = "seckill-created-v2";
    public static final String MQ_TOPIC_DURABLE_CANCEL = "seckill-cancel-v2";
    public static final String MQ_GROUP_DURABLE_ORDER = "order-admission-v2-group";
    public static final String MQ_TOPIC_KAFKA_DURABLE_ORDER = "seckill-kafka-durable-v1";
    public static final String MQ_TOPIC_KAFKA_DURABLE_ORDER_DLQ = MQ_TOPIC_KAFKA_DURABLE_ORDER + ".DLQ";
    public static final String MQ_TOPIC_KAFKA_DURABLE_CANCEL = "seckill-kafka-durable-cancel-v1";
    public static final String MQ_GROUP_KAFKA_DURABLE_ORDER = "order-kafka-durable-v1-group";
    public static final String MQ_GROUP_KAFKA_DURABLE_CANCEL = "seckill-kafka-durable-cancel-v1-group";
    /** 死信队列：消费重试耗尽后的消息在这里兜底告警 */
    public static final String MQ_DLQ_SECKILL_ORDER = "%DLQ%order-seckill-consumer-group";
    public static final String MQ_GROUP_SECKILL_ORDER = "order-seckill-consumer-group";
    public static final String MQ_GROUP_COUPON_EXPIRE = "coupon-expire-consumer-group";

    /* ---------------- Kafka 主链路 ---------------- */
    /** 领券异步落库 topic */
    public static final String MQ_TOPIC_COUPON_CLAIM = "coupon-claim-topic";
    public static final String MQ_TOPIC_COUPON_ISSUE = "coupon-issue-v2";
    public static final String MQ_TOPIC_COUPON_CREDITED = "coupon-credited-v1";
    public static final String MQ_GROUP_COUPON_ISSUE = "coupon-issue-v2-group";
    public static final String MQ_GROUP_COUPON_CLAIM = "coupon-claim-consumer-group";
    /** 秒杀订单消费失败重试耗尽后的死信 topic */
    public static final String MQ_TOPIC_SECKILL_DLQ = "seckill-topic.DLQ";
    public static final String MQ_TOPIC_SECKILL_ORDER_CREATED = "seckill-order-created-topic";
    public static final String MQ_TOPIC_SECKILL_CANCEL = "seckill-cancel-topic";
    public static final String MQ_GROUP_SECKILL_SOLD = "seckill-sold-counter-group";
    public static final String MQ_GROUP_COUPON_CANCEL_REFUND = "coupon-cancel-refund-group";
    public static final String MQ_TOPIC_ORDER_PAID = "order-paid-topic";
    public static final String MQ_TOPIC_ORDER_REFUNDED = "order-refunded-topic";
    public static final String MQ_TOPIC_COUPON_ORDER_REFUNDED_DLQ = "order-refunded-topic.coupon.DLQ";
    public static final String MQ_GROUP_COUPON_ORDER_REFUNDED = "coupon-order-refunded-group";
    public static final String MQ_GROUP_COUPON_ORDER_PAID = "coupon-order-paid-group";

    public static void requireKafkaDurableTopics(String orderTopic, String cancelTopic) {
        if (orderTopic == null || orderTopic.isBlank() || cancelTopic == null || cancelTopic.isBlank()) {
            throw new IllegalArgumentException("Kafka durable topics must be configured");
        }
        if (!MQ_TOPIC_KAFKA_DURABLE_ORDER.equals(orderTopic.trim())) {
            throw new IllegalArgumentException("Kafka durable order topic must match listener topic: " + MQ_TOPIC_KAFKA_DURABLE_ORDER);
        }
        if (!MQ_TOPIC_KAFKA_DURABLE_CANCEL.equals(cancelTopic.trim())) {
            throw new IllegalArgumentException("Kafka durable cancel topic must match listener topic: " + MQ_TOPIC_KAFKA_DURABLE_CANCEL);
        }
    }
}
