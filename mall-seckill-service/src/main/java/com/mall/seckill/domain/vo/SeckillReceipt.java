package com.mall.seckill.domain.vo;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record SeckillReceipt(
        String orderId,
        State state,
        String protocolVersion,
        Integer partition,
        Long offset,
        String allocationToken) {

    public enum State {
        PROVISIONAL,
        DURABLY_ACCEPTED,
        KAFKA_DURABLE_ACCEPTED,
        PENDING_CONFIRMATION,
        RELEASED
    }

    public SeckillReceipt(String orderId, State state) {
        this(orderId, state, null, null, null, null);
    }

    public static SeckillReceipt kafkaDurableAccepted(String orderId, int partition, long offset, String allocationToken) {
        if (partition < 0 || offset < 0L) {
            throw new IllegalArgumentException("KAFKA_DURABLE_ACCEPTED requires non-negative Kafka partition and offset");
        }
        return new SeckillReceipt(orderId, State.KAFKA_DURABLE_ACCEPTED, "redis-kafka-durable-v1",
                partition, offset, allocationToken);
    }

    public static SeckillReceipt pendingConfirmation(String orderId) {
        return new SeckillReceipt(orderId, State.PENDING_CONFIRMATION, "redis-kafka-durable-v1",
                null, null, null);
    }

    public static SeckillReceipt released(String orderId, Integer partition, Long offset, String allocationToken) {
        Integer safePartition = partition != null && partition >= 0 ? partition : null;
        Long safeOffset = offset != null && offset >= 0L ? offset : null;
        return new SeckillReceipt(orderId, State.RELEASED, "redis-kafka-durable-v1",
                safePartition, safeOffset, allocationToken);
    }
}
