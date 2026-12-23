package com.mall.order.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.trace.LocalTracing;
import com.mall.common.trace.TraceOperation;
import com.mall.order.domain.model.DurableOrderBatch;
import com.mall.order.job.OrderEventRelay;
import com.mall.order.service.KafkaDurableOrderService;
import com.mall.order.service.KafkaDurableOrderService.Outcome;
import com.mall.order.service.KafkaOrderTiming;
import com.mall.order.service.KafkaOrderTiming.Delivery;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

@Slf4j
@Component
@ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
public class KafkaDurableOrderConsumer {

    public static final int DEFAULT_SEGMENT_SIZE = 16;
    private static final String LISTENER_BATCHES = "mall.order.kafka_durable.listener_batches";
    private static final String SEGMENT_FALLBACKS = "mall.order.kafka_durable.segment_fallbacks";

    private final KafkaDurableOrderService durableOrderService;
    private final ObjectProvider<OrderEventRelay> eventRelay;
    private final KafkaOrderTiming timing;
    private LocalTracing tracing;

    @Autowired(required = false)
    void setTracing(LocalTracing tracing) {
        this.tracing = tracing;
    }

    public KafkaDurableOrderConsumer(KafkaDurableOrderService durableOrderService) {
        this(durableOrderService, null, null);
    }

    @Autowired
    public KafkaDurableOrderConsumer(
            KafkaDurableOrderService durableOrderService,
            ObjectProvider<OrderEventRelay> eventRelay,
            MeterRegistry registry) {
        this.durableOrderService = durableOrderService;
        this.eventRelay = eventRelay;
        this.timing = new KafkaOrderTiming(registry);
    }

    public sealed interface Dispatcher permits Single, OrderedBatch { }

    public record Single(KafkaDurableOrderConsumer consumer) implements Dispatcher {
        @KafkaListener(
                topics = CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER,
                groupId = CommonConstant.MQ_GROUP_KAFKA_DURABLE_ORDER,
                containerFactory = "kafkaDurableOrderListenerFactory")
        public void accept(ConsumerRecord<String, SeckillOrderMessage> record) {
            consumer.onDurableOrder(record);
        }
    }

    public static final class OrderedBatch implements Dispatcher {
        private final KafkaDurableOrderConsumer consumer;
        private final Map<String, Counter> batches;
        private final SegmentPlan plan;

        public OrderedBatch(KafkaDurableOrderConsumer consumer) {
            this(consumer, null);
        }

        public OrderedBatch(KafkaDurableOrderConsumer consumer, MeterRegistry registry) {
            this(consumer, registry, DEFAULT_SEGMENT_SIZE);
        }

        public OrderedBatch(KafkaDurableOrderConsumer consumer, MeterRegistry registry, int limit) {
            if (!DurableOrderBatch.supportsLimit(limit)) {
                throw new IllegalArgumentException("Kafka durable segment size must be 16, 32, 64, 128 or 256");
            }
            this.consumer = consumer;
            var counters = new HashMap<String, Counter>();
            for (String size : List.of("one", "small", "medium", "full", "large")) {
                Counter counter = registerCounter(registry, LISTENER_BATCHES, "size", size);
                if (counter != null) {
                    counters.put(size, counter);
                }
            }
            batches = Map.copyOf(counters);
            plan = new SegmentPlan(limit, registerCounter(registry, SEGMENT_FALLBACKS),
                    registerCounter(registry, "mall.order.kafka_durable.extended_batches"),
                    registerCounter(registry, "mall.order.kafka_durable.extended_orders"),
                    registerCounter(registry, "mall.order.kafka_durable.extended_splits"),
                    registerCounter(registry, "mall.order.kafka_durable.activity_splits"),
                    registerCounter(registry, "mall.order.kafka_durable.identity_splits"),
                    registerCounter(registry, "mall.order.kafka_durable.above_half_limit_batches"));
            if (registry != null) {
                try {
                    registry.gauge("mall.order.kafka_durable.segment_limit", plan, SegmentPlan::limit);
                } catch (RuntimeException ignored) {
                }
            }
        }

        @KafkaListener(
                topics = CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER,
                groupId = CommonConstant.MQ_GROUP_KAFKA_DURABLE_ORDER,
                containerFactory = "kafkaDurableOrderListenerFactory")
        public void accept(List<ConsumerRecord<String, SeckillOrderMessage>> records) {
            int size = records.size();
            if (size > 0) {
                increment(batches.get(sizeBucket(size)));
            }
            consumer.onDurableBatch(records, plan);
        }
    }

    private record SegmentPlan(int limit, Counter fallbacks, Counter extendedBatches, Counter extendedOrders,
            Counter splits, Counter activitySplits, Counter identitySplits, Counter aboveHalfLimit) {
        private static final SegmentPlan DEFAULT = new SegmentPlan(DEFAULT_SEGMENT_SIZE, null, null, null, null, null, null, null);

        private void committed(int size) {
            if (size > limit / 2) {
                increment(aboveHalfLimit);
            }
            if (size > DEFAULT_SEGMENT_SIZE) {
                increment(extendedBatches);
                if (extendedOrders != null) {
                    try {
                        extendedOrders.increment(size);
                    } catch (RuntimeException ignored) {
                    }
                }
            }
        }
    }

    private static String sizeBucket(int size) {
        if (size == 1) {
            return "one";
        }
        if (size <= 4) {
            return "small";
        }
        if (size < DEFAULT_SEGMENT_SIZE) {
            return "medium";
        }
        return size == DEFAULT_SEGMENT_SIZE ? "full" : "large";
    }

    private static Counter registerCounter(MeterRegistry registry, String name, String... tags) {
        try {
            return registry == null ? null : registry.counter(name, tags);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static void increment(Counter counter) {
        if (counter != null) {
            try {
                counter.increment();
            } catch (RuntimeException ignored) {
            }
        }
    }

    public void onDurableBatch(List<ConsumerRecord<String, SeckillOrderMessage>> records) {
        onDurableBatch(records, SegmentPlan.DEFAULT);
    }

    private void onDurableBatch(List<ConsumerRecord<String, SeckillOrderMessage>> records, SegmentPlan plan) {
        Delivery delivery = timing.start();
        records.forEach(delivery::arrived);
        try (var batch = tracing == null ? TraceOperation.DISABLED : tracing.process(records)) {
            dispatch(records, plan, delivery);
            batch.completed();
        }
    }

    private void dispatch(List<ConsumerRecord<String, SeckillOrderMessage>> records, SegmentPlan plan, Delivery delivery) {
        int next = 0;
        int splitEnd = 0;
        int reconcileAt = -1;
        while (next < records.size()) {
            try {
                if (next == reconcileAt) {
                    handleOne(records.get(next), delivery);
                    next++;
                    reconcileAt = -1;
                    continue;
                }
                int limit = next < splitEnd ? Math.min(next + DEFAULT_SEGMENT_SIZE, splitEnd)
                        : Math.min(next + plan.limit(), records.size());
                if (reconcileAt > next) {
                    limit = reconcileAt;
                }
                int end = activityEnd(records, next, limit);
                if (end < limit) {
                    increment(plan.activitySplits());
                }
                int size = DurableOrderBatch.prefixSize(end - next);
                end = next + size;
                if (size > 1 && durableOrderService.tryCreateBatch(records.subList(next, end), delivery)) {
                    plan.committed(size);
                    wakeRelay();
                    next = end;
                } else if (size > 1 && plan.limit() > DurableOrderBatch.REDIS_CHUNK
                        && durableOrderService.tryReconcileBatch(records.subList(next, end))) {
                    next = end;
                } else if (size > DEFAULT_SEGMENT_SIZE) {
                    increment(plan.splits());
                    splitEnd = end;
                } else {
                    if (size > 1) {
                        increment(plan.fallbacks());
                        int duplicate = firstRepeatedIdentity(records, next, end);
                        if (duplicate < end) {
                            increment(plan.identitySplits());
                            reconcileAt = duplicate;
                            continue;
                        }
                    }
                    while (next < end) {
                        handleOne(records.get(next), delivery);
                        next++;
                    }
                }
            } catch (RuntimeException failure) {
                throw new BatchListenerFailedException("Unconfirmed Kafka durable order", failure, next);
            }
        }
    }

    private static int firstRepeatedIdentity(List<ConsumerRecord<String, SeckillOrderMessage>> records, int start, int end) {
        var buyers = new HashSet<Long>();
        var orders = new HashSet<String>();
        var slots = new HashSet<Integer>();
        for (int i = start; i < end; i++) {
            var message = records.get(i).value();
            if (message.getUserId() == null || message.getOrderId() == null || message.getAllocationSlot() == null) {
                return end;
            }
            if (!buyers.add(message.getUserId()) || !orders.add(message.getOrderId()) || !slots.add(message.getAllocationSlot())) {
                return i;
            }
        }
        return end;
    }

    private static int activityEnd(List<ConsumerRecord<String, SeckillOrderMessage>> records, int start, int limit) {
        var first = records.get(start);
        if (first == null || first.value() == null) {
            return start + 1;
        }
        for (int i = start + 1; i < limit; i++) {
            var record = records.get(i);
            if (record == null || record.value() == null || first.partition() != record.partition()
                    || !Objects.equals(first.topic(), record.topic())
                    || !Objects.equals(first.value().getActivityId(), record.value().getActivityId())) {
                return i;
            }
        }
        return limit;
    }

    public void onDurableOrder(ConsumerRecord<String, SeckillOrderMessage> record) {
        Delivery delivery = timing.start();
        delivery.arrived(record);
        try (var attempt = tracing == null || record == null ? TraceOperation.DISABLED : tracing.process(List.of(record))) {
            handleOne(record, delivery);
            attempt.completed();
        }
    }

    private void handleOne(ConsumerRecord<String, SeckillOrderMessage> record, Delivery delivery) {
        if (record == null || record.value() == null) {
            throw new IllegalArgumentException("Kafka durable record requires a payload");
        }
        Outcome outcome = durableOrderService.consume(record.value(), record.partition(), record.offset(), delivery);
        if (outcome == Outcome.CREATED || outcome == Outcome.MISSING_RESERVATION_RECOVERED) {
            wakeRelay();
        }
    }

    private void wakeRelay() {
        OrderEventRelay relay = eventRelay == null ? null : eventRelay.getIfAvailable();
        if (relay != null) {
            KafkaDurableOrderService.afterOrderCommit(relay::wake);
        }
    }

    @KafkaListener(
            topics = CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER_DLQ,
            groupId = CommonConstant.MQ_GROUP_KAFKA_DURABLE_ORDER + "-dlq",
            containerFactory = "dlqKafkaListenerContainerFactory")
    public void onDurableOrderDlq(ConsumerRecord<String, Object> record) {
        log.error("[KAFKA-DURABLE-DLQ] topic={} partition={} offset={} key={}",
                record.topic(), record.partition(), record.offset(), record.key());
    }
}
