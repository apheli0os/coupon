package com.mall.order.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.trace.TraceIdSupport;
import com.mall.order.feign.AdmissionFeignClient;
import com.mall.order.job.OrderEventRelay;
import com.mall.order.service.OrderService;
import com.mall.order.service.SeckillOrderBatchFailure;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;

@Slf4j
@Component
public class SeckillOrderConsumer {

    private static final int MAX_ISOLATED_FETCH_WAIT_MS = 2500;

    private final OrderService orderService;
    private final AdmissionFeignClient admissions;
    private final boolean sharded;
    private final ObjectProvider<OrderEventRelay> eventRelay;
    private volatile int isolatedFetchWaitMs;

    public SeckillOrderConsumer(OrderService orderService, AdmissionFeignClient admissions, Environment environment) {
        this(orderService, admissions, environment, null);
    }

    @Autowired
    public SeckillOrderConsumer(OrderService orderService, AdmissionFeignClient admissions, Environment environment,
                                ObjectProvider<OrderEventRelay> eventRelay) {
        this.orderService = orderService;
        this.admissions = admissions;
        sharded = environment.matchesProfiles("sharding");
        this.eventRelay = eventRelay;
    }

    @Autowired(required = false)
    void configureIsolatedFetch(@Value("${mall.order.kafka.isolated-fetch-wait-ms:0}") int waitMs) {
        if (waitMs < 0 || waitMs > MAX_ISOLATED_FETCH_WAIT_MS) {
            throw new IllegalArgumentException("Isolated fetch wait must be 0..2500 ms");
        }
        isolatedFetchWaitMs = waitMs;
    }

    public String[] isolatedFetchProperties() {
        int waitMs = isolatedFetchWaitMs;
        if (waitMs <= 0) {
            return new String[]{"max.poll.records=32"};
        }
        return new String[]{
                "max.poll.records=32",
                "fetch.min.bytes=1",
                "fetch.max.wait.ms=" + waitMs
        };
    }

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_SECKILL,
            groupId = CommonConstant.MQ_GROUP_SECKILL_ORDER,
            concurrency = "${mall.order.kafka.compatibility-workers:${spring.kafka.listener.concurrency:1}}",
            containerFactory = "seckillBatchListenerContainerFactory",
            properties = {"max.poll.records=${mall.order.kafka.max-poll-records:256}",
                    "fetch.min.bytes=${mall.order.kafka.fetch-min-bytes:32768}",
                    "fetch.max.wait.ms=${mall.order.kafka.fetch-max-wait-ms:20}"})
    public void onMessages(List<SeckillOrderMessage> messages) {
        consumeBatch(messages, orderService::createSeckillOrders, message ->
                Boolean.TRUE.equals(message.getDurableAdmission()) ? "Durable admissions require the v2 topic" : null);
    }

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_DURABLE_ORDER, groupId = "#{@purchaseGroups.orders()}",
            concurrency = "${mall.order.kafka.compatibility-workers:${spring.kafka.listener.concurrency:1}}",
            containerFactory = "seckillBatchListenerContainerFactory",
            properties = {"max.poll.records=${mall.order.kafka.max-poll-records:256}",
                    "fetch.min.bytes=${mall.order.kafka.durable-fetch-min-bytes:16384}",
                    "fetch.max.wait.ms=${mall.order.kafka.durable-fetch-max-wait-ms:20}"})
    public void onDurableMessages(List<SeckillOrderMessage> messages) {
        var owners = sharded ? authoritativeOwners(messages) : Map.<String, AdmissionOwner>of();
        consumeBatch(messages, orderService::createDurableSeckillOrders, message -> {
            if (!Boolean.TRUE.equals(message.getDurableAdmission())) {
                return "Legacy messages require the legacy order topic";
            }
            if (sharded) {
                var owner = owners.get(message.getOrderId());
                if (owner == null || !owner.matches(message)) {
                    return "Order identity does not match the admission ledger";
                }
            }
            return null;
        });
    }

    @KafkaListener(topics = OrderFailureProtocol.RETRY_TOPIC, groupId = "order-admission-v2-retry-group",
            concurrency = "${mall.order.kafka.isolated-concurrency:2}", containerFactory = "seckillBatchListenerContainerFactory",
            properties = "#{__listener.isolatedFetchProperties()}")
    public void onIsolatedMessages(List<SeckillOrderMessage> messages) {
        onDurableMessages(messages);
    }

    private Map<String, AdmissionOwner> authoritativeOwners(List<SeckillOrderMessage> messages) {
        var ids = messages.stream().filter(Objects::nonNull).map(SeckillOrderMessage::getOrderId)
                .filter(id -> id != null && !id.isBlank() && id.length() <= 64).distinct().toList();
        var owners = new HashMap<String, AdmissionOwner>();
        for (int start = 0; start < ids.size(); start += 256) {
            var reply = admissions.owners(ids.subList(start, Math.min(start + 256, ids.size())));
            if (reply == null || !reply.isSuccess() || reply.getData() == null) {
                throw new IllegalStateException("Admission ledger unavailable for sharded order creation");
            }
            for (var owner : reply.getData()) {
                owners.put(owner.orderId(), owner);
            }
        }
        return owners;
    }

    private void consumeBatch(List<SeckillOrderMessage> messages, Consumer<List<SeckillOrderMessage>> handler,
            Function<SeckillOrderMessage, String> protocolRejection) {
        for (int index = 0; index < messages.size(); index++) {
            SeckillOrderMessage message = messages.get(index);
            String reason = message == null ? "Missing seckill order message" : protocolRejection.apply(message);
            if (reason != null) {
                if (index > 0) {
                    createOrders(messages.subList(0, index), handler);
                }
                throw new BatchListenerFailedException(reason, index);
            }
        }
        createOrders(messages, handler);
    }

    private void createOrders(List<SeckillOrderMessage> messages, Consumer<List<SeckillOrderMessage>> handler) {
        try {
            handler.accept(messages);
        } catch (SeckillOrderBatchFailure failure) {
            throw new BatchListenerFailedException(failure.getMessage(), failure.getCause(), failure.index());
        }
        OrderEventRelay relay = eventRelay == null ? null : eventRelay.getIfAvailable();
        if (relay != null && !messages.isEmpty()) {
            relay.wake();
        }
        log.debug("Processed seckill order batch count={}", messages.size());
        if (log.isDebugEnabled()) {
            for (var row : messages) {
                if (TraceIdSupport.isValid(row.getOriginTraceId())) {
                    log.debug("Order processing finished orderId={} origin={}", row.getOrderId(), row.getOriginTraceId().trim());
                }
            }
        }
    }
}
