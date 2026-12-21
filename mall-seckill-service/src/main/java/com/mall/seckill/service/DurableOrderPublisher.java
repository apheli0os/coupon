package com.mall.seckill.service;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public final class DurableOrderPublisher implements DisposableBean {
    private final KafkaTemplate<String, Object> kafka;
    private final AdmissionMapper admissions;
    private final ThreadPoolExecutor executor;
    private final ThreadPoolExecutor retries;
    private final Counter retryErrors;
    private final Counter isolatedAttempts;

    @Autowired
    public DurableOrderPublisher(@Qualifier("durableOrderKafkaTemplate") KafkaTemplate<String, Object> kafka,
            AdmissionMapper admissions, MeterRegistry registry) {
        this(kafka, admissions, registry, 1024);
    }

    DurableOrderPublisher(KafkaTemplate<String, Object> kafka, AdmissionMapper admissions, MeterRegistry registry, int queueCapacity) {
        this.kafka = kafka;
        this.admissions = admissions;
        executor = worker("publisher", registry, queueCapacity);
        retries = worker("retry", registry, queueCapacity);
        retryErrors = registry.counter("mall.seckill.admission.expedite.errors");
        isolatedAttempts = registry.counter("mall.seckill.admission.isolated.retries");
    }

    private static ThreadPoolExecutor worker(String stage, MeterRegistry registry, int queueCapacity) {
        var deferred = registry.counter("mall.seckill.admission.deferred", "stage", stage);
        var pool = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(queueCapacity), task -> {
            var worker = new Thread(task, "durable-order-" + stage);
            worker.setDaemon(true);
            return worker;
        }, (task, saturated) -> deferred.increment());
        Gauge.builder("mall.seckill.admission.queued", pool, p -> p.getQueue().size())
                .tag("stage", stage).register(registry);
        return pool;
    }

    public void publishCommitted(List<SeckillOrderMessage> snapshots) {
        if (!snapshots.isEmpty()) {
            executor.execute(() -> publishBatch(snapshots));
        }
    }

    public boolean publishBatch(List<SeckillOrderMessage> messages) {
        return publishBatch(messages, Set.of());
    }

    public boolean publishBatch(List<SeckillOrderMessage> messages, Set<String> isolated) {
        for (int index = 0; index < messages.size(); index++) {
            var message = messages.get(index);
            String orderId = message.getOrderId();
            try {
                message.setProducerSendMillis(System.currentTimeMillis());
                boolean retry = isolated.contains(orderId);
                if (retry) {
                    isolatedAttempts.increment();
                }
                String topic = retry ? OrderFailureProtocol.RETRY_TOPIC : CommonConstant.MQ_TOPIC_DURABLE_ORDER;
                kafka.send(topic, orderId, message).whenComplete((result, failure) -> {
                    if (failure != null) {
                        log.warn("Durable order send failed for {}", orderId, failure);
                        expedite(List.of(orderId));
                    }
                });
            } catch (RuntimeException failure) {
                log.warn("Durable order batch send stopped at {}", orderId, failure);
                expedite(messages.subList(index, messages.size()).stream().map(SeckillOrderMessage::getOrderId).toList());
                return false;
            }
        }
        return true;
    }

    private void expedite(List<String> orderIds) {
        retries.execute(() -> {
            try {
                admissions.expediteRetry(orderIds);
            } catch (RuntimeException failure) {
                retryErrors.increment();
                log.debug("Unable to expedite durable order retry for {}", orderIds, failure);
            }
        });
    }

    static SeckillOrderMessage snapshot(SeckillOrderMessage source, Long merchantId) {
        var copy = source.copy();
        copy.setMerchantId(merchantId);
        return copy;
    }

    @Override
    public void destroy() {
        executor.shutdownNow();
        retries.shutdownNow();
    }
}
