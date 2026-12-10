package com.mall.seckill.service;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public final class DurableOrderPublisher implements DisposableBean {
    private final KafkaTemplate<String, Object> kafka;
    private final AdmissionMapper admissions;
    private final ThreadPoolExecutor executor;

    @Autowired
    public DurableOrderPublisher(KafkaTemplate<String, Object> kafka, AdmissionMapper admissions) {
        this(kafka, admissions, 1024);
    }

    DurableOrderPublisher(KafkaTemplate<String, Object> kafka, AdmissionMapper admissions, int queueCapacity) {
        this.kafka = kafka;
        this.admissions = admissions;
        executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(queueCapacity), task -> {
            var worker = new Thread(task, "durable-order-publisher");
            worker.setDaemon(true);
            return worker;
        }, new ThreadPoolExecutor.DiscardPolicy());
    }

    public void publishCommitted(List<SeckillOrderMessage> snapshots) {
        if (!snapshots.isEmpty()) {
            executor.execute(() -> publishBatch(snapshots));
        }
    }

    public boolean publishBatch(List<SeckillOrderMessage> messages) {
        for (int index = 0; index < messages.size(); index++) {
            var message = messages.get(index);
            String orderId = message.getOrderId();
            try {
                message.setProducerSendMillis(System.currentTimeMillis());
                kafka.send(CommonConstant.MQ_TOPIC_DURABLE_ORDER, orderId, message).whenComplete((result, failure) -> {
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
        executor.execute(() -> {
            try {
                admissions.expediteRetry(orderIds);
            } catch (RuntimeException failure) {
                log.debug("Unable to expedite durable order retry for {}", orderIds, failure);
            }
        });
    }

    static SeckillOrderMessage snapshot(SeckillOrderMessage source, Long merchantId) {
        var copy = new SeckillOrderMessage();
        copy.setOrderId(source.getOrderId());
        copy.setUserId(source.getUserId());
        copy.setActivityId(source.getActivityId());
        copy.setProductCode(source.getProductCode());
        copy.setMerchantId(merchantId);
        copy.setProductName(source.getProductName());
        copy.setSeckillPrice(source.getSeckillPrice());
        copy.setQuantity(source.getQuantity());
        copy.setStockBucket(source.getStockBucket());
        copy.setCreateTime(source.getCreateTime());
        copy.setProducerSendMillis(source.getProducerSendMillis());
        copy.setReservationTracked(source.getReservationTracked());
        copy.setDurableAdmission(source.getDurableAdmission());
        return copy;
    }

    @Override
    public void destroy() {
        executor.shutdownNow();
    }
}
