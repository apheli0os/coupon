package com.mall.seckill.job;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class AdmissionDispatchJob {
    private final AdmissionMapper admissions;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final KafkaTemplate<String, Object> kafka;

    @Scheduled(fixedDelayString = "${mall.seckill.admission-poll-ms:50}")
    public void dispatch() {
        List<AdmissionMapper.Dispatch> batch = transactions.execute(tx -> {
            var due = admissions.due();
            if (!due.isEmpty()) {
                admissions.lease(due);
            }
            return due;
        });
        if (batch == null) {
            return;
        }
        for (var row : batch) {
            try {
                var message = json.readValue(row.payload(), SeckillOrderMessage.class);
                message.setProducerSendMillis(System.currentTimeMillis());
                kafka.send(CommonConstant.MQ_TOPIC_DURABLE_ORDER, row.orderId(), message).whenComplete((result, error) -> {
                    if (error != null) {
                        log.warn("Admission dispatch awaiting retry for {}", row.orderId(), error);
                    }
                });
            } catch (RuntimeException | JsonProcessingException failure) {
                log.error("Admission dispatch awaiting retry for {}", row.orderId(), failure);
            }
        }
    }
}
