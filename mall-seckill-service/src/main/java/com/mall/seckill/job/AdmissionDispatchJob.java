package com.mall.seckill.job;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.mapper.AdmissionMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import com.mall.seckill.service.DurableOrderPublisher;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class AdmissionDispatchJob {
    private static final int BATCH_SIZE = 256;
    private static final int MAX_ROUNDS = 16;

    private final AdmissionMapper admissions;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final DurableOrderPublisher publisher;
    private final SeckillAdmissionProperties mode;

    @Scheduled(fixedDelayString = "${mall.seckill.admission-poll-ms:50}")
    public void dispatch() {
        if (!mode.sqlDurable() && !admissions.hasDueDispatch()) {
            return;
        }
        for (int round = 0; round < MAX_ROUNDS; round++) {
            List<AdmissionMapper.Dispatch> batch = transactions.execute(tx -> {
                var due = admissions.due(BATCH_SIZE);
                if (!due.isEmpty()) {
                    admissions.lease(due);
                }
                return due;
            });
            if (batch == null || batch.isEmpty()) {
                return;
            }
            var messages = new ArrayList<SeckillOrderMessage>(batch.size());
            var isolated = new HashSet<String>();
            for (var row : batch) {
                try {
                    var message = json.readValue(row.payload(), SeckillOrderMessage.class);
                    message.setOrderId(row.orderId());
                    messages.add(message);
                    if (row.isolated()) {
                        isolated.add(row.orderId());
                    }
                } catch (RuntimeException | JsonProcessingException failure) {
                    log.error("Admission dispatch awaiting retry for {}", row.orderId(), failure);
                }
            }
            if (!publisher.publishBatch(messages, isolated) || batch.size() < BATCH_SIZE) {
                return;
            }
        }
    }
}
