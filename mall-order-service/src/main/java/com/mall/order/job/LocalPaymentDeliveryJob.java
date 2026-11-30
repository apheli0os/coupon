package com.mall.order.job;

import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.service.LocalPayments;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class LocalPaymentDeliveryJob {

    private final LocalPaymentMapper mapper;
    private final LocalPayments payments;

    @Scheduled(fixedDelayString = "${mall.local-payments.retry-ms:5000}", initialDelayString = "${mall.local-payments.retry-ms:5000}")
    public void retryDue() {
        for (var task : mapper.due()) {
            try {
                payments.deliver(task.userId(), task.orderId());
            } catch (RuntimeException failure) {
                mapper.backoff(task.userId(), task.orderId());
                log.warn("模拟渠道通知待重试 orderId={}", task.orderId(), failure);
            }
        }
    }
}
