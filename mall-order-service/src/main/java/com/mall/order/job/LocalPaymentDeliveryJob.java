package com.mall.order.job;

import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.service.LocalPayments;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class LocalPaymentDeliveryJob {

    private final LocalPaymentMapper mapper;
    private final LocalPayments payments;
    private final Counter backoffFailures;

    public LocalPaymentDeliveryJob(LocalPaymentMapper mapper, LocalPayments payments, MeterRegistry registry) {
        this.mapper = mapper;
        this.payments = payments;
        backoffFailures = registry.counter("mall.order.recovery.write.failures", "operation", "payment_backoff");
    }

    @Scheduled(fixedDelayString = "${mall.local-payments.retry-ms:5000}", initialDelayString = "${mall.local-payments.retry-ms:5000}")
    public void retryDue() {
        int failed = 0;
        int unscheduled = 0;
        for (var task : mapper.due()) {
            try {
                if (!payments.republishIfPending(task)) {
                    payments.deliver(task.userId(), task.orderId());
                }
            } catch (RuntimeException failure) {
                if (++failed == 1) {
                    log.warn("模拟渠道通知待重试 orderId={}", task.orderId(), failure);
                }
                try {
                    mapper.backoff(task.userId(), task.orderId());
                } catch (RuntimeException writeFailure) {
                    if (++unscheduled == 1) {
                        log.warn("Payment retry write failed orderId={}", task.orderId(), writeFailure);
                    }
                }
            }
        }
        if (unscheduled > 0) {
            backoffFailures.increment(unscheduled);
        }
    }
}
