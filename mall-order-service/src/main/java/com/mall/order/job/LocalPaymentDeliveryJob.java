package com.mall.order.job;

import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.service.LocalPayments;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.Set;

@Slf4j
@Component
public final class LocalPaymentDeliveryJob {

    private static final int PAGE_SIZE = 50;
    private static final int MAX_PAGES = 4;

    private final int pages;
    private final LocalPaymentMapper mapper;
    private final LocalPayments payments;
    private final Counter backoffFailures;

    public LocalPaymentDeliveryJob(LocalPaymentMapper mapper, LocalPayments payments, MeterRegistry registry) {
        this(mapper, payments, registry, MAX_PAGES);
    }

    @Autowired
    public LocalPaymentDeliveryJob(LocalPaymentMapper mapper, LocalPayments payments, MeterRegistry registry,
                                   @Value("${mall.local-payments.recovery-pages:4}") int pages) {
        if (pages < 1 || pages > MAX_PAGES) {
            throw new IllegalArgumentException("Payment recovery pages must be between 1 and 4");
        }
        this.pages = pages;
        registry.gauge("mall.order.recovery.payment.pages", this, job -> job.pages);
        this.mapper = mapper;
        this.payments = payments;
        backoffFailures = registry.counter("mall.order.recovery.write.failures", "operation", "payment_backoff");
    }

    @Scheduled(fixedDelayString = "${mall.local-payments.retry-ms:5000}", initialDelayString = "${mall.local-payments.retry-ms:5000}")
    public void retryDue() {
        Set<Delivery> attempted = pages > 1 ? new HashSet<>() : null;
        for (int page = 0; page < pages; page++) {
            if (!retryPage(attempted)) {
                break;
            }
        }
    }

    private boolean retryPage(Set<Delivery> attempted) {
        var due = mapper.due();
        int failed = 0;
        int unscheduled = 0;
        boolean repeated = false;
        for (var task : due) {
            if (attempted != null && !attempted.add(task)) {
                repeated = true;
                continue;
            }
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
        return !repeated && failed == 0 && due.size() == PAGE_SIZE;
    }
}
