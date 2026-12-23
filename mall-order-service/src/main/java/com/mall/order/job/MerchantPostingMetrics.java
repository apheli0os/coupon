package com.mall.order.job;

import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "mall.order.payment.async-posting", havingValue = "true")
public class MerchantPostingMetrics {
    private final SeckillOrderMapper orders;
    private final LocalPaymentMapper payments;
    private volatile double pending = Double.NaN;
    private volatile double overdue = Double.NaN;

    public MerchantPostingMetrics(SeckillOrderMapper orders, LocalPaymentMapper payments, MeterRegistry registry) {
        this.orders = orders;
        this.payments = payments;
        Gauge.builder("mall.order.payment.merchant.pending", this, target -> target.pending).register(registry);
        Gauge.builder("mall.order.payment.delivery.overdue.seconds", this, target -> target.overdue).register(registry);
    }

    @Scheduled(fixedDelayString = "${mall.order.payment.observation-ms:15000}")
    public void observe() {
        try {
            pending = orders.pendingMerchantPostings();
            Long seconds = payments.overdueDeliverySeconds();
            overdue = seconds == null ? 0 : seconds;
        } catch (RuntimeException unavailable) {
            pending = Double.NaN;
            overdue = Double.NaN;
            throw unavailable;
        }
    }
}
