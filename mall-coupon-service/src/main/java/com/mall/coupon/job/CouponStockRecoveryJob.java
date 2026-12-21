package com.mall.coupon.job;

import com.mall.coupon.mapper.CouponStockOperationMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper.Backlog;
import com.mall.coupon.service.CouponStockOperations;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class CouponStockRecoveryJob {
    private static final int PAGE_SIZE = 32;
    private static final Backlog UNKNOWN = new Backlog(-1, -1000);
    private final CouponStockOperationMapper operations;
    private final CouponStockOperations stock;
    private final MeterRegistry metrics;
    private volatile Backlog backlog = UNKNOWN;

    public CouponStockRecoveryJob(CouponStockOperationMapper operations, CouponStockOperations stock, MeterRegistry metrics) {
        this.operations = operations;
        this.stock = stock;
        this.metrics = metrics;
        Gauge.builder("mall.coupon.stock.increase.pending", this, job -> job.backlog.pending()).register(metrics);
        Gauge.builder("mall.coupon.stock.increase.oldest.pending.ms", this, job -> job.backlog.ageMicros() / 1000.0).register(metrics);
    }

    @Scheduled(fixedDelayString = "${mall.coupon.stock-recovery-ms:2000}", initialDelay = 2000)
    public void recover() {
        try {
            for (var item : operations.due(PAGE_SIZE)) {
                if (Thread.currentThread().isInterrupted()) {
                    break;
                }
                try {
                    if (operations.lease(item.operationId()) == 1) {
                        stock.recover(item);
                    }
                } catch (RuntimeException failure) {
                    error();
                    log.warn("Stock retry failed template={} operation={}", item.templateId(), item.operationId(), failure);
                }
            }
            backlog = operations.backlog();
        } catch (RuntimeException failure) {
            backlog = UNKNOWN;
            error();
            log.warn("Unable to sample pending stock operations", failure);
        }
    }

    private void error() {
        metrics.counter("mall.coupon.stock.increase.attempts", "outcome", "error").increment();
    }
}
