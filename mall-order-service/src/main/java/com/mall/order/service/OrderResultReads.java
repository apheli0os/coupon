package com.mall.order.service;

import com.mall.common.seckill.CommittedOrderReads;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executor;

@Component
@ConditionalOnProperty(name = "mall.order.result.await-creation", havingValue = "true")
public final class OrderResultReads extends CommittedOrderReads {
    public OrderResultReads(@Qualifier("applicationTaskExecutor") Executor reads, MeterRegistry registry) {
        super(reads, registry, 512, 65L, 100, "mall.order.creation.read");
    }
}
