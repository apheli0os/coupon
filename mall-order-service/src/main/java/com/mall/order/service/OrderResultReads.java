package com.mall.order.service;

import com.mall.common.seckill.CommittedOrderReads;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

@Component
@ConditionalOnProperty(name = "mall.order.result.await-creation", havingValue = "true")
public final class OrderResultReads {
    private final CommittedOrderReads signals;

    public OrderResultReads(@Qualifier("applicationTaskExecutor") Executor reads, MeterRegistry registry) {
        signals = new CommittedOrderReads(reads, registry, 512, 65L, 100, "mall.order.creation.read");
    }

    public <T> CompletionStage<T> read(long activity, long buyer, String order, Supplier<T> query) {
        return signals.read(activity, buyer, order, query);
    }

    public void committed(long activity, long buyer, String order) {
        signals.committed(activity, buyer, order);
    }
}
