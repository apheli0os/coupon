package com.mall.seckill.service;

import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.CommittedOrderReads;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

@Component
@ConditionalOnProperty(name = "mall.seckill.result.await-creation", havingValue = "true")
public final class OrderCreationSignals {
    private final CommittedOrderReads signals;

    @Autowired
    public OrderCreationSignals(@Qualifier("applicationTaskExecutor") Executor reads, MeterRegistry registry,
                                @Value("${mall.seckill.result.extended-wait-percent:0}") int extendedPercent) {
        this(reads, registry, 512, 65L, extendedPercent);
    }

    public OrderCreationSignals(Executor reads, MeterRegistry registry) {
        this(reads, registry, 0);
    }

    OrderCreationSignals(Executor reads, MeterRegistry registry, int limit, long waitMillis) {
        this(reads, registry, limit, waitMillis, 0);
    }

    OrderCreationSignals(Executor reads, MeterRegistry registry, int limit, long waitMillis, int extendedPercent) {
        signals = new CommittedOrderReads(reads, registry, limit, waitMillis, extendedPercent, "mall.seckill.creation.read");
    }

    public <T> CompletionStage<T> read(long activity, long buyer, String order, Supplier<T> query) {
        return signals.read(activity, buyer, order, query);
    }

    long notificationBudget(boolean extended) {
        return signals.notificationBudget(extended);
    }

    static boolean extendedBuyer(long buyer, int percent) {
        return CommittedOrderReads.extendedBuyer(buyer, percent);
    }

    public void afterCreation(List<SeckillOrderMessage> messages) {
        if (messages == null) {
            return;
        }
        for (var message : messages) {
            if (message == null || message.getActivityId() == null || message.getUserId() == null
                    || message.getOrderId() == null || message.getOrderId().isBlank() || message.getOrderId().length() > 64
                    || !Integer.valueOf(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET).equals(message.getStockBucket())) {
                continue;
            }
            signals.committed(message.getActivityId(), message.getUserId(), message.getOrderId());
        }
    }
}
