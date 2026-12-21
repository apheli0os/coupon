package com.mall.seckill.config;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;

import java.util.Collection;

public final class SoldConsumerHealthIndicator implements HealthIndicator, ConsumerAwareRebalanceListener, MeterBinder {
    private final String salesGroup;
    private volatile boolean joined;

    public SoldConsumerHealthIndicator(String salesGroup) {
        this.salesGroup = salesGroup;
    }

    @Override
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        if (salesGroup.equals(consumer.groupMetadata().groupId())) {
            joined = true;
        }
    }

    @Override
    public Health health() {
        return joined ? Health.up().build() : Health.outOfService().withDetail("waitingFor", salesGroup).build();
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder("mall.seckill.sold.group.joined", this, indicator -> indicator.joined ? 1 : 0).register(registry);
    }
}
