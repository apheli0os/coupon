package com.mall.gateway.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

final class AwaitHealthyInstance implements ServiceInstanceListSupplier, InitializingBean, DisposableBean {
    private final ServiceInstanceListSupplier health;
    private final Duration wait;
    private final Counter empty;
    private final Counter recovered;
    private final Counter unavailable;

    AwaitHealthyInstance(ServiceInstanceListSupplier health, Duration wait, MeterRegistry registry) {
        if (wait.isNegative()) {
            throw new IllegalArgumentException("Invalid service instance recovery interval");
        }
        this.health = health;
        this.wait = wait;
        empty = counter(registry, "empty");
        recovered = counter(registry, "recovered");
        unavailable = counter(registry, "unavailable");
    }

    private Counter counter(MeterRegistry registry, String outcome) {
        return registry.counter("mall.gateway.discovery.selection", "client", getServiceId(), "outcome", outcome);
    }

    @Override
    public String getServiceId() {
        return health.getServiceId();
    }

    @Override
    public Flux<List<ServiceInstance>> get() {
        return health.get().switchOnFirst((first, updates) -> {
            if (!first.hasValue() || !first.get().isEmpty() || wait.isZero()) {
                return updates;
            }
            empty.increment();
            return updates.filter(list -> !list.isEmpty()).next()
                    .timeout(wait, Mono.just(List.of()))
                    .defaultIfEmpty(List.of())
                    .doOnNext(list -> (list.isEmpty() ? unavailable : recovered).increment());
        });
    }

    @Override
    public void afterPropertiesSet() throws Exception {
        if (health instanceof InitializingBean bean) {
            bean.afterPropertiesSet();
        }
    }

    @Override
    public void destroy() throws Exception {
        if (health instanceof DisposableBean bean) {
            bean.destroy();
        }
    }
}
