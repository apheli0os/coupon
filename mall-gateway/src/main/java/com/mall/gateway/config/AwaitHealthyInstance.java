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
    private final boolean isolateQueryDiscovery;
    private final Counter isolated;

    AwaitHealthyInstance(ServiceInstanceListSupplier health, Duration wait, MeterRegistry registry) {
        this(health, wait, registry, false);
    }

    AwaitHealthyInstance(ServiceInstanceListSupplier health, Duration wait, MeterRegistry registry, boolean isolateQueryDiscovery) {
        if (isolateQueryDiscovery && !SeckillQueryLoadBalancer.CLIENT.equals(health.getServiceId())) {
            throw new IllegalArgumentException("Discovery isolation requires the order query client");
        }
        this.isolateQueryDiscovery = isolateQueryDiscovery;
        if (wait.isNegative()) {
            throw new IllegalArgumentException("Invalid service instance recovery interval");
        }
        this.health = health;
        this.wait = wait;
        empty = counter(registry, "empty");
        recovered = counter(registry, "recovered");
        unavailable = counter(registry, "unavailable");
        isolated = counter(registry, "isolated");
        registry.gauge("mall.gateway.discovery.isolation", List.of(io.micrometer.core.instrument.Tag.of("client", getServiceId())),
                this, supplier -> supplier.isolateQueryDiscovery ? 1 : 0);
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
        Flux<List<ServiceInstance>> selected = health.get().switchOnFirst((first, updates) -> {
            if (!first.hasValue() || !first.get().isEmpty() || wait.isZero()) {
                return updates;
            }
            empty.increment();
            return updates.filter(list -> !list.isEmpty()).next()
                    .timeout(wait, Mono.just(List.of()))
                    .defaultIfEmpty(List.of())
                    .doOnNext(list -> (list.isEmpty() ? unavailable : recovered).increment());
        });
        if (!isolateQueryDiscovery) {
            return selected;
        }
        return selected.defaultIfEmpty(List.of()).map(instances -> {
            if (instances.isEmpty()) {
                isolated.increment();
                throw new SeckillQueryLoadBalancer.NoReadyInstance();
            }
            return instances;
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
