package com.mall.gateway.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.common.CompositeCustomizer;
import io.github.resilience4j.spring6.circuitbreaker.configure.CircuitBreakerConfigurationProperties;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.gateway.support.NotFoundException;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AwaitHealthyInstanceTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final List<ServiceInstance> live = List.of(new DefaultServiceInstance("a", "test", "localhost", 1, false));

    private AwaitHealthyInstance fixture(Flux<List<ServiceInstance>> updates, Duration wait) {
        var source = mock(ServiceInstanceListSupplier.class);
        when(source.getServiceId()).thenReturn("test");
        when(source.get()).thenReturn(updates);
        return new AwaitHealthyInstance(source, wait, registry);
    }

    private double count(String outcome) {
        return registry.get("mall.gateway.discovery.selection").tags("client", "test", "outcome", outcome).counter().count();
    }

    private AwaitHealthyInstance isolated(Flux<List<ServiceInstance>> updates, Duration limit) {
        var source = mock(ServiceInstanceListSupplier.class);
        when(source.getServiceId()).thenReturn(SeckillQueryLoadBalancer.CLIENT);
        when(source.get()).thenReturn(updates);
        return new AwaitHealthyInstance(source, limit, registry, true);
    }

    @Test
    void onlyTheQueryClientMaySeparateMissingDiscoveryFromFailedCalls() {
        var source = mock(ServiceInstanceListSupplier.class);
        when(source.getServiceId()).thenReturn(SeckillServiceLoadBalancer.SERVICE);
        assertThrows(IllegalArgumentException.class, () -> new AwaitHealthyInstance(source, Duration.ZERO, registry, true));
        assertThrows(SeckillQueryLoadBalancer.NoReadyInstance.class,
                () -> isolated(Flux.empty(), Duration.ZERO).get().blockFirst());
        assertThrows(SeckillQueryLoadBalancer.NoReadyInstance.class,
                () -> isolated(Flux.just(List.of()), Duration.ZERO).get().blockFirst());
        assertThrows(IllegalStateException.class,
                () -> isolated(Flux.error(new IllegalStateException("discovery error")), Duration.ZERO).get().blockFirst());
        assertEquals(live, isolated(Flux.just(List.of(), live), Duration.ofSeconds(1)).get().blockFirst());
    }

    @Test
    void emptyQueryStillTimesOutWithoutForwardingAndCancellationStopsWaiting() {
        var empty = Flux.<List<ServiceInstance>>just(List.of()).concatWith(Flux.never());
        var forwards = new AtomicInteger();
        var query = isolated(empty, Duration.ofMillis(20)).get().doOnNext(list -> forwards.incrementAndGet());
        assertThrows(SeckillQueryLoadBalancer.NoReadyInstance.class, () -> query.blockFirst(Duration.ofSeconds(2)));
        assertEquals(0, forwards.get());
        var cancelled = new AtomicInteger();
        isolated(empty.doOnCancel(cancelled::incrementAndGet), Duration.ofSeconds(2)).get().subscribe().dispose();
        assertEquals(1, cancelled.get());
        assertEquals(1, registry.get("mall.gateway.discovery.selection")
                .tags("client", SeckillQueryLoadBalancer.CLIENT, "outcome", "unavailable").counter().count());
    }

    @Test
    void discoveryMissesDoNotOpenTheCircuitAndRealFailuresStillDo() throws Exception {
        var environment = new StandardEnvironment();
        var yaml = new YamlPropertySourceLoader().load("gateway", new ClassPathResource("application.yml")).get(0);
        environment.getPropertySources().addFirst(yaml);
        var settings = Binder.get(environment).bind("resilience4j.circuitbreaker", CircuitBreakerConfigurationProperties.class).get();
        var config = settings.createCircuitBreakerConfig("seckillReadCb", settings.getInstances().get("seckillReadCb"),
                new CompositeCustomizer<>(List.of()));
        assertEquals(20, config.getSlidingWindowSize());
        assertEquals(10, config.getMinimumNumberOfCalls());
        assertEquals(50.0f, config.getFailureRateThreshold());
        assertFalse(config.getIgnoreExceptionPredicate().test(new java.util.concurrent.TimeoutException()));
        assertFalse(config.getIgnoreExceptionPredicate().test(new java.io.IOException()));
        var defaults = settings.createCircuitBreakerConfig("default", settings.getConfigs().get("default"),
                new CompositeCustomizer<>(List.of()));
        assertFalse(defaults.getIgnoreExceptionPredicate().test(new SeckillQueryLoadBalancer.NoReadyInstance()));
        assertFalse(config.getIgnoreExceptionPredicate().test(new NotFoundException("other cause")));
        var breaker = CircuitBreaker.of("seckillReadCb", config);
        var missed = isolated(Flux.just(List.of()), Duration.ZERO);
        var healthy = isolated(Flux.just(live), Duration.ZERO);
        for (int i = 0; i < 20; i++) {
            assertThrows(SeckillQueryLoadBalancer.NoReadyInstance.class, () ->
                    missed.get().next().transformDeferred(CircuitBreakerOperator.of(breaker)).block());
        }
        assertEquals(0, breaker.getMetrics().getNumberOfBufferedCalls());
        assertEquals(20.0, registry.get("mall.gateway.discovery.selection")
                .tags("client", SeckillQueryLoadBalancer.CLIENT, "outcome", "isolated").counter().count());
        assertEquals(live, healthy.get().next().transformDeferred(CircuitBreakerOperator.of(breaker)).block());
        for (int i = 0; i < 9; i++) {
            assertThrows(NotFoundException.class, () -> Mono.error(new NotFoundException("other"))
                    .transformDeferred(CircuitBreakerOperator.of(breaker)).block());
        }
        assertEquals(CircuitBreaker.State.OPEN, breaker.getState());
        assertEquals(9, breaker.getMetrics().getNumberOfFailedCalls());
    }

    @Test
    void healthySelectionIsImmediateAndZeroWaitPreservesOriginalBehavior() {
        assertEquals(live, fixture(Flux.just(live), Duration.ofSeconds(2)).get().blockFirst());
        assertEquals(List.of(), fixture(Flux.just(List.of(), live), Duration.ZERO).get().blockFirst());
        assertEquals(0.0, count("empty"));
        assertThrows(IllegalArgumentException.class, () -> fixture(Flux.empty(), Duration.ofMillis(-1)));
    }

    @Test
    void emptySelectionWaitsForSharedUpdatesAndEmitsOnlyOneResult() {
        var updates = Sinks.many().multicast().<List<ServiceInstance>>directBestEffort();
        var subscriptions = new AtomicInteger();
        var view = fixture(updates.asFlux().doOnSubscribe(s -> subscriptions.incrementAndGet()), Duration.ofSeconds(2));
        var result = view.get().collectList().toFuture();
        assertTrue(updates.tryEmitNext(List.of()).isSuccess());
        assertTrue(updates.tryEmitNext(List.of()).isSuccess());
        assertFalse(result.isDone());
        assertTrue(updates.tryEmitNext(live).isSuccess());
        assertEquals(List.of(live), result.join());
        assertEquals(1, subscriptions.get());
        assertEquals(1.0, count("recovered"));
        assertEquals(0, updates.currentSubscriberCount());
    }

    @Test
    void deadlineAndCancellationDoNotSelectDeadInstances() {
        var updates = Flux.<List<ServiceInstance>>just(List.of()).concatWith(Flux.never());
        assertEquals(List.of(), fixture(updates, Duration.ofMillis(20)).get().blockFirst(Duration.ofSeconds(2)));
        var cancelled = new AtomicInteger();
        var active = fixture(updates.doOnCancel(cancelled::incrementAndGet), Duration.ofSeconds(2));
        active.get().subscribe().dispose();
        assertEquals(1, cancelled.get());
        assertEquals(2.0, count("empty"));
        assertEquals(1.0, count("unavailable"));
        assertEquals(0.0, count("recovered"));
    }
}
