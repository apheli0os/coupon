package com.mall.gateway.config;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import reactor.core.publisher.Flux;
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
