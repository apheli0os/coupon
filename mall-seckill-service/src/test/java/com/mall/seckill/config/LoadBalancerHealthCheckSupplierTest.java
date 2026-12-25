package com.mall.seckill.config;

import com.mall.common.config.LoadBalancerHealthCheckConfig;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.servlet.context.AnnotationConfigServletWebApplicationContext;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.cloud.client.loadbalancer.LoadBalancerProperties;
import org.springframework.cloud.loadbalancer.annotation.LoadBalancerClientConfiguration;
import org.springframework.cloud.loadbalancer.core.DelegatingServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.core.HealthCheckServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.support.LoadBalancerClientFactory;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.mock.web.MockServletContext;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class LoadBalancerHealthCheckSupplierTest {

    private static final String SERVICE_ID = "mall-order-service";
    private static final String READINESS_PATH = "/actuator/health/readiness";

    @Test
    void blockingHealthCheckNeedsRestTemplateAndTracksReadinessTransitions() throws Exception {
        AtomicInteger primaryStatus = new AtomicInteger(200);
        AtomicInteger secondaryStatus = new AtomicInteger(200);
        HttpServer primary = startProbeServer(primaryStatus);
        HttpServer secondary = startProbeServer(secondaryStatus);
        try {
            ServiceInstance first = new DefaultServiceInstance(
                    "order-1", SERVICE_ID, "127.0.0.1", primary.getAddress().getPort(), false);
            ServiceInstance second = new DefaultServiceInstance(
                    "order-2", SERVICE_ID, "127.0.0.1", secondary.getAddress().getPort(), false);

            DiscoveryClient discovery = mock(DiscoveryClient.class);
            when(discovery.getInstances(SERVICE_ID)).thenReturn(List.of(first, second));

            LoadBalancerProperties properties = new LoadBalancerProperties();
            properties.getHealthCheck().getPath().put("default", READINESS_PATH);
            properties.getHealthCheck().setInterval(Duration.ofMillis(100));
            properties.getHealthCheck().setRefetchInstances(true);
            properties.getHealthCheck().setRefetchInstancesInterval(Duration.ofMillis(150));
            properties.getHealthCheck().setUpdateResultsList(false);

            LoadBalancerClientFactory factory = mock(LoadBalancerClientFactory.class);
            when(factory.getProperties(SERVICE_ID)).thenReturn(properties);

            try (var parentWithoutBean = servletParent(discovery, factory, false);
                 var childWithoutBean = loadBalancerChild(parentWithoutBean)) {
                assertTrue(childWithoutBean.getBeansOfType(ServiceInstanceListSupplier.class).isEmpty());
            }

            try (var parent = servletParent(discovery, factory, true);
                 var child = loadBalancerChild(parent)) {
                ServiceInstanceListSupplier supplier = child.getBean(ServiceInstanceListSupplier.class);
                assertTrue(hasHealthCheckDelegate(supplier));
                assertEquals(
                        Set.of(first.getPort(), second.getPort()),
                        awaitPorts(supplier, Set.of(first.getPort(), second.getPort())));

                secondaryStatus.set(503);
                assertEquals(
                        Set.of(first.getPort()),
                        awaitPorts(supplier, Set.of(first.getPort())));

                secondaryStatus.set(200);
                assertEquals(
                        Set.of(first.getPort(), second.getPort()),
                        awaitPorts(supplier, Set.of(first.getPort(), second.getPort())));
            }
        } finally {
            primary.stop(0);
            secondary.stop(0);
        }
    }

    private static AnnotationConfigServletWebApplicationContext servletParent(
            DiscoveryClient discovery, LoadBalancerClientFactory factory, boolean registerHealthCheckConfig) {
        var parent = new AnnotationConfigServletWebApplicationContext();
        parent.setServletContext(new MockServletContext());
        parent.getEnvironment().getPropertySources().addFirst(new MapPropertySource(
                "health-check",
                Map.of("spring.cloud.loadbalancer.configurations", "health-check")));
        parent.registerBean(DiscoveryClient.class, () -> discovery);
        parent.registerBean(LoadBalancerClientFactory.class, () -> factory);
        if (registerHealthCheckConfig) {
            parent.register(LoadBalancerHealthCheckConfig.class);
        }
        parent.refresh();
        return parent;
    }

    private static AnnotationConfigApplicationContext loadBalancerChild(
            AnnotationConfigServletWebApplicationContext parent) {
        var child = new AnnotationConfigApplicationContext();
        child.setParent(parent);
        child.getEnvironment().getPropertySources().addFirst(new MapPropertySource(
                "client",
                Map.of(
                        LoadBalancerClientFactory.PROPERTY_NAME, SERVICE_ID,
                        "spring.cloud.loadbalancer.configurations", "health-check")));
        child.register(LoadBalancerClientConfiguration.class);
        child.refresh();
        return child;
    }

    private static boolean hasHealthCheckDelegate(ServiceInstanceListSupplier supplier) {
        ServiceInstanceListSupplier current = supplier;
        while (current instanceof DelegatingServiceInstanceListSupplier delegating) {
            if (current instanceof HealthCheckServiceInstanceListSupplier) {
                return true;
            }
            current = delegating.getDelegate();
        }
        return current instanceof HealthCheckServiceInstanceListSupplier;
    }

    private static Set<Integer> awaitPorts(ServiceInstanceListSupplier supplier, Set<Integer> expected) {
        List<ServiceInstance> matched = supplier.get()
                .filter(instances -> portsOf(instances).equals(expected))
                .blockFirst(Duration.ofSeconds(3));
        return matched == null ? Set.of() : portsOf(matched);
    }

    private static Set<Integer> portsOf(List<ServiceInstance> instances) {
        return instances.stream().map(ServiceInstance::getPort).collect(Collectors.toSet());
    }

    private static HttpServer startProbeServer(AtomicInteger statusCode) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(READINESS_PATH, exchange -> {
            int code = statusCode.get();
            exchange.sendResponseHeaders(code, -1);
            exchange.close();
        });
        server.start();
        return server;
    }
}
