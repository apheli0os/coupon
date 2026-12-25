package com.mall.common.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.web.client.RestTemplateAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoadBalancerHealthCheckConfigTest {

    @Test
    void registersBoundedRestTemplateOnlyForServletHealthCheckConfiguration() {
        var servletRunner = new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(RestTemplateAutoConfiguration.class))
                .withUserConfiguration(LoadBalancerHealthCheckConfig.class);

        servletRunner.run(context -> assertFalse(context.containsBean("loadBalancerHealthCheckRestTemplate")));

        servletRunner.withPropertyValues("spring.cloud.loadbalancer.configurations=default")
                .run(context -> assertFalse(context.containsBean("loadBalancerHealthCheckRestTemplate")));

        servletRunner.withPropertyValues("spring.cloud.loadbalancer.configurations=health-check")
                .run(context -> assertNotNull(context.getBean(RestTemplate.class)));

        RestTemplate existing = new RestTemplate();
        servletRunner.withPropertyValues("spring.cloud.loadbalancer.configurations=health-check")
                .withBean("customRestTemplate", RestTemplate.class, () -> existing)
                .run(context -> assertSame(existing, context.getBean(RestTemplate.class)));

        new ApplicationContextRunner()
                .withPropertyValues("spring.cloud.loadbalancer.configurations=health-check")
                .withUserConfiguration(LoadBalancerHealthCheckConfig.class)
                .run(context -> assertFalse(context.containsBean("loadBalancerHealthCheckRestTemplate")));
    }

    @Test
    void probeRestTemplateTimesOutAgainstUnresponsivePeer() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread acceptor = new Thread(() -> {
                try (Socket ignored = server.accept()) {
                    release.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                }
            });
            acceptor.start();
            try {
                new WebApplicationContextRunner()
                        .withPropertyValues("spring.cloud.loadbalancer.configurations=health-check")
                        .withUserConfiguration(LoadBalancerHealthCheckConfig.class)
                        .run(context -> {
                            RestTemplate restTemplate = context.getBean(RestTemplate.class);
                            long startNanos = System.nanoTime();
                            ResourceAccessException error = assertThrows(
                                    ResourceAccessException.class,
                                    () -> restTemplate.getForEntity(
                                            "http://127.0.0.1:" + server.getLocalPort() + "/actuator/health/readiness",
                                            Void.class));
                            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                            assertInstanceOf(SocketTimeoutException.class, error.getCause());
                            assertTrue(elapsedMillis < 4_000L);
                        });
            } finally {
                release.countDown();
                acceptor.join(2_000L);
            }
        }
    }
}
