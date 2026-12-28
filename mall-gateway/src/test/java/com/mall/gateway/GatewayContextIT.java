package com.mall.gateway;

import com.mall.gateway.controller.GatewayFallbackController;
import com.mall.gateway.filter.AuthGlobalFilter;
import com.mall.gateway.filter.TraceIdGlobalFilter;
import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.cloud.circuitbreaker.resilience4j.ReactiveResilience4JCircuitBreakerFactory;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.ReactiveDiscoveryClient;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import reactor.core.publisher.Flux;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@SpringBootTest(classes = {GatewayApplication.class, GatewayContextIT.QueryFixture.class},
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Tag("container-integration")
class GatewayContextIT {

    private static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
                    .withExposedPorts(6379)
                    .withCommand("redis-server", "--save", "", "--appendonly", "no");

    static {
        REDIS.start();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class QueryFixture {
        @Bean(destroyMethod = "close")
        @Primary
        QueryDiscovery queryDiscovery() throws IOException {
            return new QueryDiscovery();
        }
    }

    static final class QueryDiscovery implements ReactiveDiscoveryClient, AutoCloseable {
        private final HttpServer server;
        private final ServiceInstance peer;
        final AtomicInteger calls = new AtomicInteger();
        volatile boolean ready;
        volatile int status = 200;

        QueryDiscovery() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/actuator/health/queries", request -> {
                request.sendResponseHeaders(200, -1);
                request.close();
            });
            server.createContext("/api/seckill/result", request -> {
                calls.incrementAndGet();
                var data = "{\"code\":0,\"data\":{\"orderId\":\"3\"}}".getBytes(StandardCharsets.UTF_8);
                request.getResponseHeaders().set("Content-Type", "application/json");
                request.sendResponseHeaders(status, data.length);
                try (var body = request.getResponseBody()) {
                    body.write(data);
                }
            });
            server.start();
            peer = new DefaultServiceInstance("query-a", "mall-seckill-service", "127.0.0.1",
                    server.getAddress().getPort(), false);
        }

        @Override
        public String description() {
            return "Isolated order lookup fixture";
        }

        @Override
        public Flux<ServiceInstance> getInstances(String serviceId) {
            return Flux.defer(() -> ready && peer.getServiceId().equals(serviceId) ? Flux.just(peer) : Flux.empty());
        }

        @Override
        public Flux<String> getServices() {
            return Flux.just(peer.getServiceId());
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        String jwtKey = java.util.UUID.randomUUID().toString();
        registry.add("mall.jwt.secret", () -> jwtKey);
        registry.add("mall.gateway.seckill.isolate-query-discovery", () -> "true");
        registry.add("mall.gateway.seckill.empty-list-wait-ms", () -> "100");
        registry.add("spring.cloud.loadbalancer.clients.mall-seckill-query.health-check.interval", () -> "100ms");
        registry.add("spring.cloud.loadbalancer.clients.mall-seckill-query.health-check.refetch-instances-interval", () -> "200ms");
        registry.add("spring.cloud.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.config.enabled", () -> "false");
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("spring.data.redis.password", () -> "");
    }

    @Autowired
    private ApplicationContext context;

    @Autowired
    private AuthGlobalFilter authGlobalFilter;

    @Autowired
    private TraceIdGlobalFilter traceIdGlobalFilter;

    @Autowired
    private GatewayFallbackController gatewayFallbackController;

    @Autowired
    private KeyResolver userKeyResolver;

    @Test
    void unavailableResultIsAttributedToTheActualReadBreaker(@LocalServerPort int port) {
        var factory = context.getBean(ReactiveResilience4JCircuitBreakerFactory.class);
        var breaker = factory.getCircuitBreakerRegistry().circuitBreaker("seckillReadCb");
        var count = context.getBean(MeterRegistry.class).get("mall.gateway.result.unavailable")
                .tag("reason", "breaker_open").counter();
        double start = count.count();
        var key = context.getEnvironment().getRequiredProperty("mall.jwt.secret");
        String bearer = Jwts.builder().id(UUID.randomUUID().toString()).claim("userId", 42L)
                .expiration(Date.from(Instant.now().plusSeconds(60)))
                .signWith(Keys.hmacShaKeyFor(key.getBytes(StandardCharsets.UTF_8))).compact();
        breaker.transitionToForcedOpenState();
        try {
            WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build()
                    .get().uri("/api/seckill/result?activityId=2&orderId=3")
                    .headers(headers -> headers.setBearerAuth(bearer)).exchange().expectStatus().isEqualTo(503)
                    .expectBody().jsonPath("$.service").isEqualTo("seckill");
            assertEquals(start + 1, count.count());
        } finally {
            breaker.reset();
        }
    }

    @Test
    void queryRecoversAfterDiscoveryAndStillOpensForRealBackendFailures(
            @LocalServerPort int port, @Autowired QueryDiscovery discovery) {
        var registry = context.getBean(ReactiveResilience4JCircuitBreakerFactory.class).getCircuitBreakerRegistry();
        var read = registry.circuitBreaker("seckillReadCb");
        var write = registry.circuitBreaker("seckillBuyCb");
        var misses = context.getBean(MeterRegistry.class).get("mall.gateway.result.unavailable")
                .tag("reason", "no_instance").counter();
        double before = misses.count();
        var metrics = context.getBean(MeterRegistry.class);
        var key = context.getEnvironment().getRequiredProperty("mall.jwt.secret");
        String jwt = Jwts.builder().id(UUID.randomUUID().toString()).claim("userId", 42L)
                .expiration(Date.from(Instant.now().plusSeconds(120)))
                .signWith(Keys.hmacShaKeyFor(key.getBytes(StandardCharsets.UTF_8))).compact();
        var client = WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port)
                .defaultHeaders(headers -> headers.setBearerAuth(jwt)).build();
        String path = "/api/seckill/result?activityId=2&orderId=3";
        read.reset();
        try {
            for (int i = 0; i < 12; i++) {
                client.get().uri(path).exchange().expectStatus().isEqualTo(503);
            }
            assertEquals(before + 12, misses.count());
            assertEquals(1.0, metrics.get("mall.gateway.discovery.isolation")
                    .tag("client", "mall-seckill-query").gauge().value());
            assertEquals(12.0, metrics.get("mall.gateway.discovery.selection")
                    .tags("client", "mall-seckill-query", "outcome", "isolated").counter().count());
            assertEquals(0, discovery.calls.get());
            assertEquals(CircuitBreaker.State.CLOSED, read.getState());
            assertEquals(0, read.getMetrics().getNumberOfBufferedCalls());
            discovery.ready = true;
            await().pollInterval(Duration.ofMillis(150)).atMost(Duration.ofSeconds(6)).untilAsserted(() ->
                    client.get().uri(path).exchange().expectStatus().isOk().expectBody().jsonPath("$.data.orderId").isEqualTo("3"));
            assertEquals(1, discovery.calls.get());
            assertEquals(1, read.getMetrics().getNumberOfSuccessfulCalls());
            discovery.status = 503;
            for (int i = 0; i < 15 && read.getState() == CircuitBreaker.State.CLOSED; i++) {
                client.get().uri(path).exchange().expectStatus().isEqualTo(503);
            }
            assertEquals(CircuitBreaker.State.OPEN, read.getState());
            int calls = discovery.calls.get();
            assertEquals(10, calls);
            client.get().uri(path).exchange().expectStatus().isEqualTo(503);
            assertEquals(calls, discovery.calls.get());
            assertEquals(CircuitBreaker.State.CLOSED, write.getState());
        } finally {
            discovery.ready = false;
            discovery.status = 200;
            read.reset();
        }
    }

    @Test
    void gatewayContext_shouldLoadSecurityFilterAndRateLimiterResolver() {
        assertNotNull(context);
        assertNotNull(authGlobalFilter);
        assertNotNull(traceIdGlobalFilter);
        assertNotNull(gatewayFallbackController);
        assertNotNull(userKeyResolver);
    }
}
