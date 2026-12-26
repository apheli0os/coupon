package com.mall.gateway;

import com.mall.gateway.controller.GatewayFallbackController;
import com.mall.gateway.filter.AuthGlobalFilter;
import com.mall.gateway.filter.TraceIdGlobalFilter;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.cloud.circuitbreaker.resilience4j.ReactiveResilience4JCircuitBreakerFactory;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@SpringBootTest(classes = GatewayApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Tag("container-integration")
class GatewayContextIT {

    private static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
                    .withExposedPorts(6379)
                    .withCommand("redis-server", "--save", "", "--appendonly", "no");

    static {
        REDIS.start();
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        String jwtKey = java.util.UUID.randomUUID().toString();
        registry.add("mall.jwt.secret", () -> jwtKey);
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
    void gatewayContext_shouldLoadSecurityFilterAndRateLimiterResolver() {
        assertNotNull(context);
        assertNotNull(authGlobalFilter);
        assertNotNull(traceIdGlobalFilter);
        assertNotNull(gatewayFallbackController);
        assertNotNull(userKeyResolver);
    }
}
