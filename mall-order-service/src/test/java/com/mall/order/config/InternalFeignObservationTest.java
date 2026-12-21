package com.mall.order.config;

import com.mall.common.trace.InternalFeignObservationCapability;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.CommonConstant;
import com.mall.common.trace.InternalFeignTracingCapability;
import com.mall.common.trace.LocalHttpTracingFilter;
import com.mall.common.trace.LocalTracing;
import com.mall.common.trace.TraceIdFilter;
import io.opentelemetry.api.trace.Span;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.timelimiter.TimeLimiterRegistry;
import com.mall.order.feign.AdmissionFeignClient;
import feign.Client;
import feign.FeignException;
import feign.Request;
import feign.Response;
import feign.RetryableException;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.export.prometheus.PrometheusMetricsExportAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.observation.ObservationAutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.http.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.cloud.openfeign.FeignAutoConfiguration;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JAutoConfiguration;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InternalFeignObservationTest {
    @TestConfiguration(proxyBeanMethods = false)
    @EnableFeignClients(clients = AdmissionFeignClient.class)
    static class TestClients { }

    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicReference<Request> lastRequest = new AtomicReference<>();
    private final AtomicReference<Thread> executionThread = new AtomicReference<>();

    private ApplicationContextRunner application() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(FeignAutoConfiguration.class, MetricsAutoConfiguration.class,
                        ObservationAutoConfiguration.class, PrometheusMetricsExportAutoConfiguration.class,
                        JacksonAutoConfiguration.class, HttpMessageConvertersAutoConfiguration.class))
                .withUserConfiguration(TestClients.class, InternalFeignObservationCapability.class)
                .withPropertyValues("spring.cloud.openfeign.client.config.mall-seckill-service.url=http://unit.invalid",
                        "management.metrics.distribution.slo.mall.internal.http=20ms,50ms,100ms,250ms,500ms,1s,3s")
                .withBean(Client.class, () -> (request, options) -> {
                    executionThread.set(Thread.currentThread());
                    lastRequest.set(request);
                    int attempt = calls.incrementAndGet();
                    if (attempt == 4) {
                        throw new IOException("unavailable-private-value");
                    }
                    return Response.builder().request(request).status(attempt == 3 ? 503 : 200)
                            .headers(Map.of("Content-Type", List.of("application/json")))
                            .body("{\"code\":0,\"data\":true}", StandardCharsets.UTF_8).build();
                });
    }

    @Test
    void circuitBreakerWorkerForwardsTheServerTraceWithoutDuplicatingMicrometerSamples() {
        application().withConfiguration(AutoConfigurations.of(Resilience4JAutoConfiguration.class))
                .withBean(CircuitBreakerRegistry.class, CircuitBreakerRegistry::ofDefaults)
                .withBean(TimeLimiterRegistry.class, TimeLimiterRegistry::ofDefaults)
                .withUserConfiguration(LocalTracing.class, LocalHttpTracingFilter.class, InternalFeignTracingCapability.class,
                        InternalServiceKey.class, InternalFeignRequestInterceptor.class)
                .withPropertyValues("spring.cloud.openfeign.circuitbreaker.enabled=true", "spring.application.name=mall-order-service",
                        "mall.internal.key=fixture-only-key", "mall.tracing.enabled=true", "mall.tracing.probability=0")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    var client = context.getBean(AdmissionFeignClient.class);
                    var request = new MockHttpServletRequest("POST", "/api/orders/pay");
                    request.addHeader(CommonConstant.TRACE_ID_HEADER, "order-log-id");
                    var response = new MockHttpServletResponse();
                    var server = context.getBean(LocalHttpTracingFilter.class);
                    new TraceIdFilter().doFilter(request, response, (req, res) ->
                            server.doFilter(req, res, (in, out) -> {
                                var incoming = Span.current().getSpanContext();
                                assertThat(incoming.isValid()).isTrue();
                                RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(request));
                                try {
                                    assertThat(client.release(12, 21, "private-order").getData()).isTrue();
                                } finally {
                                    RequestContextHolder.resetRequestAttributes();
                                }
                                assertThat(executionThread.get()).isNotSameAs(Thread.currentThread());
                                var headers = lastRequest.get().headers();
                                assertThat(headers.get(CommonConstant.TRACE_ID_HEADER)).containsExactly("order-log-id");
                                assertThat(headers.get(CommonConstant.INTERNAL_AUTH_HEADER)).containsExactly("fixture-only-key");
                                assertThat(headers.get("traceparent")).singleElement().asString()
                                        .matches("00-" + incoming.getTraceId() + "-[0-9a-f]{16}-00")
                                        .doesNotContain(incoming.getSpanId());
                            }));
                    assertThat(Span.current().getSpanContext().isValid()).isFalse();
                    assertThat(calls.get()).isOne();
                    var metrics = context.getBean(PrometheusMeterRegistry.class);
                    assertThat(metrics.get("mall.internal.http").tag("operation", "release").timer().count()).isOne();
                    assertThat(metrics.scrape()).contains("mall_tracing_probability", "mall_tracing_exported_total", "mall_tracing_failed_total")
                            .doesNotContain("private-order", "order-log-id", "fixture-only-key");
                });
    }

    @Test
    void recordsOneSamplePerAttemptAndNeverExportsResolvedValues() {
        application().run(context -> {
            assertThat(context).hasNotFailed();
            var client = context.getBean(AdmissionFeignClient.class);
            var registry = context.getBean(PrometheusMeterRegistry.class);
            assertThat(client.release(87456219, 98513477, "order-secret-a").getData()).isTrue();
            assertThat(client.release(11122233, 22233344, "order-secret-b").getData()).isTrue();
            assertThrows(FeignException.ServiceUnavailable.class, () -> client.release(1, 2, "order-secret-c"));
            assertThrows(RetryableException.class, () -> client.release(1, 2, "order-secret-d"));
            assertThat(calls.get()).isEqualTo(4);
            for (String status : List.of("200", "503", "none")) {
                var timer = registry.get("mall.internal.http").tags("destination", "mall-seckill-service",
                        "operation", "release", "method", "POST", "status", status).timer();
                assertThat(timer.count()).isEqualTo("200".equals(status) ? 2 : 1);
            }
            assertThat(registry.scrape()).contains("mall_internal_http_seconds_count", "mall_internal_http_seconds_bucket")
                    .doesNotContain("order-secret", "87456219", "98513477", "unit.invalid", "unavailable-private-value");
        });
    }

    @Test
    void observationFailureCannotRepeatTransportOrMaskItsOutcome() throws IOException {
        var registry = mock(ObservationRegistry.class);
        when(registry.isNoop()).thenThrow(new IllegalStateException("observation unavailable"));
        var transport = mock(Client.class);
        var request = Request.create(Request.HttpMethod.GET, "http://unit.invalid", Map.of(), null, StandardCharsets.UTF_8, null);
        var options = new Request.Options();
        var response = Response.builder().request(request).status(200).build();
        var failure = new IOException("original");
        when(transport.execute(request, options)).thenReturn(response).thenThrow(failure);
        var observed = new InternalFeignObservationCapability(registry).enrich(transport);
        assertThat(observed.execute(request, options)).isSameAs(response);
        assertThat(assertThrows(IOException.class, () -> observed.execute(request, options))).isSameAs(failure);
        verify(transport, times(2)).execute(request, options);
    }

    @Test
    void brokenStopHandlerDoesNotHideOriginalClientError() throws IOException {
        var registry = ObservationRegistry.create();
        var handler = mock(io.micrometer.observation.ObservationHandler.class);
        when(handler.supportsContext(any())).thenReturn(true);
        doThrow(new IllegalStateException("stop failed")).when(handler).onStop(any());
        registry.observationConfig().observationHandler(handler);
        var request = Request.create(Request.HttpMethod.GET, "http://unit.invalid", Map.of(), null, StandardCharsets.UTF_8, null);
        var failure = new IOException("original");
        Client observed = new InternalFeignObservationCapability(registry).enrich((Client) (req, options) -> { throw failure; });
        assertThat(assertThrows(IOException.class, () -> observed.execute(request, new Request.Options()))).isSameAs(failure);
        verify(handler).onStop(any(Observation.Context.class));
    }

    @Test
    void standardFeignSwitchDisablesObservationWithoutDisablingTheClient() {
        application().withPropertyValues("spring.cloud.openfeign.micrometer.enabled=false").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(AdmissionFeignClient.class).release(1, 2, "abc").getData()).isTrue();
            assertThat(context.getBean(PrometheusMeterRegistry.class).find("mall.internal.http").meters()).isEmpty();
        });
    }
}
