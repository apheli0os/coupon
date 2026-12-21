package com.mall.common.trace;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.CommonConstant;
import com.sun.net.httpserver.HttpServer;
import feign.Feign;
import feign.RequestLine;
import feign.Response;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LocalTracingTest {
    private static final String TOPIC = CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER;
    private static final String PARENT = "00-123456789abcdef0123456789abcdef0-123456789abcdef0-01";
    private final RecordingExporter exporter = new RecordingExporter();
    private final InternalServiceKey key = new InternalServiceKey("unit-only-key", new MockEnvironment());

    interface Downstream {
        @RequestLine("POST /api/coupon/internal/lock?order=private-order")
        void lock();
    }

    @Test
    void sampledFeignExchangeFormsOneTreeAndDoesNotExportRequestData() throws Exception {
        try (var tracing = new LocalTracing("unit", 1, exporter)) {
            var downstream = new LocalHttpTracingFilter(tracing, key);
            var client = Feign.builder().addCapability(new InternalFeignTracingCapability(tracing))
                    .client((request, options) -> {
                        var server = new MockHttpServletRequest("POST", "/api/coupon/internal/lock");
                        server.addHeader(CommonConstant.INTERNAL_AUTH_HEADER, key.value());
                        server.addHeader(TraceParent.HEADER, request.headers().get(TraceParent.HEADER).iterator().next());
                        try {
                            downstream.doFilter(server, new MockHttpServletResponse(), (req, res) -> { });
                        } catch (jakarta.servlet.ServletException failure) {
                            throw new IOException(failure);
                        }
                        return Response.builder().request(request).status(204).headers(Map.of()).build();
                    }).target(new feign.Target.HardCodedTarget<>(Downstream.class, "mall-coupon-service", "http://unit.invalid"));
            var inbound = new LocalHttpTracingFilter(tracing, key);
            inbound.doFilter(new MockHttpServletRequest("POST", "/api/order/private-buyer"),
                    new MockHttpServletResponse(), (req, res) -> client.lock());
        }
        assertThat(exporter.spans).extracting(SpanData::getKind).containsExactly(SpanKind.SERVER, SpanKind.CLIENT, SpanKind.SERVER);
        var downstream = exporter.spans.get(0);
        var client = exporter.spans.get(1);
        var inbound = exporter.spans.get(2);
        assertThat(downstream.getParentSpanId()).isEqualTo(client.getSpanId());
        assertThat(client.getParentSpanId()).isEqualTo(inbound.getSpanId());
        assertThat(downstream.getTraceId()).isEqualTo(inbound.getTraceId());
        assertThat(client.getName()).isEqualTo("mall-coupon-service lock");
        assertThat(exporter.spans.toString()).doesNotContain("unit.invalid", "private-order", "private-buyer", key.value());
    }

    @Test
    void exporterPostsProtobufToALoopbackReceiverWithoutKeysOrMessageBody() throws IOException {
        var receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var payload = new AtomicReference<String>();
        var contentType = new AtomicReference<String>();
        var registry = new SimpleMeterRegistry();
        receiver.createContext("/v1/traces", exchange -> {
            try (exchange) {
                contentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
                payload.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.ISO_8859_1));
                exchange.getResponseHeaders().set("Content-Type", "application/x-protobuf");
                exchange.sendResponseHeaders(200, -1);
            }
        });
        receiver.start();
        try {
            var sink = OtlpHttpSpanExporter.builder().setTimeout(Duration.ofSeconds(2))
                    .setEndpoint("http://127.0.0.1:" + receiver.getAddress().getPort() + "/v1/traces").build();
            try (var tracing = new LocalTracing("unit", 1, new TraceExportMetrics(sink, registry, 1))) {
                var source = send(tracing);
                try (var operation = tracing.process(List.of(source))) {
                    operation.completed();
                }
            }
        } finally {
            receiver.stop(0);
        }
        assertThat(registry.get("mall.tracing.exported").counter().count()).isEqualTo(2);
        assertThat(registry.get("mall.tracing.failed").counter().count()).isZero();
        assertThat(contentType.get()).isEqualTo("application/x-protobuf");
        assertThat(payload.get()).contains("send " + TOPIC, "process " + TOPIC)
                .doesNotContain("private-body", "private-key", "log-only");
    }

    @Test
    void noProviderOrTransportByDefaultAndInvalidProbabilityFailsAtStartup() {
        var runner = new ApplicationContextRunner().withUserConfiguration(LocalTracing.class,
                LocalHttpTracingFilter.class, InternalFeignTracingCapability.class);
        runner.run(context -> assertThat(context).doesNotHaveBean(LocalTracing.class)
                .doesNotHaveBean(LocalHttpTracingFilter.class).doesNotHaveBean(InternalFeignTracingCapability.class));
        assertThrows(IllegalArgumentException.class, () -> new LocalTracing("unit", Double.NaN, exporter));
        assertThrows(IllegalArgumentException.class, () -> new LocalTracing("unit", -0.01, exporter));
        assertThrows(IllegalArgumentException.class, () -> new LocalTracing("unit", 1.1, exporter));
    }

    @Test
    void onlyTrustedUnambiguousParentCanOverrideZeroSampling() throws Exception {
        try (var tracing = new LocalTracing("unit", 0, exporter)) {
            var server = new LocalHttpTracingFilter(tracing, key);
            for (String input : List.of("public", "wrong-key", "duplicate", "malformed", "trusted")) {
                var request = new MockHttpServletRequest("POST", "/api/orders/internal/private-order");
                request.addHeader(TraceParent.HEADER, input.equals("malformed") ? "broken" : PARENT);
                request.addHeader("tracestate", "x=private");
                request.addHeader("baggage", "customer=private");
                if (!input.equals("public")) {
                    request.addHeader(CommonConstant.INTERNAL_AUTH_HEADER, input.equals("wrong-key") ? "invalid" : key.value());
                }
                if (input.equals("duplicate")) {
                    request.addHeader(TraceParent.HEADER, PARENT);
                }
                server.doFilter(request, new MockHttpServletResponse(), (req, res) -> {
                    var current = Span.current().getSpanContext();
                    assertThat(current.isSampled()).isEqualTo(input.equals("trusted"));
                    assertThat(current.getTraceState().isEmpty()).isTrue();
                });
                assertThat(Span.current().getSpanContext().isValid()).isFalse();
            }
            var record = send(tracing);
            assertThat(record.headers().lastHeader(TraceParent.HEADER)).isNull();
        }
        assertThat(exporter.spans).singleElement().satisfies(span -> {
            assertThat(span.getParentSpanId()).isEqualTo("123456789abcdef0");
            assertThat(span.getKind()).isEqualTo(SpanKind.SERVER);
            assertThat(span.toString()).doesNotContain("unit-only-key", "private");
        });
    }

    @Test
    void failedExporterAndFailedRequestPreserveOriginalExceptionAndReleaseThread() {
        var sentinel = new IOException("private-business-failure");
        exporter.fail = true;
        var registry = new SimpleMeterRegistry();
        try (var tracing = new LocalTracing("unit", 1, new TraceExportMetrics(exporter, registry, 1))) {
            var server = new LocalHttpTracingFilter(tracing, key);
            var request = new MockHttpServletRequest("POST", "/api/order/private-user");
            var response = new MockHttpServletResponse();
            assertThat(assertThrows(IOException.class, () -> server.doFilter(request, response, (req, res) -> {
                throw sentinel;
            }))).isSameAs(sentinel);
            assertThat(Span.current().getSpanContext().isValid()).isFalse();
        }
        assertThat(exporter.sender.get()).isNotSameAs(Thread.currentThread());
        assertThat(registry.get("mall.tracing.failed").counter().count()).isOne();
        assertThat(registry.get("mall.tracing.exported").counter().count()).isZero();
        assertThat(exporter.spans).singleElement().satisfies(span -> {
            assertThat(span.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
            assertThat(span.getEvents()).isEmpty();
            assertThat(span.toString()).doesNotContain("private-business-failure", "private-user");
        });
    }

    @Test
    void twoIndependentSendsLinkOncePerRecordWithoutAdoptingFirstBuyerOrSamplingTwice() {
        ConsumerRecord<String, String> a;
        ConsumerRecord<String, String> b;
        try (var producer = new LocalTracing("publisher", 1, exporter)) {
            a = send(producer);
            b = send(producer);
        }
        var first = TraceParent.source(a.headers());
        var second = TraceParent.source(b.headers());
        assertThat(first.isSampled()).isTrue();
        assertThat(second.getTraceId()).isNotEqualTo(first.getTraceId());
        assertThat(TraceOperation.currentSendHeader()).isNull();
        var invalid = record("invalid");
        var duplicate = record(PARENT);
        duplicate.headers().add(TraceParent.HEADER, PARENT.getBytes(StandardCharsets.US_ASCII));
        try (var consumer = new LocalTracing("listener", 0, exporter)) {
            try (var operation = consumer.process(List.of(a, invalid, b, duplicate))) {
                assertThat(operation.context().isSampled()).isTrue();
                operation.completed();
            }
            try (var replay = consumer.process(List.of(b))) {
                assertThat(replay.context().isSampled()).isTrue();
            }
            assertThat(consumer.process(List.of(invalid, duplicate))).isSameAs(TraceOperation.DISABLED);
        }
        assertThat(Span.current().getSpanContext().isValid()).isFalse();
        assertThat(exporter.spans).extracting(SpanData::getKind)
                .containsExactly(SpanKind.PRODUCER, SpanKind.PRODUCER, SpanKind.CONSUMER, SpanKind.CONSUMER);
        var batch = exporter.spans.get(2);
        assertThat(batch.getParentSpanContext().isValid()).isFalse();
        assertThat(batch.getTraceId()).isNotIn(first.getTraceId(), second.getTraceId());
        assertThat(batch.getLinks()).extracting(link -> link.getSpanContext().getSpanId())
                .containsExactly(exporter.spans.get(0).getSpanId(), exporter.spans.get(1).getSpanId());
        assertThat(exporter.spans.get(3).getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(exporter.spans.get(3).getLinks()).extracting(link -> link.getSpanContext().getSpanId())
                .containsExactly(second.getSpanId());
        assertThat(exporter.spans.toString()).doesNotContain("private-key", "private-body", "log-only");
    }

    @Test
    void batchesHaveABoundedNumberOfLinksAndMissingOrUnsampledHeadersAreSkipped() {
        try (var tracing = new LocalTracing("unit", 1, exporter)) {
            var records = new ArrayList<ConsumerRecord<String, String>>();
            records.add(new ConsumerRecord<>(TOPIC, 0, 1, "k", "v"));
            records.add(record(PARENT.substring(0, 53) + "00"));
            assertThat(tracing.process(records)).isSameAs(TraceOperation.DISABLED);
            for (int i = 0; i < 503; i++) {
                records.add(record(PARENT));
            }
            try (var operation = tracing.process(records)) {
                operation.completed();
            }
        }
        assertThat(exporter.spans).singleElement().satisfies(span -> {
            assertThat(span.getLinks()).hasSize(500);
            assertThat(span.getAttributes().get(io.opentelemetry.api.common.AttributeKey.longKey("mall.sampled_sources"))).isEqualTo(503);
        });
    }

    private ConsumerRecord<String, String> record(String header) {
        var record = new ConsumerRecord<>(TOPIC, 0, 1, "private-key", "private-body");
        record.headers().add(TraceParent.HEADER, header.getBytes(StandardCharsets.US_ASCII));
        return record;
    }

    private ConsumerRecord<String, String> send(LocalTracing tracing) {
        var producer = new ProducerRecord<Object, Object>(TOPIC, "private-key", "private-body");
        producer.headers().add(CommonConstant.TRACE_ID_HEADER, "log-only".getBytes(StandardCharsets.UTF_8));
        var interceptor = new TraceKafkaProducerInterceptor();
        try (var operation = tracing.send()) {
            assertThat(interceptor.onSend(producer)).isSameAs(producer);
            interceptor.onSend(producer);
            var other = new ProducerRecord<Object, Object>("another-topic", "key", "value");
            assertThat(interceptor.onSend(other).headers().lastHeader(TraceParent.HEADER)).isNull();
            operation.completed();
        }
        var result = new ConsumerRecord<>(TOPIC, 0, 2, "private-key", "private-body");
        producer.headers().forEach(result.headers()::add);
        assertThat(result.headers().lastHeader(CommonConstant.TRACE_ID_HEADER).value()).isEqualTo("log-only".getBytes(StandardCharsets.UTF_8));
        return result;
    }

    private static final class RecordingExporter implements SpanExporter {
        private final List<SpanData> spans = new CopyOnWriteArrayList<>();
        private final AtomicReference<Thread> sender = new AtomicReference<>();
        private boolean fail;

        @Override
        public CompletableResultCode export(Collection<SpanData> batch) {
            sender.set(Thread.currentThread());
            spans.addAll(batch);
            return fail ? CompletableResultCode.ofFailure() : CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }
}
