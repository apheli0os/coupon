package com.mall.common.trace;

import com.mall.common.constants.CommonConstant;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.common.export.RetryPolicy;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanLimits;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import io.opentelemetry.sdk.trace.samplers.SamplingResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "mall.tracing.enabled", havingValue = "true")
public final class LocalTracing implements AutoCloseable {
    private static final String TOPIC = CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER;
    private static final int MAX_LINKS = 500;
    private final SdkTracerProvider provider;
    private final Tracer tracer;

    @Autowired
    public LocalTracing(@Value("${spring.application.name}") String service,
                        @Value("${mall.tracing.probability:0.01}") double probability, MeterRegistry registry) {
        this(service, probability, new TraceExportMetrics(OtlpHttpSpanExporter.builder()
                .setEndpoint("http://127.0.0.1:4318/v1/traces")
                .setTimeout(Duration.ofMillis(500))
                .setRetryPolicy(RetryPolicy.builder().setMaxAttempts(2).build())
                .build(), registry, probability));
    }

    public LocalTracing(String service, double probability, SpanExporter exporter) {
        if (!Double.isFinite(probability) || probability < 0 || probability > 1) {
            throw new IllegalArgumentException("Invalid mall.tracing.probability");
        }
        var sampler = Sampler.parentBased(Sampler.traceIdRatioBased(probability));
        var processor = BatchSpanProcessor.builder(exporter)
                .setScheduleDelay(Duration.ofSeconds(2)).setMaxQueueSize(256).setMaxExportBatchSize(64)
                .setExporterTimeout(Duration.ofSeconds(2)).build();
        provider = SdkTracerProvider.builder()
                .setResource(Resource.create(Attributes.of(AttributeKey.stringKey("service.name"), service)))
                .setSampler(new LinkedBatchSampler(sampler))
                .setSpanLimits(SpanLimits.builder().setMaxNumberOfLinks(MAX_LINKS).build())
                .addSpanProcessor(processor).build();
        tracer = provider.get("mall.delivery");
    }

    TraceOperation http(String name, SpanKind kind, Context parent) {
        return TraceOperation.open(tracer.spanBuilder(name).setSpanKind(kind).setParent(parent));
    }

    public TraceOperation send() {
        try {
            return TraceOperation.open(tracer.spanBuilder("send " + TOPIC).setSpanKind(SpanKind.PRODUCER)
                    .setAttribute("messaging.system", "kafka").setAttribute("messaging.destination.name", TOPIC), true);
        } catch (RuntimeException unavailable) {
            return TraceOperation.DISABLED;
        }
    }

    public TraceOperation process(List<? extends ConsumerRecord<?, ?>> records) {
        try {
            var builder = tracer.spanBuilder("process " + TOPIC).setSpanKind(SpanKind.CONSUMER).setNoParent()
                    .setAttribute("messaging.system", "kafka").setAttribute("messaging.destination.name", TOPIC)
                    .setAttribute("messaging.batch.message_count", records.size());
            int sampled = 0;
            for (var record : records) {
                if (record == null || !TOPIC.equals(record.topic())) {
                    continue;
                }
                var source = TraceParent.source(record.headers());
                if (source.isValid() && source.isSampled()) {
                    if (++sampled <= MAX_LINKS) {
                        builder.addLink(source);
                    }
                }
            }
            if (sampled == 0) {
                return TraceOperation.DISABLED;
            }
            return TraceOperation.open(builder.setAttribute("mall.sampled_sources", sampled));
        } catch (RuntimeException unavailable) {
            return TraceOperation.DISABLED;
        }
    }

    @Override
    public void close() {
        provider.shutdown().join(3, TimeUnit.SECONDS);
    }

    private record LinkedBatchSampler(Sampler delegate) implements Sampler {
        @Override
        public SamplingResult shouldSample(Context parent, String traceId, String name, SpanKind kind,
                                           Attributes attributes, List<LinkData> links) {
            if (kind == SpanKind.CONSUMER && links.stream().anyMatch(link -> link.getSpanContext().isSampled())) {
                return SamplingResult.recordAndSample();
            }
            return delegate.shouldSample(parent, traceId, name, kind, attributes, links);
        }

        @Override
        public String getDescription() {
            return "LinkedBatchSampler(" + delegate.getDescription() + ")";
        }
    }
}
