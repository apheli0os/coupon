package com.mall.common.trace;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;

import java.util.Collection;

final class TraceExportMetrics implements SpanExporter {
    private final SpanExporter exporter;
    private final Counter exported;
    private final Counter failed;

    TraceExportMetrics(SpanExporter exporter, MeterRegistry registry, double probability) {
        this.exporter = exporter;
        Gauge.builder("mall.tracing.probability", () -> probability).register(registry);
        exported = registry.counter("mall.tracing.exported");
        failed = registry.counter("mall.tracing.failed");
    }

    @Override
    public CompletableResultCode export(Collection<SpanData> spans) {
        int size = spans.size();
        try {
            var result = exporter.export(spans);
            result.whenComplete(() -> (result.isSuccess() ? exported : failed).increment(size));
            return result;
        } catch (RuntimeException unavailable) {
            failed.increment(size);
            return CompletableResultCode.ofFailure();
        }
    }

    @Override
    public CompletableResultCode flush() {
        return exporter.flush();
    }

    @Override
    public CompletableResultCode shutdown() {
        return exporter.shutdown();
    }
}
