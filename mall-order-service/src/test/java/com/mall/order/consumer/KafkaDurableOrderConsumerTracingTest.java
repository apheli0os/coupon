package com.mall.order.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.trace.LocalTracing;
import com.mall.order.service.KafkaDurableOrderService;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.BatchListenerFailedException;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaDurableOrderConsumerTracingTest {
    @Test
    void failedBatchStopsAtUnconfirmedRecordAndSingleRetryUsesAFreshScope() {
        var service = mock(KafkaDurableOrderService.class);
        var listener = new KafkaDurableOrderConsumer(service);
        var a = record(10);
        var b = record(11);
        var c = record(12);
        var failure = new IllegalStateException("commit unknown");
        when(service.consume(eq(b.value()), eq(2), eq(11L), any())).thenAnswer(call -> {
            assertThat(Span.current().getSpanContext().isSampled()).isTrue();
            throw failure;
        }).thenAnswer(call -> {
            assertThat(Span.current().getSpanContext().isSampled()).isTrue();
            return KafkaDurableOrderService.Outcome.CREATED;
        });
        try (var tracing = new LocalTracing("listener", 0, SpanExporter.composite())) {
            listener.setTracing(tracing);
            var error = assertThrows(BatchListenerFailedException.class, () -> listener.onDurableBatch(List.of(a, b, c)));
            assertThat(error.getIndex()).isOne();
            assertThat(error.getCause()).isSameAs(failure);
            assertThat(Span.current().getSpanContext().isValid()).isFalse();
            verify(service, never()).consume(eq(c.value()), eq(2), eq(12L), any());
            listener.onDurableOrder(b);
            assertThat(Span.current().getSpanContext().isValid()).isFalse();
        }
    }

    private ConsumerRecord<String, SeckillOrderMessage> record(long offset) {
        var record = new ConsumerRecord<>(CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER, 2, offset, "42", new SeckillOrderMessage());
        var header = "00-123456789abcdef0123456789abcdef0-123456789abcdef0-01";
        record.headers().add("traceparent", header.getBytes(StandardCharsets.US_ASCII));
        return record;
    }
}
