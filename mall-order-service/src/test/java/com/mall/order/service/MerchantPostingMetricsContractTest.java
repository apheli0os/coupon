package com.mall.order.service;

import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.consumer.PaymentCapturedConsumer;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.env.MockEnvironment;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MerchantPostingMetricsContractTest {
    private static final List<String> DISPATCH_PHASES = List.of("queue", "send_call", "send_to_ack");
    private static final List<String> DISPATCH_OUTCOMES = List.of("acknowledged", "failed", "deferred");
    private static final List<Double> EXPECTED_BUCKETS_MS = List.of(1.0, 5.0, 20.0, 50.0, 100.0, 250.0, 500.0, 1000.0);
    private static final Set<String> ALLOWED_DISPATCH_LABELS = Set.of("result", "phase", "le");
    private static final Pattern SAMPLE_LINE = Pattern.compile("^([a-zA-Z0-9_:]+)(?:\\{([^}]*)\\})?\\s+(\\S+)");
    private static final Pattern LABEL_PAIR = Pattern.compile("(\\w+)=\"([^\"]*)\"");

    private PrometheusMeterRegistry prometheus;

    @BeforeEach
    void setUp() {
        prometheus = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    }

    @AfterEach
    void tearDown() {
        prometheus.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void prometheusExportsDispatchDurationBucketsNegativeLingerAndBoundedLabels() {
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        String sensitiveOrderId = "ORD-SECRET-DISPATCH-999";
        var task = new Delivery(42L, sensitiveOrderId);
        var message = new PaymentCapturedMessage(42L, sensitiveOrderId);
        when(kafka.send(PaymentCapturedMessage.TOPIC, sensitiveOrderId, message))
                .thenReturn(CompletableFuture.completedFuture(null));

        var publisher = new PaymentCapturePublisher(kafka, prometheus, -1);
        try {
            publisher.publish(task);
            verify(kafka, timeout(2000)).send(PaymentCapturedMessage.TOPIC, sensitiveOrderId, message);
            awaitAcknowledgedCount();
        } finally {
            publisher.stop();
        }

        String scrape = prometheus.scrape();
        assertFalse(scrape.contains(sensitiveOrderId));
        assertSingleMetricValue(scrape, "mall_order_payment_dispatch_linger_ms", -1.0);
        assertSingleMetricPresent(scrape, "mall_order_payment_dispatch_queued");

        for (String outcome : DISPATCH_OUTCOMES) {
            assertTrue(hasMetricWithLabel(scrape, "mall_order_payment_dispatch_total", "result", outcome),
                    "Missing dispatch outcome counter: " + outcome);
        }

        for (String phase : DISPATCH_PHASES) {
            assertTrue(hasMetricWithLabel(scrape, "mall_order_payment_dispatch_duration_seconds_count", "phase", phase),
                    "Missing duration count for phase: " + phase);
            assertTrue(hasMetricWithLabel(scrape, "mall_order_payment_dispatch_duration_seconds_sum", "phase", phase),
                    "Missing duration sum for phase: " + phase);
            List<String> buckets = bucketBoundariesForPhase(scrape, phase);
            assertTrue(buckets.contains("+Inf"), "Missing +Inf bucket for phase: " + phase);
            for (double expectedMs : EXPECTED_BUCKETS_MS) {
                assertTrue(containsBucketMs(buckets, expectedMs),
                        "Missing " + expectedMs + "ms bucket for phase: " + phase + " actual=" + buckets);
            }
        }

        assertOnlyAllowedLabels(scrape, "mall_order_payment_dispatch_", ALLOWED_DISPATCH_LABELS);
    }

    @Test
    void prometheusExportsMerchantBatchLimitAndCountersWithoutOrderLabels() {
        var tx = mock(LocalPaymentTransactions.class);
        when(tx.postCapturedBatch(anyList())).thenReturn(1);
        var consumer = new PaymentCapturedConsumer(tx, new MockEnvironment(), prometheus, 12);
        String sensitiveOrderId = "ORD-SECRET-CONSUMER-888";
        var record = new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 1L,
                sensitiveOrderId, new PaymentCapturedMessage(77L, sensitiveOrderId));

        consumer.consume(List.of(record));

        String scrape = prometheus.scrape();
        assertFalse(scrape.contains(sensitiveOrderId));
        assertSingleMetricValue(scrape, "mall_order_payment_merchant_batch_limit", 12.0);
        assertSingleMetricValue(scrape, "mall_order_payment_merchant_posted_total", 1.0);
        assertSingleMetricValue(scrape, "mall_order_payment_merchant_invalid_total", 0.0);
        assertSingleMetricValue(scrape, "mall_order_payment_merchant_split_total", 0.0);
        assertSingleMetricValue(scrape, "mall_order_payment_merchant_failed_total", 0.0);
    }

    @Test
    void consumerMetricFailureDoesNotTriggerBusinessRetry() {
        var tx = mock(LocalPaymentTransactions.class);
        when(tx.postCapturedBatch(anyList())).thenReturn(1);
        var registry = new SimpleMeterRegistry();
        var failingTimer = mock(Timer.class);
        doThrow(new IllegalStateException("meter failure"))
                .when(failingTimer).record(anyLong(), any(TimeUnit.class));
        var spyRegistry = spy(registry);
        doReturn(failingTimer).when(spyRegistry).timer("mall.order.payment.merchant.transaction");

        var consumer = new PaymentCapturedConsumer(tx, new MockEnvironment(), spyRegistry, 4);
        var record = new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 1L,
                "ord-1", new PaymentCapturedMessage(10L, "ord-1"));

        consumer.consume(List.of(record));

        verify(tx, times(1)).postCapturedBatch(List.of(new Delivery(10L, "ord-1")));
        assertEquals(4.0, spyRegistry.get("mall.order.payment.merchant.batch.limit").gauge().value());
    }

    private void awaitAcknowledgedCount() {
        long deadline = System.currentTimeMillis() + 2000L;
        while (System.currentTimeMillis() < deadline) {
            Timer ackTimer = prometheus.find("mall.order.payment.dispatch.duration")
                    .tag("phase", "send_to_ack")
                    .timer();
            if (ackTimer != null && ackTimer.count() >= 1L) {
                return;
            }
            try {
                Thread.sleep(10L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private static void assertSingleMetricValue(String scrape, String metricName, double expected) {
        List<Sample> samples = samplesFor(scrape, metricName);
        assertEquals(1, samples.size(), "Expected single sample for " + metricName + " but found " + samples.size());
        assertTrue(samples.get(0).labels().isEmpty(), "Expected no labels for " + metricName);
        assertEquals(expected, Double.parseDouble(samples.get(0).value()), 1e-9,
                "Unexpected value for " + metricName);
    }

    private static void assertSingleMetricPresent(String scrape, String metricName) {
        List<Sample> samples = samplesFor(scrape, metricName);
        assertEquals(1, samples.size(), "Expected single sample for " + metricName + " but found " + samples.size());
        assertTrue(samples.get(0).labels().isEmpty(), "Expected no labels for " + metricName);
        assertNotNull(Double.valueOf(samples.get(0).value()));
    }

    private static boolean hasMetricWithLabel(String scrape, String metricName, String key, String value) {
        for (Sample sample : samplesFor(scrape, metricName)) {
            if (value.equals(sample.labels().get(key))) {
                return true;
            }
        }
        return false;
    }

    private static List<String> bucketBoundariesForPhase(String scrape, String phase) {
        List<String> boundaries = new ArrayList<>();
        for (Sample sample : samplesFor(scrape, "mall_order_payment_dispatch_duration_seconds_bucket")) {
            if (phase.equals(sample.labels().get("phase")) && sample.labels().containsKey("le")) {
                boundaries.add(sample.labels().get("le"));
            }
        }
        return boundaries;
    }

    private static boolean containsBucketMs(List<String> boundaries, double expectedMs) {
        for (String raw : boundaries) {
            if ("+Inf".equals(raw)) {
                continue;
            }
            double seconds = Double.parseDouble(raw);
            if (Math.abs(seconds * 1000.0 - expectedMs) < 1e-6) {
                return true;
            }
        }
        return false;
    }

    private static void assertOnlyAllowedLabels(String scrape, String metricPrefix, Set<String> allowed) {
        for (String line : scrape.split("\\R")) {
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            Matcher matcher = SAMPLE_LINE.matcher(line);
            if (!matcher.find() || !matcher.group(1).startsWith(metricPrefix)) {
                continue;
            }
            Map<String, String> labels = parseLabels(matcher.group(2));
            for (String key : labels.keySet()) {
                assertTrue(allowed.contains(key),
                        "Unexpected label '" + key + "' on metric " + matcher.group(1));
            }
        }
    }

    private static List<Sample> samplesFor(String scrape, String metricName) {
        List<Sample> result = new ArrayList<>();
        for (String line : scrape.split("\\R")) {
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            Matcher matcher = SAMPLE_LINE.matcher(line);
            if (!matcher.find() || !metricName.equals(matcher.group(1))) {
                continue;
            }
            result.add(new Sample(matcher.group(1), parseLabels(matcher.group(2)), matcher.group(3)));
        }
        return result;
    }

    private static Map<String, String> parseLabels(String raw) {
        Map<String, String> labels = new LinkedHashMap<>();
        if (raw == null || raw.isEmpty()) {
            return labels;
        }
        Matcher matcher = LABEL_PAIR.matcher(raw);
        while (matcher.find()) {
            labels.put(matcher.group(1), matcher.group(2));
        }
        return labels;
    }

    private record Sample(String name, Map<String, String> labels, String value) {
    }
}
