package com.mall.seckill.service;

import com.mall.seckill.service.KafkaDurableMetrics.AdmissionFlow;
import com.mall.seckill.service.KafkaDurableMetrics.AdmissionStage;
import com.mall.seckill.service.KafkaDurableMetrics.StageOutcome;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.prometheus.client.exporter.common.TextFormat;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaDurableMetricsTest {

    @Test
    void exposesConflictAndDivergedAckCounters() {
        var registry = new SimpleMeterRegistry();
        var metrics = new KafkaDurableMetrics(registry);
        for (String outcome : List.of("conflict_quarantined", "redis_mark_acked_diverged")) {
            metrics.record(outcome);
            assertEquals(1.0, registry.get("mall.seckill.kafka_durable.operations").tag("outcome", outcome).counter().count());
        }
    }

    @Test
    void preRegistersFiniteStageTagSetAndExportsPrometheusBuckets() {
        var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        var metrics = new KafkaDurableMetrics(registry);
        int initialMeters = registry.getMeters().size();

        metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.FENCE_PRE_LOCK_WAIT,
                StageOutcome.SHARED, TimeUnit.MILLISECONDS.toNanos(12));
        metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.FENCE_PRE_SYNC,
                StageOutcome.SYNC, TimeUnit.MILLISECONDS.toNanos(80));
        metrics.recordStageNanos(AdmissionFlow.LOOKUP, AdmissionStage.LOOKUP_ORDER_RPC,
                StageOutcome.OK, TimeUnit.MILLISECONDS.toNanos(4));
        metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.REDIS_RUN_ID,
                StageOutcome.SHARED, TimeUnit.MILLISECONDS.toNanos(1));
        metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.REDIS_RUN_ID,
                StageOutcome.OK, -5L);

        assertEquals(initialMeters, registry.getMeters().size());
        Set<String> allowedKeys = Set.of("flow", "stage", "outcome");
        for (Meter meter : registry.find(KafkaDurableMetrics.ADMISSION_STAGE_METER).meters()) {
            for (var tag : meter.getId().getTags()) {
                assertTrue(allowedKeys.contains(tag.getKey()));
            }
        }

        String scraped = registry.scrape(TextFormat.CONTENT_TYPE_004, Set.of(
                "mall_seckill_kafka_durable_admission_stage_seconds_count",
                "mall_seckill_kafka_durable_admission_stage_seconds_sum",
                "mall_seckill_kafka_durable_admission_stage_seconds_bucket"));
        assertTrue(scraped.contains(
                "mall_seckill_kafka_durable_admission_stage_seconds_count{flow=\"purchase\",outcome=\"sync\",stage=\"fence_pre_sync\",} 1.0"));
        assertTrue(scraped.contains(
                "mall_seckill_kafka_durable_admission_stage_seconds_bucket{flow=\"purchase\",outcome=\"sync\",stage=\"fence_pre_sync\",le=\"0.05\",} 0.0"));
        assertTrue(scraped.contains(
                "mall_seckill_kafka_durable_admission_stage_seconds_bucket{flow=\"purchase\",outcome=\"sync\",stage=\"fence_pre_sync\",le=\"0.1\",} 1.0"));
        assertTrue(scraped.contains(
                "mall_seckill_kafka_durable_admission_stage_seconds_bucket{flow=\"purchase\",outcome=\"sync\",stage=\"fence_pre_sync\",le=\"+Inf\",} 1.0"));
        assertTrue(scraped.contains(
                "mall_seckill_kafka_durable_admission_stage_seconds_count{flow=\"lookup\",outcome=\"ok\",stage=\"lookup_order_rpc\",} 1.0"));
        assertFalse(scraped.contains("mall_seckill_kafka_durable_admission_stage_seconds_max"));
        assertFalse(scraped.contains("activityId"));
        assertFalse(scraped.contains("orderId"));
        assertFalse(scraped.contains("userId"));
        assertTrue(scraped.contains(
                "mall_seckill_kafka_durable_admission_stage_seconds_count{flow=\"purchase\",outcome=\"not_found\",stage=\"fence_arbitrate_decide\",} 0.0"));
        registry.close();
    }

    @Test
    void stageMetricRecordingFailureNeverThrowsToCaller() {
        var registry = new SimpleMeterRegistry() {
            @Override
            protected io.micrometer.core.instrument.Timer newTimer(
                    Meter.Id id,
                    io.micrometer.core.instrument.distribution.DistributionStatisticConfig config,
                    io.micrometer.core.instrument.distribution.pause.PauseDetector pauseDetector) {
                io.micrometer.core.instrument.Timer delegate = super.newTimer(id, config, pauseDetector);
                if (KafkaDurableMetrics.ADMISSION_STAGE_METER.equals(id.getName())) {
                    return new io.micrometer.core.instrument.Timer() {
                        @Override
                        public void record(long amount, TimeUnit unit) {
                            throw new IllegalStateException("registry broken");
                        }

                        @Override
                        public <T> T record(java.util.function.Supplier<T> f) {
                            return delegate.record(f);
                        }

                        @Override
                        public <T> T recordCallable(java.util.concurrent.Callable<T> f) throws Exception {
                            return delegate.recordCallable(f);
                        }

                        @Override
                        public void record(Runnable f) {
                            delegate.record(f);
                        }

                        @Override
                        public long count() {
                            return delegate.count();
                        }

                        @Override
                        public double totalTime(TimeUnit unit) {
                            return delegate.totalTime(unit);
                        }

                        @Override
                        public double max(TimeUnit unit) {
                            return delegate.max(unit);
                        }

                        @Override
                        public TimeUnit baseTimeUnit() {
                            return delegate.baseTimeUnit();
                        }

                        @Override
                        public io.micrometer.core.instrument.distribution.HistogramSnapshot takeSnapshot() {
                            return delegate.takeSnapshot();
                        }

                        @Override
                        public Meter.Id getId() {
                            return delegate.getId();
                        }
                    };
                }
                return delegate;
            }
        };
        var metrics = new KafkaDurableMetrics(registry);
        metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.REDIS_RESERVE, StageOutcome.OK, 100L);
        registry.close();
    }
}
