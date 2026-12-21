package com.mall.seckill.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
public final class KafkaDurableMetrics {

    public static final String ADMISSION_STAGE_METER = "mall.seckill.kafka_durable.admission.stage";

    private static final Duration[] STAGE_SLO_BUCKETS = new Duration[] {
            Duration.ofMillis(5),
            Duration.ofMillis(20),
            Duration.ofMillis(50),
            Duration.ofMillis(100),
            Duration.ofMillis(500)
    };

    public enum AdmissionFlow {
        PURCHASE("purchase"),
        LOOKUP("lookup"),
        RECOVERY("recovery");

        private final String tag;

        AdmissionFlow(String tag) {
            this.tag = tag;
        }

        public String tag() {
            return tag;
        }
    }

    public enum AdmissionStage {
        REDIS_RUN_ID("redis_run_id"),
        FENCE_PRE_LOCK_WAIT("fence_pre_lock_wait"),
        FENCE_PRE_SYNC("fence_pre_sync"),
        MIN_SEQ_SEED_RPC("min_seq_seed_rpc"),
        REDIS_RESERVE("redis_reserve"),
        REDIS_SIGNED_PAYLOAD("redis_signed_payload"),
        KAFKA_PRODUCE("kafka_produce"),
        FENCE_ARBITRATE_LOCK_WAIT("fence_arbitrate_lock_wait"),
        FENCE_ARBITRATE_SYNC("fence_arbitrate_sync"),
        FENCE_ARBITRATE_DECIDE("fence_arbitrate_decide"),
        REDIS_MARK_ACKED("redis_mark_acked"),
        LOOKUP_REDIS("lookup_redis"),
        LOOKUP_ORDER_RPC("lookup_order_rpc");

        private final String tag;

        AdmissionStage(String tag) {
            this.tag = tag;
        }

        public String tag() {
            return tag;
        }
    }

    public enum StageOutcome {
        OK("ok"),
        SYNC("sync"),
        SHARED("shared"),
        NOT_FOUND("not_found"),
        CONFLICT("conflict"),
        ERROR("error");

        private final String tag;

        StageOutcome(String tag) {
            this.tag = tag;
        }

        public String tag() {
            return tag;
        }
    }

    private record StageKey(AdmissionFlow flow, AdmissionStage stage, StageOutcome outcome) {
    }

    private final Map<String, Counter> outcomes = new HashMap<>();
    private final Map<StageKey, Timer> stageTimers = new HashMap<>();
    private final Timer ackLatency;

    public KafkaDurableMetrics(MeterRegistry registry) {
        for (String outcome : List.of(
                "accepted", "replay_acked", "replay_pending", "pending_unknown",
                "protection_blocked", "paused_blocked", "fence_mismatch", "sold_out", "duplicate",
                "recovered_ack", "recovery_failed", "released", "cancelled_replay", "returned_after_close", "release_unconfirmed",
                "conflict_quarantined", "redis_mark_acked_diverged", "redis_mark_acked_failed", "lookup_db_fallback", "lookup_failed")) {
            outcomes.put(outcome, registry.counter("mall.seckill.kafka_durable.operations", "outcome", outcome));
        }
        this.ackLatency = Timer.builder("mall.seckill.kafka_durable.ack.latency")
                .publishPercentileHistogram()
                .register(registry);
        registerPurchaseStages(registry);
        registerLookupStages(registry);
        registerRecoveryStages(registry);
    }

    private void registerPurchaseStages(MeterRegistry registry) {
        registerOkError(registry, AdmissionFlow.PURCHASE, AdmissionStage.REDIS_RUN_ID);
        registerPreFenceOutcomes(registry, AdmissionStage.FENCE_PRE_LOCK_WAIT);
        registerPreFenceOutcomes(registry, AdmissionStage.FENCE_PRE_SYNC);
        registerOkError(registry, AdmissionFlow.PURCHASE, AdmissionStage.MIN_SEQ_SEED_RPC);
        registerOkError(registry, AdmissionFlow.PURCHASE, AdmissionStage.REDIS_RESERVE);
        registerOkError(registry, AdmissionFlow.PURCHASE, AdmissionStage.REDIS_SIGNED_PAYLOAD);
        registerOkError(registry, AdmissionFlow.PURCHASE, AdmissionStage.KAFKA_PRODUCE);
        registerArbitrationStages(registry, AdmissionFlow.PURCHASE);
        registerOkError(registry, AdmissionFlow.PURCHASE, AdmissionStage.REDIS_MARK_ACKED);
        registerOkError(registry, AdmissionFlow.PURCHASE, AdmissionStage.LOOKUP_REDIS);
        registerOkError(registry, AdmissionFlow.PURCHASE, AdmissionStage.LOOKUP_ORDER_RPC);
    }

    private void registerLookupStages(MeterRegistry registry) {
        registerOkError(registry, AdmissionFlow.LOOKUP, AdmissionStage.LOOKUP_REDIS);
        registerOkError(registry, AdmissionFlow.LOOKUP, AdmissionStage.LOOKUP_ORDER_RPC);
        registerArbitrationStages(registry, AdmissionFlow.LOOKUP);
    }

    private void registerRecoveryStages(MeterRegistry registry) {
        registerOkError(registry, AdmissionFlow.RECOVERY, AdmissionStage.KAFKA_PRODUCE);
        registerArbitrationStages(registry, AdmissionFlow.RECOVERY);
        registerOkError(registry, AdmissionFlow.RECOVERY, AdmissionStage.REDIS_MARK_ACKED);
        registerOkError(registry, AdmissionFlow.RECOVERY, AdmissionStage.LOOKUP_ORDER_RPC);
    }

    private void registerPreFenceOutcomes(MeterRegistry registry, AdmissionStage stage) {
        for (StageOutcome outcome : List.of(StageOutcome.SYNC, StageOutcome.SHARED, StageOutcome.ERROR)) {
            registerStageTimer(registry, AdmissionFlow.PURCHASE, stage, outcome);
        }
    }

    private void registerArbitrationStages(MeterRegistry registry, AdmissionFlow flow) {
        registerOkError(registry, flow, AdmissionStage.FENCE_ARBITRATE_LOCK_WAIT);
        registerOkError(registry, flow, AdmissionStage.FENCE_ARBITRATE_SYNC);
        for (StageOutcome outcome : List.of(StageOutcome.OK, StageOutcome.NOT_FOUND, StageOutcome.CONFLICT, StageOutcome.ERROR)) {
            registerStageTimer(registry, flow, AdmissionStage.FENCE_ARBITRATE_DECIDE, outcome);
        }
    }

    private void registerOkError(MeterRegistry registry, AdmissionFlow flow, AdmissionStage stage) {
        registerStageTimer(registry, flow, stage, StageOutcome.OK);
        registerStageTimer(registry, flow, stage, StageOutcome.ERROR);
    }

    private void registerStageTimer(MeterRegistry registry, AdmissionFlow flow, AdmissionStage stage, StageOutcome outcome) {
        StageKey key = new StageKey(flow, stage, outcome);
        Timer timer = Timer.builder(ADMISSION_STAGE_METER)
                .tag("flow", flow.tag())
                .tag("stage", stage.tag())
                .tag("outcome", outcome.tag())
                .serviceLevelObjectives(STAGE_SLO_BUCKETS)
                .register(registry);
        stageTimers.put(key, timer);
    }

    public void record(String outcome) {
        Counter counter = outcomes.get(outcome);
        if (counter != null) {
            counter.increment();
        }
    }

    public void recordAckNanos(long nanos) {
        if (nanos >= 0L) {
            ackLatency.record(nanos, TimeUnit.NANOSECONDS);
        }
    }

    public void recordStageNanos(AdmissionFlow flow, AdmissionStage stage, StageOutcome outcome, long nanos) {
        if (flow == null || stage == null || outcome == null || nanos < 0L) {
            return;
        }
        try {
            Timer timer = stageTimers.get(new StageKey(flow, stage, outcome));
            if (timer != null) {
                timer.record(nanos, TimeUnit.NANOSECONDS);
            }
        } catch (RuntimeException ignored) {
        }
    }
}
