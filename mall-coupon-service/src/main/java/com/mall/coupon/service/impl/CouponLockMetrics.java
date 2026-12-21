package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

final class CouponLockMetrics {

    private static final String PREFIX = "mall.coupon.lock.";
    private static final String COMBINED_PREFETCH_GAUGE = PREFIX + "combined_prefetch";
    private static final Duration[] LATENCY_SLOS = {
            Duration.ofMillis(1),
            Duration.ofMillis(5),
            Duration.ofMillis(10),
            Duration.ofMillis(20),
            Duration.ofMillis(50),
            Duration.ofMillis(100),
            Duration.ofMillis(250),
            Duration.ofMillis(500),
            Duration.ofSeconds(1),
            Duration.ofSeconds(3)
    };
    private static final CouponLockMetrics NOOP = new CouponLockMetrics(null, false);

    enum Path {
        LOCK("lock"),
        REPLAY("replay"),
        RACE("race"),
        REJECTED("rejected"),
        ERROR("error");

        private final String tag;

        Path(String tag) {
            this.tag = tag;
        }
    }

    enum Outcome {
        LOCKED("locked"),
        REPLAYED("replayed"),
        RACE_REPLAYED("race_replayed"),
        INVALID_INPUT("invalid_input"),
        CONFLICT("conflict"),
        NOT_FOUND("not_found"),
        NOT_OWNED("not_owned"),
        MERCHANT_MISMATCH("merchant_mismatch"),
        EXPIRED("expired"),
        COUPON_LOCKED("coupon_locked"),
        ALREADY_USED("already_used"),
        PRICING_REJECTED("pricing_rejected"),
        BIZ_ERROR("biz_error"),
        TX_ERROR("tx_error"),
        SYSTEM_ERROR("system_error");

        private final String tag;

        Outcome(String tag) {
            this.tag = tag;
        }
    }

    enum Stage {
        LOOKUP_EXISTING("lookup_existing", List.of(Result.HIT, Result.MISS, Result.ERROR)),
        COMBINED_PREFETCH("combined_prefetch", List.of(Result.HIT, Result.MISS, Result.ERROR)),
        REPLAY_LOAD("replay_load", List.of(Result.HIT, Result.MISS, Result.ERROR)),
        LOAD_COUPON("load_coupon", List.of(Result.HIT, Result.MISS, Result.ERROR)),
        LOAD_COUPON_OWNER_CHECK("load_coupon_owner_check", List.of(Result.HIT, Result.MISS, Result.ERROR)),
        TX_EXECUTE("tx_execute", List.of(Result.OK, Result.MISS, Result.DUPLICATE_KEY, Result.ERROR)),
        TX_INSERT("tx_insert", List.of(Result.OK, Result.DUPLICATE_KEY, Result.ERROR)),
        TX_CAS("tx_cas", List.of(Result.OK, Result.MISS, Result.ERROR)),
        TX_NON_SQL("tx_non_sql", List.of(Result.OK, Result.MISS, Result.DUPLICATE_KEY, Result.ERROR)),
        CONCURRENT_RECHECK("concurrent_recheck", List.of(Result.HIT, Result.MISS, Result.ERROR)),
        POST_COMMIT_EVICT("post_commit_evict", List.of(Result.OK, Result.ERROR)),
        EXPIRE_TOUCH("expire_touch", List.of(Result.OK, Result.MISS, Result.ERROR));

        private final String tag;
        private final List<Result> results;

        Stage(String tag, List<Result> results) {
            this.tag = tag;
            this.results = results;
        }
    }

    enum Result {
        OK("ok"),
        HIT("hit"),
        MISS("miss"),
        DUPLICATE_KEY("duplicate_key"),
        ERROR("error");

        private final String tag;

        Result(String tag) {
            this.tag = tag;
        }
    }

    private final boolean enabled;
    private final boolean combinedPrefetchEnabled;
    private final Map<Path, Timer> latencyTimers = new EnumMap<>(Path.class);
    private final Map<Outcome, Counter> outcomeCounters = new EnumMap<>(Outcome.class);
    private final Map<Stage, Timer> stageTimers = new EnumMap<>(Stage.class);
    private final Map<Stage, Map<Result, Counter>> stageCounters = new EnumMap<>(Stage.class);
    private final Counter standaloneTx;
    private final Counter joinedTx;

    private CouponLockMetrics(MeterRegistry registry, boolean combinedPrefetchEnabled) {
        this.enabled = registry != null;
        this.combinedPrefetchEnabled = combinedPrefetchEnabled;
        if (registry == null) {
            this.standaloneTx = null;
            this.joinedTx = null;
            return;
        }
        registerCombinedPrefetchGauge(registry);
        for (Path path : Path.values()) {
            latencyTimers.put(path, registerTimer(registry, PREFIX + "latency", "path", path.tag));
        }
        for (Outcome outcome : Outcome.values()) {
            outcomeCounters.put(outcome, registerCounter(registry, PREFIX + "requests", "outcome", outcome.tag));
        }
        for (Stage stage : Stage.values()) {
            stageTimers.put(stage, registerTimer(registry, PREFIX + "stage", "stage", stage.tag));
            Map<Result, Counter> perResult = new EnumMap<>(Result.class);
            for (Result result : stage.results) {
                perResult.put(result, registerCounter(registry, PREFIX + "stage.calls", "stage", stage.tag, "result", result.tag));
            }
            stageCounters.put(stage, perResult);
        }
        this.standaloneTx = registerCounter(registry, PREFIX + "tx.scope", "scope", "standalone");
        this.joinedTx = registerCounter(registry, PREFIX + "tx.scope", "scope", "joined");
    }

    static CouponLockMetrics noop() {
        return NOOP;
    }

    static CouponLockMetrics of(MeterRegistry registry) {
        return of(registry, false);
    }

    static CouponLockMetrics of(MeterRegistry registry, boolean combinedPrefetchEnabled) {
        return registry == null ? NOOP : new CouponLockMetrics(registry, combinedPrefetchEnabled);
    }

    long start() {
        return enabled ? System.nanoTime() : 0L;
    }

    long elapsed(long startNanos) {
        return enabled ? Math.max(0L, System.nanoTime() - startNanos) : 0L;
    }

    void recordTotal(Path path, Outcome outcome, long startNanos) {
        if (!enabled) {
            return;
        }
        recordDuration(latencyTimers.get(path), startNanos);
        increment(outcomeCounters.get(outcome));
    }

    void recordStage(Stage stage, Result result, long startNanos) {
        if (!enabled) {
            return;
        }
        recordStageDuration(stage, result, System.nanoTime() - startNanos);
    }

    void recordStageDuration(Stage stage, Result result, long durationNanos) {
        if (!enabled) {
            return;
        }
        recordDurationValue(stageTimers.get(stage), durationNanos);
        Map<Result, Counter> perResult = stageCounters.get(stage);
        if (perResult != null) {
            increment(perResult.get(result));
        }
    }

    void recordTxTiming(
            boolean joinedOuterTransaction,
            Result txResult,
            long txNanos,
            boolean insertRecorded,
            Result insertResult,
            long insertNanos,
            boolean casRecorded,
            Result casResult,
            long casNanos) {
        if (!enabled) {
            return;
        }
        recordTxScope(joinedOuterTransaction);
        recordStageDuration(Stage.TX_EXECUTE, txResult, txNanos);
        if (insertRecorded && insertResult != null) {
            recordStageDuration(Stage.TX_INSERT, insertResult, insertNanos);
        }
        if (casRecorded && casResult != null) {
            recordStageDuration(Stage.TX_CAS, casResult, casNanos);
        }
        long sqlNanos = (insertRecorded ? insertNanos : 0L) + (casRecorded ? casNanos : 0L);
        recordStageDuration(Stage.TX_NON_SQL, txResult, Math.max(0L, txNanos - sqlNanos));
    }

    void recordTxScope(boolean joinedOuterTransaction) {
        if (!enabled) {
            return;
        }
        increment(joinedOuterTransaction ? joinedTx : standaloneTx);
    }

    static Outcome outcomeFor(BizException ex) {
        if (ex == null) {
            return Outcome.BIZ_ERROR;
        }
        int code = ex.getCode();
        if (code == ResultCode.NOT_FOUND.getCode()) {
            return Outcome.NOT_FOUND;
        }
        if (code == ResultCode.COUPON_NOT_OWNED.getCode()) {
            return Outcome.NOT_OWNED;
        }
        if (code == ResultCode.COUPON_MERCHANT_MISMATCH.getCode()) {
            return Outcome.MERCHANT_MISMATCH;
        }
        if (code == ResultCode.COUPON_EXPIRED.getCode()) {
            return Outcome.EXPIRED;
        }
        if (code == ResultCode.COUPON_LOCKED.getCode()) {
            return Outcome.COUPON_LOCKED;
        }
        if (code == ResultCode.COUPON_ALREADY_USED.getCode()) {
            return Outcome.ALREADY_USED;
        }
        if (code == ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode()) {
            return Outcome.CONFLICT;
        }
        if (code == ResultCode.PARAM_ERROR.getCode()
                || code == ResultCode.COUPON_THRESHOLD_NOT_MET.getCode()
                || code == ResultCode.COUPON_PRODUCT_NOT_MATCHED.getCode()) {
            return Outcome.PRICING_REJECTED;
        }
        return Outcome.BIZ_ERROR;
    }

    private void registerCombinedPrefetchGauge(MeterRegistry registry) {
        try {
            registry.gauge(COMBINED_PREFETCH_GAUGE, Collections.emptyList(), this,
                    metrics -> metrics.combinedPrefetchEnabled ? 1.0 : 0.0);
        } catch (RuntimeException ignored) {
            return;
        }
    }

    private static Timer registerTimer(MeterRegistry registry, String name, String... tags) {
        try {
            return Timer.builder(name)
                    .tags(tags)
                    .serviceLevelObjectives(LATENCY_SLOS)
                    .register(registry);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static Counter registerCounter(MeterRegistry registry, String name, String... tags) {
        try {
            return Counter.builder(name)
                    .tags(tags)
                    .register(registry);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static void recordDuration(Timer timer, long startNanos) {
        recordDurationValue(timer, System.nanoTime() - startNanos);
    }

    private static void recordDurationValue(Timer timer, long durationNanos) {
        if (timer == null) {
            return;
        }
        try {
            timer.record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
            return;
        }
    }

    private static void increment(Counter counter) {
        if (counter == null) {
            return;
        }
        try {
            counter.increment();
        } catch (RuntimeException ignored) {
            return;
        }
    }
}
