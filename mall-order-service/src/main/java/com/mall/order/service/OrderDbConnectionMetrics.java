package com.mall.order.service;

import com.mall.order.service.OrderDbContext.PaymentPhase;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public final class OrderDbConnectionMetrics {

    public static final String ACTIVE_METER = "mall.order.db.observation.active";
    public static final String ACQUIRE_METER = "mall.order.db.connection.acquire";
    public static final String HOLD_METER = "mall.order.db.connection.hold";
    public static final String COMMIT_METER = "mall.order.db.connection.commit";
    public static final String PAYMENT_COMMIT_METER = "mall.order.db.payment.commit";

    private static final Duration[] SLO_BUCKETS = new Duration[] {
            Duration.ofMillis(5),
            Duration.ofMillis(20),
            Duration.ofMillis(50),
            Duration.ofMillis(100),
            Duration.ofMillis(500)
    };

    public enum AcquireOutcome {
        OK("ok"),
        TIMEOUT("timeout"),
        ERROR("error");

        private final String tag;

        AcquireOutcome(String tag) {
            this.tag = tag;
        }

        public String tag() {
            return tag;
        }
    }

    public enum OperationOutcome {
        OK("ok"),
        ERROR("error");

        private final String tag;

        OperationOutcome(String tag) {
            this.tag = tag;
        }

        public String tag() {
            return tag;
        }
    }

    private record AcquireKey(OrderDbCategory category, AcquireOutcome outcome) {
    }

    private record OperationKey(OrderDbCategory category, OperationOutcome outcome) {
    }

    private record PaymentKey(PaymentPhase phase, OperationOutcome outcome) { }

    private final AtomicBoolean active = new AtomicBoolean(false);
    private final Map<AcquireKey, Timer> acquireTimers = new HashMap<>();
    private final Map<OperationKey, Timer> holdTimers = new HashMap<>();
    private final Map<OperationKey, Timer> commitTimers = new HashMap<>();
    private final Map<PaymentKey, Timer> paymentTimers = new HashMap<>();

    public OrderDbConnectionMetrics(MeterRegistry registry) {
        Gauge.builder(ACTIVE_METER, active, flag -> flag.get() ? 1.0 : 0.0).register(registry);
        for (OrderDbCategory category : OrderDbCategory.values()) {
            for (AcquireOutcome outcome : AcquireOutcome.values()) {
                acquireTimers.put(
                        new AcquireKey(category, outcome),
                        Timer.builder(ACQUIRE_METER)
                                .tag("category", category.tag())
                                .tag("outcome", outcome.tag())
                                .serviceLevelObjectives(SLO_BUCKETS)
                                .register(registry));
            }
            for (OperationOutcome outcome : OperationOutcome.values()) {
                var key = new OperationKey(category, outcome);
                holdTimers.put(key, operationTimer(registry, HOLD_METER, key));
                commitTimers.put(key, operationTimer(registry, COMMIT_METER, key));
            }
        }
        for (PaymentPhase phase : PaymentPhase.values()) {
            for (OperationOutcome outcome : OperationOutcome.values()) {
                paymentTimers.put(new PaymentKey(phase, outcome), Timer.builder(PAYMENT_COMMIT_METER)
                        .tag("phase", phase.tag()).tag("outcome", outcome.tag())
                        .serviceLevelObjectives(SLO_BUCKETS).register(registry));
            }
        }
    }

    private static Timer operationTimer(MeterRegistry registry, String name, OperationKey key) {
        return Timer.builder(name)
                .tag("category", key.category().tag())
                .tag("outcome", key.outcome().tag())
                .serviceLevelObjectives(SLO_BUCKETS)
                .register(registry);
    }

    public void markActive() {
        active.set(true);
    }

    public boolean isActive() {
        return active.get();
    }

    public void recordAcquireNanos(OrderDbCategory category, AcquireOutcome outcome, long nanos) {
        if (category == null || outcome == null || nanos < 0L) {
            return;
        }
        try {
            Timer timer = acquireTimers.get(new AcquireKey(category, outcome));
            if (timer != null) {
                timer.record(nanos, TimeUnit.NANOSECONDS);
            }
        } catch (RuntimeException ignored) {
        }
    }

    public void recordHoldNanos(OrderDbCategory category, OperationOutcome outcome, long nanos) {
        record(holdTimers, category, outcome, nanos);
    }

    public void recordCommitNanos(OrderDbCategory category, OperationOutcome outcome, long nanos) {
        recordCommitNanos(category, PaymentPhase.OTHER, outcome, nanos);
    }

    public void recordCommitNanos(OrderDbCategory category, PaymentPhase phase, OperationOutcome outcome, long nanos) {
        record(commitTimers, category, outcome, nanos);
        if (category == OrderDbCategory.PAY && outcome != null && nanos >= 0L) {
            try {
                PaymentKey key = new PaymentKey(phase == null ? PaymentPhase.OTHER : phase, outcome);
                paymentTimers.get(key).record(nanos, TimeUnit.NANOSECONDS);
            } catch (RuntimeException ignored) {
            }
        }
    }

    private static void record(Map<OperationKey, Timer> timers, OrderDbCategory category, OperationOutcome outcome, long nanos) {
        if (category == null || outcome == null || nanos < 0L) {
            return;
        }
        try {
            Timer timer = timers.get(new OperationKey(category, outcome));
            if (timer != null) {
                timer.record(nanos, TimeUnit.NANOSECONDS);
            }
        } catch (RuntimeException ignored) {
        }
    }
}
