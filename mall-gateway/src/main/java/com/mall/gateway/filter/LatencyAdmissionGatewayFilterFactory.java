package com.mall.gateway.filter;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.Getter;
import lombok.Setter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import java.util.function.ToDoubleFunction;
import java.util.regex.Pattern;

@Component
public class LatencyAdmissionGatewayFilterFactory
        extends AbstractGatewayFilterFactory<LatencyAdmissionGatewayFilterFactory.Config> {

    private static final String BUSINESS_CODE_HEADER = "X-Mall-Business-Code";
    private static final Pattern ACTIVITY_BUY_PATH = Pattern.compile("^/api/seckill/([0-9]{1,19})/buy/?$");

    private static final String PAYMENT = PaymentPriority.PAYMENT_TAG;
    private final MeterRegistry metrics;
    private final Counter paymentReserveUsed;
    private final Counter paymentEarlyIntake;
    private final Counter paymentIntakeRecovery;
    private final Counter paymentAtCapacity;
    private final Counter paymentAboveHalf;
    private final Counter recoveryPressure;
    private final Counter recoveryHeld;
    private boolean holdRecovery;
    private final Map<AdaptiveConcurrencyLimiter.ReserveDenial, Counter> paymentReserveDenied;
    private volatile PaymentPriority paymentPriority;
    private ClaimPermitWait claimWait;
    private final ObjectProvider<KafkaBacklogGuard> backlogGuard;
    private final ConcurrentMap<String, RouteLimiters> routes = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, AtomicInteger> enforcement = new ConcurrentHashMap<>();

    public LatencyAdmissionGatewayFilterFactory(MeterRegistry metrics, ObjectProvider<KafkaBacklogGuard> backlogGuard) {
        super(Config.class);
        this.metrics = metrics;
        this.backlogGuard = backlogGuard;
        this.paymentReserveUsed = Counter.builder("mall.gateway.payment.reserve.used").register(metrics);
        this.paymentEarlyIntake = Counter.builder("mall.gateway.payment.early.intake").register(metrics);
        this.paymentIntakeRecovery = Counter.builder("mall.gateway.payment.intake.recovered").register(metrics);
        this.paymentAtCapacity = metrics.counter("mall.gateway.payment.intake.at.capacity");
        this.paymentAboveHalf = metrics.counter("mall.gateway.payment.intake.above.half.at.capacity");
        this.recoveryPressure = metrics.counter("mall.gateway.payment.intake.recovery.pressure");
        this.recoveryHeld = metrics.counter("mall.gateway.payment.intake.recovery.held");
        Gauge.builder("mall.gateway.payment.recovery.hold.enabled", this,
                factory -> factory.holdRecovery ? 1 : 0).register(metrics);
        this.paymentReserveDenied = new EnumMap<>(AdaptiveConcurrencyLimiter.ReserveDenial.class);
        for (var reason : AdaptiveConcurrencyLimiter.ReserveDenial.values()) {
            this.paymentReserveDenied.put(reason, Counter.builder("mall.gateway.payment.reserve.denied")
                    .tag("reason", reason.tag).register(metrics));
        }
        Gauge.builder("mall.gateway.payment.early.intake.enabled", this,
                factory -> factory.earlyIntakeActive() ? 1 : 0).register(metrics);
    }

    @Autowired
    void configureRecoveryHold(@Value("${mall.gateway.payment-priority.hold-recovery:false}") boolean enabled) {
        holdRecovery = enabled;
    }

    @Autowired
    void configureClaimWait(@Value("${mall.gateway.claim-wait-ms:0}") int millis) {
        claimWait = new ClaimPermitWait(millis, metrics);
    }

    void configurePriority(String mode) {
        configurePriority(mode, false);
    }

    @Autowired
    void configurePriority(
            @Value("${mall.gateway.payment-priority.mode:off}") String mode,
            @Value("${mall.gateway.payment-priority.early-intake:false}") boolean earlyIntake) {
        installPriority("off".equals(mode) ? null
                : new PaymentPriority(mode, earlyIntake, metrics.config().clock()::monotonicTime));
    }

    void installPriority(PaymentPriority priority) {
        paymentPriority = priority;
        Gauge.builder("mall.gateway.payment.priority.mode", this,
                factory -> factory.paymentPriority == null ? 0 : factory.paymentPriority.enforcing() ? 1 : -1).register(metrics);
        Gauge.builder("mall.gateway.payment.intake.percent", this, factory -> factory.intakePercent()).register(metrics);
    }

    private boolean earlyIntakeActive() {
        var priority = paymentPriority;
        return priority != null && priority.earlyIntakeEnabled();
    }

    private boolean paymentEnforcing() {
        var state = enforcement.get(PAYMENT);
        return state != null && state.get() == 1;
    }

    private int intakePercent() {
        var priority = paymentPriority;
        return intake(priority != null && priority.enforcing() && paymentEnforcing()).percent();
    }

    private AdaptiveConcurrencyLimiter.Intake intake(boolean enforce) {
        var state = enforcement.get(PAYMENT);
        var payment = routes.get(PAYMENT);
        if (paymentPriority == null || state == null || state.get() == 0 || payment == null) {
            return AdaptiveConcurrencyLimiter.Intake.OPEN;
        }
        return payment.admission().intake(enforce && earlyIntakeActive(), enforce && holdRecovery);
    }

    private void observeIntake(AdaptiveConcurrencyLimiter.Intake snapshot) {
        if (snapshot.inFlight() >= snapshot.limit()) {
            paymentAtCapacity.increment();
            if (snapshot.percent() > 50) {
                paymentAboveHalf.increment();
            }
        }
        if (snapshot.recoveryPressure()) {
            recoveryPressure.increment();
            if (holdRecovery) {
                recoveryHeld.increment();
            }
        }
    }

    @Override
    public GatewayFilter apply(Config config) {
        boolean shadow = switch (config.mode) {
            case "enforce" -> false;
            case "shadow" -> true;
            default -> throw new IllegalArgumentException("Invalid gateway adaptive mode");
        };
        AdaptiveConcurrencyLimiter.Policy policy = new AdaptiveConcurrencyLimiter.Policy(
                config.minimum, config.initial, config.maximum, config.window, config.minSamples, config.target);
        AdaptiveConcurrencyLimiter.Policy activityPolicy = config.perActivity ? activityPolicy(config, policy) : null;
        LongSupplier clock = metrics.config().clock()::monotonicTime;
        RouteLimiters route = routes.computeIfAbsent(config.metricTag,
                tag -> RouteLimiters.create(policy, activityPolicy, clock));
        AdaptiveConcurrencyLimiter limiter = route.admission();
        ActivityLimiters activities = route.activities();
        Gauge.builder("mall.gateway.adaptive.limit", limiter, AdaptiveConcurrencyLimiter::limit)
                .tag("route", config.metricTag).register(metrics);
        Gauge.builder("mall.gateway.adaptive.inflight", limiter, AdaptiveConcurrencyLimiter::inFlight)
                .tag("route", config.metricTag).register(metrics);
        Gauge.builder("mall.gateway.adaptive.baseline.ms", limiter, AdaptiveConcurrencyLimiter::baselineMillis)
                .tag("route", config.metricTag).register(metrics);
        Gauge.builder("mall.gateway.adaptive.threshold.ms", limiter, AdaptiveConcurrencyLimiter::thresholdMillis)
                .tag("route", config.metricTag).register(metrics);
        Gauge.builder("mall.gateway.adaptive.success.rate", limiter, AdaptiveConcurrencyLimiter::successfulRate)
                .tag("route", config.metricTag).register(metrics);
        boolean capture = "coupon-claim".equals(config.metricTag);
        if (capture) {
            saturationGauge(limiter, "inflight", AdaptiveConcurrencyLimiter.Saturation::inFlight);
            saturationGauge(limiter, "limit", AdaptiveConcurrencyLimiter.Saturation::limit);
            saturationGauge(limiter, "maximum", AdaptiveConcurrencyLimiter.Saturation::maximum);
            saturationGauge(limiter, "window_ms", AdaptiveConcurrencyLimiter.Saturation::windowMillis);
            saturationGauge(limiter, "successes", AdaptiveConcurrencyLimiter.Saturation::successes);
            saturationGauge(limiter, "failures", AdaptiveConcurrencyLimiter.Saturation::failures);
            saturationGauge(limiter, "moderate", AdaptiveConcurrencyLimiter.Saturation::moderate);
            saturationGauge(limiter, "slow", AdaptiveConcurrencyLimiter.Saturation::slow);
            saturationGauge(limiter, "mean_ms", AdaptiveConcurrencyLimiter.Saturation::meanMillis);
            saturationGauge(limiter, "completed_peak", AdaptiveConcurrencyLimiter.Saturation::completedPeak);
        }
        if (activities != null) {
            activities.bindRejections(metrics, config.metricTag);
            Gauge.builder("mall.gateway.adaptive.activities", activities, ActivityLimiters::tracked)
                    .tag("route", config.metricTag).register(metrics);
        }
        enforcement.computeIfAbsent(config.metricTag, tag -> {
            AtomicInteger value = new AtomicInteger();
            Gauge.builder("mall.gateway.adaptive.enforcing", value, current -> current.get() == 1 ? 1 : 0)
                    .tag("route", tag).register(metrics);
            Gauge.builder("mall.gateway.adaptive.mode", value, current -> current.get() == 1 ? 1 : 0)
                    .tag("route", tag).tag("mode", "enforce").register(metrics);
            Gauge.builder("mall.gateway.adaptive.mode", value, current -> current.get() == -1 ? 1 : 0)
                    .tag("route", tag).tag("mode", "shadow").register(metrics);
            return value;
        }).set(!config.enabled ? 0 : shadow ? -1 : 1);
        Counter concurrencyRejected = rejectionCounter(config, "concurrency");
        Counter backlogRejected = rejectionCounter(config, "backlog");
        boolean intakeRoute = PaymentPriority.isIntake(config.metricTag);
        boolean paymentRoute = PaymentPriority.isPayment(config.metricTag);
        if (paymentRoute) {
            String cuts = "mall.gateway.payment.urgent.cuts";
            FunctionCounter.builder(cuts, limiter, AdaptiveConcurrencyLimiter::errorCuts)
                    .tag("trigger", "failures").register(metrics);
            FunctionCounter.builder(cuts, limiter, AdaptiveConcurrencyLimiter::severeCuts)
                    .tag("trigger", "severe").register(metrics);
            FunctionCounter.builder(cuts, limiter, AdaptiveConcurrencyLimiter::tailCuts)
                    .tag("trigger", "tail").register(metrics);
        }
        PaymentPriority configuredPriority = intakeRoute ? paymentPriority : null;
        Counter shed = configuredPriority == null ? null : rejectionCounter(config, "payment_pressure");
        Counter wouldShed = configuredPriority == null ? null : observationCounter(config, "payment_pressure");
        Counter activitySaturation = activities == null ? null : saturationCounter(config, "activity");
        Counter routeSaturation = saturationCounter(config, "route");
        Counter observedActivity = observationCounter(config, "activity");
        Counter observedRoute = observationCounter(config, "route");
        KafkaBacklogGuard guard = config.checkBacklog ? backlogGuard.getIfAvailable() : null;

        return (exchange, chain) -> Mono.defer(() -> {
            if (paymentRoute) {
                PaymentGatewayTiming.enteredAdmission(exchange);
            }
            if (!config.enabled || !matches(config, exchange)) {
                return chain.filter(exchange);
            }
            if (guard != null && !guard.admitting()) {
                backlogRejected.increment();
                return reject(exchange, HttpStatus.SERVICE_UNAVAILABLE, "订单处理暂时繁忙",
                        "seckill-buy".equals(config.metricTag));
            }
            Long activityId = activities == null ? null : activityId(exchange);
            if (activities != null && activityId == null) {
                return reject(exchange, HttpStatus.BAD_REQUEST, "无效的活动编号");
            }
            PaymentPriority activePriority = paymentPriority;
            PaymentPriority priority = intakeRoute ? activePriority : null;
            if (priority != null) {
                boolean enforceIntake = !shadow && priority.enforcing() && paymentEnforcing();
                var snapshot = intake(enforceIntake);
                if (enforceIntake) {
                    observeIntake(snapshot);
                }
                var decision = priority.evaluate(exchange, snapshot.percent(), snapshot.baseline());
                if (enforceIntake && decision == PaymentPriority.Decision.ALLOW_AFTER_RECOVERY) {
                    paymentIntakeRecovery.increment();
                }
                if (decision.deferred()) {
                    if (enforceIntake) {
                        (shed != null ? shed : rejectionCounter(config, "payment_pressure")).increment();
                        if (decision == PaymentPriority.Decision.DEFER_EARLY) {
                            paymentEarlyIntake.increment();
                        }
                        exchange.getResponse().getHeaders().set("X-Mall-Admission-Reason", "payment_pressure");
                        return reject(exchange, HttpStatus.TOO_MANY_REQUESTS, "正在处理已有订单，请稍后再试",
                                "seckill-buy".equals(config.metricTag));
                    }
                    (wouldShed != null ? wouldShed : observationCounter(config, "payment_pressure")).increment();
                }
            }
            var activity = activities == null ? null : activities.acquire(activityId, limiter.limit() - 1,
                    limiter.maximum() - 1, shadow);
            if (activities != null && activity == null) {
                concurrencyRejected.increment();
                activitySaturation.increment();
                return reject(exchange, HttpStatus.TOO_MANY_REQUESTS, "当前请求过多，请稍后再试");
            }
            var admission = paymentRoute
                    ? limiter.acquirePayment(
                            !shadow && activePriority != null && activePriority.enforcing()
                                    && PaymentPriority.isProtectedPayment(exchange),
                            shadow,
                            reason -> paymentReserveDenied.get(reason).increment())
                    : limiter.acquire(Integer.MAX_VALUE, Integer.MAX_VALUE, shadow, capture);
            if (admission == AdaptiveConcurrencyLimiter.Acquisition.SATURATED && capture && !shadow
                    && activities == null && guard == null && claimWait != null && claimWait.enabled()) {
                return claimWait.defer(limiter, () -> {
                    PaymentPriority currentPriority = intakeRoute ? paymentPriority : null;
                    return currentPriority == null || !currentPriority.enforcing() || intakePercent() == 100;
                }, () -> chain.filter(exchange), () -> rejectRoute(exchange, concurrencyRejected, routeSaturation),
                        signal -> outcome(exchange, signal));
            }
            if (admission == AdaptiveConcurrencyLimiter.Acquisition.SATURATED
                    || admission == AdaptiveConcurrencyLimiter.Acquisition.RETIRED) {
                if (activities != null) {
                    activities.complete(activityId, activity.limiter(), 0, AdaptiveConcurrencyLimiter.Outcome.NEUTRAL);
                }
                return rejectRoute(exchange, concurrencyRejected, routeSaturation);
            }
            long start = clock.getAsLong();
            return Mono.defer(() -> {
                if (activity != null && activity.observed()) {
                    observedActivity.increment();
                } else if (admission == AdaptiveConcurrencyLimiter.Acquisition.OBSERVED) {
                    observedRoute.increment();
                } else if (admission == AdaptiveConcurrencyLimiter.Acquisition.RESERVED) {
                    paymentReserveUsed.increment();
                }
                return chain.filter(exchange);
            }).doFinally(signal -> {
                long elapsed = clock.getAsLong() - start;
                var outcome = outcome(exchange, signal);
                if (activities == null) {
                    limiter.complete(elapsed, outcome);
                } else {
                    try {
                        limiter.complete(elapsed, outcome, activityId);
                    } finally {
                        activities.complete(activityId, activity.limiter(), elapsed, outcome);
                    }
                }
            });
        });
    }

    private static Mono<Void> rejectRoute(ServerWebExchange exchange, Counter concurrencyRejected, Counter routeSaturation) {
        concurrencyRejected.increment();
        routeSaturation.increment();
        return reject(exchange, HttpStatus.TOO_MANY_REQUESTS, "当前请求过多，请稍后再试");
    }

    private static AdaptiveConcurrencyLimiter.Policy activityPolicy(Config config, AdaptiveConcurrencyLimiter.Policy route) {
        int maximum = activitySetting(config.activityMaximum, route.maximum());
        if (maximum >= route.maximum() || route.minimum() < 2) {
            throw new IllegalArgumentException("Per-activity admission requires room for a second activity");
        }
        return new AdaptiveConcurrencyLimiter.Policy(activitySetting(config.activityMinimum, route.minimum()),
                activitySetting(config.activityInitial, route.initial()), maximum,
                route.window(), route.minSamples(), route.target());
    }

    private static int activitySetting(int configured, int routeLimit) {
        return configured == 0 ? Math.max(1, routeLimit / 4) : configured;
    }

    private static Long activityId(ServerWebExchange exchange) {
        var match = ACTIVITY_BUY_PATH.matcher(exchange.getRequest().getURI().getPath());
        if (!match.matches()) {
            return null;
        }
        try {
            return Long.valueOf(match.group(1));
        } catch (NumberFormatException outOfRange) {
            return null;
        }
    }

    private static boolean matches(Config config, ServerWebExchange exchange) {
        if (config.onlyGetPath == null) {
            return true;
        }
        return exchange.getRequest().getMethod() == HttpMethod.GET
                && config.onlyGetPath.equals(exchange.getRequest().getPath().pathWithinApplication().value());
    }

    private Counter rejectionCounter(Config config, String reason) {
        return Counter.builder("mall.gateway.adaptive.rejected")
                .tag("route", config.metricTag).tag("reason", reason).register(metrics);
    }

    private void saturationGauge(AdaptiveConcurrencyLimiter limiter, String field,
                                 ToDoubleFunction<AdaptiveConcurrencyLimiter.Saturation> read) {
        Gauge.builder("mall.gateway.adaptive.last.saturation", limiter, current -> {
            var snapshot = current.lastSaturation();
            return snapshot == null ? Double.NaN : read.applyAsDouble(snapshot);
        }).tag("route", "coupon-claim").tag("field", field).register(metrics);
    }

    private Counter saturationCounter(Config config, String scope) {
        return Counter.builder("mall.gateway.adaptive.saturated")
                .tag("route", config.metricTag).tag("scope", scope).register(metrics);
    }

    private Counter observationCounter(Config config, String scope) {
        return Counter.builder("mall.gateway.adaptive.would.reject")
                .tag("route", config.metricTag).tag("scope", scope).register(metrics);
    }

    static AdaptiveConcurrencyLimiter.Outcome outcome(ServerWebExchange exchange, SignalType signal) {
        if (signal == SignalType.CANCEL || exchange.getAttribute(ServerWebExchangeUtils.CIRCUITBREAKER_EXECUTION_EXCEPTION_ATTR)
                instanceof CallNotPermittedException) {
            return AdaptiveConcurrencyLimiter.Outcome.NEUTRAL;
        }
        HttpStatusCode status = exchange.getResponse().getStatusCode();
        boolean httpFailure = status != null && status.is5xxServerError();
        if (signal == SignalType.ON_ERROR || httpFailure) {
            return AdaptiveConcurrencyLimiter.Outcome.FAILURE;
        }
        String businessCode = exchange.getResponse().getHeaders().getFirst(BUSINESS_CODE_HEADER);
        if ("429".equals(businessCode) && (status == null || status.is2xxSuccessful() || status.value() == 429)) {
            return AdaptiveConcurrencyLimiter.Outcome.FAILURE;
        }
        if (status != null && status.is4xxClientError()) {
            return AdaptiveConcurrencyLimiter.Outcome.NEUTRAL;
        }
        if ("500".equals(businessCode) || "9002".equals(businessCode)) {
            return AdaptiveConcurrencyLimiter.Outcome.FAILURE;
        }
        if (status != null && !status.is2xxSuccessful()) {
            return AdaptiveConcurrencyLimiter.Outcome.NEUTRAL;
        }
        return businessCode == null || "0".equals(businessCode)
                ? AdaptiveConcurrencyLimiter.Outcome.SUCCESS : AdaptiveConcurrencyLimiter.Outcome.NEUTRAL;
    }

    private static Mono<Void> reject(ServerWebExchange exchange, HttpStatus status, String message) {
        return reject(exchange, status, message, false);
    }

    private static Mono<Void> reject(ServerWebExchange exchange, HttpStatus status, String message, boolean notForwarded) {
        var response = exchange.getResponse();
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        if (status != HttpStatus.BAD_REQUEST) {
            response.getHeaders().set(HttpHeaders.RETRY_AFTER, "1");
        }
        String admission = notForwarded ? ",\"admission\":\"NOT_FORWARDED\"" : "";
        byte[] body = ("{\"code\":" + status.value() + ",\"message\":\"" + message + "\"" + admission + "}")
                .getBytes(StandardCharsets.UTF_8);
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body)));
    }

    private record RouteLimiters(AdaptiveConcurrencyLimiter admission, ActivityLimiters activities) {
        static RouteLimiters create(AdaptiveConcurrencyLimiter.Policy policy,
                                    AdaptiveConcurrencyLimiter.Policy activityPolicy, LongSupplier clock) {
            return new RouteLimiters(new AdaptiveConcurrencyLimiter(policy, clock),
                    activityPolicy == null ? null : new ActivityLimiters(activityPolicy, clock));
        }
    }

    static final class ActivityLimiters {
        private record Permit(AdaptiveConcurrencyLimiter limiter, boolean observed) { }

        private record Rejection(int held, int localLimit, int routeAllowance) { }

        private final LongAdder local = new LongAdder();
        private final LongAdder reserve = new LongAdder();
        private final LongAdder both = new LongAdder();
        private volatile Rejection lastRejection;
        private final AdaptiveConcurrencyLimiter.Policy policy;
        private final LongSupplier clock;
        private final ConcurrentHashMap<Long, AdaptiveConcurrencyLimiter> active = new ConcurrentHashMap<>();
        private final Cache<Long, AdaptiveConcurrencyLimiter> idle = Caffeine.newBuilder()
                .maximumSize(1024)
                .expireAfterAccess(Duration.ofMinutes(10))
                .build();

        ActivityLimiters(AdaptiveConcurrencyLimiter.Policy policy) {
            this(policy, System::nanoTime);
        }

        ActivityLimiters(AdaptiveConcurrencyLimiter.Policy policy, LongSupplier clock) {
            this.policy = policy;
            this.clock = clock;
        }

        private void bindRejections(MeterRegistry registry, String tag) {
            bindCause(registry, tag, "local", local);
            bindCause(registry, tag, "reserve", reserve);
            bindCause(registry, tag, "both", both);
            bindField(registry, tag, "held", Rejection::held);
            bindField(registry, tag, "local", Rejection::localLimit);
            bindField(registry, tag, "allowance", Rejection::routeAllowance);
        }

        private static void bindCause(MeterRegistry registry, String tag, String reason, LongAdder count) {
            FunctionCounter.builder("mall.gateway.adaptive.activity.rejected", count, LongAdder::sum)
                    .tag("route", tag).tag("reason", reason).register(registry);
        }

        private void bindField(MeterRegistry registry, String tag, String name, ToDoubleFunction<Rejection> value) {
            Gauge.builder("mall.gateway.adaptive.activity.last", this, source -> {
                var event = source.lastRejection;
                return event == null ? Double.NaN : value.applyAsDouble(event);
            }).tag("route", tag).tag("field", name).register(registry);
        }

        private void recordRejection(int held, int localLimit, int routeAllowance) {
            if (held >= localLimit && held >= routeAllowance) {
                both.increment();
            } else if (held >= localLimit) {
                local.increment();
            } else {
                reserve.increment();
            }
            var previous = lastRejection;
            if (previous == null || previous.held() != held || previous.localLimit() != localLimit
                    || previous.routeAllowance() != routeAllowance) {
                lastRejection = new Rejection(held, localLimit, routeAllowance);
            }
        }

        AdaptiveConcurrencyLimiter tryAcquire(long id) {
            var permit = acquire(id, Integer.MAX_VALUE, Integer.MAX_VALUE, false);
            return permit == null ? null : permit.limiter();
        }

        private Permit acquire(long id, int ceiling, int hardCeiling, boolean shadow) {
            var limiter = active.get(id);
            while (true) {
                if (limiter != null) {
                    var acquisition = limiter.acquire(ceiling, hardCeiling, shadow);
                    if (acquisition == AdaptiveConcurrencyLimiter.Acquisition.ACQUIRED
                            || acquisition == AdaptiveConcurrencyLimiter.Acquisition.OBSERVED) {
                        awaitPublication(id, limiter);
                        return new Permit(limiter, acquisition == AdaptiveConcurrencyLimiter.Acquisition.OBSERVED);
                    }
                    if (acquisition == AdaptiveConcurrencyLimiter.Acquisition.SATURATED) {
                        return null;
                    }
                }
                limiter = active.compute(id, (key, current) -> current == null ? activate(key) : current);
            }
        }

        private void awaitPublication(long id, AdaptiveConcurrencyLimiter limiter) {
            if (active.get(id) != limiter) {
                active.compute(id, (key, current) -> current);
            }
        }

        private AdaptiveConcurrencyLimiter activate(long id) {
            var limiter = idle.asMap().remove(id);
            if (limiter == null) {
                return new AdaptiveConcurrencyLimiter(policy, clock, this::recordRejection);
            }
            limiter.reactivate();
            return limiter;
        }

        void complete(long id, AdaptiveConcurrencyLimiter limiter, long elapsed, AdaptiveConcurrencyLimiter.Outcome outcome) {
            limiter.complete(elapsed, outcome);
            if (limiter.inFlight() == 0) {
                active.computeIfPresent(id, (key, current) -> {
                    if (current == limiter && current.retireIfIdle()) {
                        idle.put(key, current);
                        return null;
                    }
                    return current;
                });
            }
        }

        long tracked() {
            idle.cleanUp();
            return active.size() + idle.estimatedSize();
        }
    }

    @Getter
    @Setter
    public static class Config {
        private boolean enabled = true;
        private String mode = "enforce";
        private boolean checkBacklog;
        private boolean perActivity;
        private String onlyGetPath;
        private String metricTag = "default";
        private int minimum = 4;
        private int initial = 64;
        private int maximum = 256;
        private int activityMinimum;
        private int activityInitial;
        private int activityMaximum;
        private int minSamples = 100;
        private Duration window = Duration.ofSeconds(10);
        private Duration target = Duration.ofMillis(100);
    }
}
