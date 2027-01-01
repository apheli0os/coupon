package com.mall.order.config;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.idempotent.NoDuplicateSubmit;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.order.controller.OrderController;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.ConfirmedPaymentRequest;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.MerchantStatus;
import com.mall.order.domain.dto.LocalPayment.Receipt;
import com.mall.order.domain.dto.OrderApplyCouponDTO;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.feign.CouponFeignClient;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.MerchantPostingObserver;
import com.mall.order.service.MerchantPostingObserver.Point;
import com.mall.order.service.OrderListService;
import com.mall.order.service.OrderService;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.aop.AopAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class CheckoutPhaseObservationTest {

    private static final List<String> PAY_SEGMENTS = List.of(
            CheckoutPhaseTracker.PAY_DISPATCH,
            CheckoutPhaseTracker.PAY_ENTRY,
            CheckoutPhaseTracker.PAY_CAPTURE,
            CheckoutPhaseTracker.PAY_PUBLISH,
            CheckoutPhaseTracker.PAY_UNLOCK,
            CheckoutPhaseTracker.PAY_WRITE);

    private static final List<String> BIND_SEGMENTS = List.of(
            CheckoutPhaseTracker.BIND_DISPATCH,
            CheckoutPhaseTracker.BIND_ENTRY,
            CheckoutPhaseTracker.BIND_PRECHECK,
            CheckoutPhaseTracker.BIND_LOCK_RPC,
            CheckoutPhaseTracker.BIND_COMMIT,
            CheckoutPhaseTracker.BIND_UNLOCK,
            CheckoutPhaseTracker.BIND_WRITE);

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(AopAutoConfiguration.class))
            .withUserConfiguration(CheckoutPhaseObservationConfig.class);

    @AfterEach
    void clearUser() {
        UserContext.clear();
    }

    @Test
    void disabledByDefaultCreatesNoBeansOrMeters() {
        runner.withUserConfiguration(PrometheusTestConfig.class).run(context -> {
            assertFalse(context.containsBean("checkoutPhaseTracker"));
            assertFalse(context.containsBean("checkoutPhaseFilter"));
            assertFalse(context.containsBean("checkoutPhaseAspect"));
            assertFalse(context.containsBean("checkoutPhasePostingObserver"));
            MeterRegistry registry = context.getBean(MeterRegistry.class);
            assertTrue(registry.find(CheckoutPhaseTracker.METER).meters().isEmpty());
        });
    }

    @Test
    void enabledRegistersSingleMetricWithSinglePhaseTagAndZeroCounts() {
        runner.withUserConfiguration(PrometheusTestConfig.class)
                .withPropertyValues("mall.order.checkout-observation.enabled=true")
                .run(context -> {
                    PrometheusMeterRegistry registry = context.getBean(PrometheusMeterRegistry.class);
                    var meters = registry.find(CheckoutPhaseTracker.METER).meters();
                    assertEquals(15, meters.size());
                    for (Meter meter : meters) {
                        assertEquals(1, meter.getId().getTags().size());
                        assertNotNull(meter.getId().getTag("phase"));
                        assertEquals(0L, ((Timer) meter).count());
                    }
                    Set<String> phases = meters.stream()
                            .map(meter -> meter.getId().getTag("phase"))
                            .collect(Collectors.toSet());
                    assertTrue(phases.containsAll(PAY_SEGMENTS));
                    assertTrue(phases.contains(CheckoutPhaseTracker.PAY_TOTAL));
                    assertTrue(phases.containsAll(BIND_SEGMENTS));
                    assertTrue(phases.contains(CheckoutPhaseTracker.BIND_TOTAL));
                    String scraped = registry.scrape();
                    assertTrue(scraped.contains("mall_checkout_phase_seconds_count{phase=\"pay_total\",} 0.0"));
                    assertTrue(scraped.contains("mall_checkout_phase_seconds_count{phase=\"bind_total\",} 0.0"));
                });
    }

    @Test
    void filterMatchesPostConfirmedPayAndExternalApplyCouponPathsOnce() {
        var pay = new MockHttpServletRequest("POST", "/api/orders/ORD-1/pay-confirmed");
        assertEquals(CheckoutPhaseTracker.Kind.PAY, CheckoutPhaseFilter.matchKind(pay));

        var paySlash = new MockHttpServletRequest("POST", "/api/orders/ORD-1/pay-confirmed/");
        assertEquals(CheckoutPhaseTracker.Kind.PAY, CheckoutPhaseFilter.matchKind(paySlash));

        var getPay = new MockHttpServletRequest("GET", "/api/orders/ORD-1/pay-confirmed");
        assertNull(CheckoutPhaseFilter.matchKind(getPay));

        var bind = new MockHttpServletRequest("POST", "/api/orders/ORD-1/apply-coupon");
        assertEquals(CheckoutPhaseTracker.Kind.BIND, CheckoutPhaseFilter.matchKind(bind));

        var bindContext = new MockHttpServletRequest("POST", "/svc/api/orders/ORD-1/apply-coupon");
        bindContext.setContextPath("/svc");
        assertEquals(CheckoutPhaseTracker.Kind.BIND, CheckoutPhaseFilter.matchKind(bindContext));

        var internalBind = new MockHttpServletRequest("POST", "/api/orders/internal/ORD-1/apply-coupon");
        assertNull(CheckoutPhaseFilter.matchKind(internalBind));

        var legacyPay = new MockHttpServletRequest("POST", "/api/orders/ORD-1/pay");
        assertNull(CheckoutPhaseFilter.matchKind(legacyPay));
    }

    @Test
    void recordsExactClosedPaymentAndBindPhasesAndSkipsIncompleteAsyncOrFailedTrajectories() {
        runner.withUserConfiguration(CheckoutFlowTestConfig.class)
                .withPropertyValues("mall.order.checkout-observation.enabled=true")
                .run(context -> {
                    var clock = context.getBean(MockClock.class);
                    var registry = context.getBean(MeterRegistry.class);
                    var filter = context.getBean(CheckoutPhaseFilter.class);
                    var tracker = context.getBean(CheckoutPhaseTracker.class);
                    var controller = context.getBean(OrderController.class);
                    var observer = context.getBean(MerchantPostingObserver.class);
                    var state = context.getBean(FlowControl.class);

                    UserContext.set(1001L, "USER");
                    var payRequest = new MockHttpServletRequest("POST", "/api/orders/ORD-1/pay-confirmed");
                    var payResponse = new MockHttpServletResponse();
                    filter.doFilter(payRequest, payResponse, (req, res) -> {
                        clock.add(Duration.ofMillis(11));
                        R<Receipt> reply = controller.payWithReceipt("ORD-1", new ConfirmedPaymentRequest("12.30", "NONE"));
                        assertTrue(reply.isSuccess());
                        clock.add(Duration.ofMillis(13));
                    });
                    assertNull(tracker.active());

                    Thread async = new Thread(() -> {
                        clock.add(Duration.ofMillis(500));
                        var delivery = new Delivery(1001L, "ORD-1");
                        for (Point point : Point.values()) {
                            observer.record(delivery, point, clock.monotonicTime());
                        }
                    });
                    async.start();
                    async.join();

                    assertPhase(registry, CheckoutPhaseTracker.PAY_DISPATCH, 1L, 11L);
                    assertPhase(registry, CheckoutPhaseTracker.PAY_ENTRY, 1L, 7L);
                    assertPhase(registry, CheckoutPhaseTracker.PAY_CAPTURE, 1L, 19L);
                    assertPhase(registry, CheckoutPhaseTracker.PAY_PUBLISH, 1L, 3L);
                    assertPhase(registry, CheckoutPhaseTracker.PAY_UNLOCK, 1L, 5L);
                    assertPhase(registry, CheckoutPhaseTracker.PAY_WRITE, 1L, 13L);
                    assertPhase(registry, CheckoutPhaseTracker.PAY_TOTAL, 1L, 58L);
                    assertClosedGroup(registry, PAY_SEGMENTS, CheckoutPhaseTracker.PAY_TOTAL, 1L);
                    assertClosedGroup(registry, BIND_SEGMENTS, CheckoutPhaseTracker.BIND_TOTAL, 0L);

                    state.emitPublish.set(false);
                    filter.doFilter(payRequest, new MockHttpServletResponse(), (req, res) -> {
                        clock.add(Duration.ofMillis(4));
                        controller.payWithReceipt("ORD-1", new ConfirmedPaymentRequest("12.30", "NONE"));
                        clock.add(Duration.ofMillis(6));
                    });
                    assertClosedGroup(registry, PAY_SEGMENTS, CheckoutPhaseTracker.PAY_TOTAL, 1L);
                    state.emitPublish.set(true);

                    state.publishDeliveryOverride.set(new Delivery(1001L, "OTHER-ORD"));
                    filter.doFilter(payRequest, new MockHttpServletResponse(), (req, res) -> {
                        controller.payWithReceipt("ORD-1", new ConfirmedPaymentRequest("12.30", "NONE"));
                    });
                    state.publishDeliveryOverride.set(null);
                    assertClosedGroup(registry, PAY_SEGMENTS, CheckoutPhaseTracker.PAY_TOTAL, 1L);

                    filter.doFilter(payRequest, new MockHttpServletResponse(), (req, res) -> {
                        R<Void> v1Reply = controller.payConfirmed("ORD-1", new ConfirmedPaymentRequest("12.30", "NONE"));
                        assertTrue(v1Reply.isSuccess());
                    });
                    assertClosedGroup(registry, PAY_SEGMENTS, CheckoutPhaseTracker.PAY_TOTAL, 1L);

                    var bindRequest = new MockHttpServletRequest("POST", "/api/orders/ORD-1/apply-coupon");
                    var bindDto = new OrderApplyCouponDTO();
                    bindDto.setUserCouponId(501L);
                    filter.doFilter(bindRequest, new MockHttpServletResponse(), (req, res) -> {
                        clock.add(Duration.ofMillis(6));
                        R<SeckillOrder> reply = controller.applyCoupon("ORD-1", bindDto);
                        assertTrue(reply.isSuccess());
                        clock.add(Duration.ofMillis(7));
                    });
                    assertNull(tracker.active());
                    assertPhase(registry, CheckoutPhaseTracker.BIND_DISPATCH, 1L, 6L);
                    assertPhase(registry, CheckoutPhaseTracker.BIND_ENTRY, 1L, 7L);
                    assertPhase(registry, CheckoutPhaseTracker.BIND_PRECHECK, 1L, 8L);
                    assertPhase(registry, CheckoutPhaseTracker.BIND_LOCK_RPC, 1L, 23L);
                    assertPhase(registry, CheckoutPhaseTracker.BIND_COMMIT, 1L, 9L);
                    assertPhase(registry, CheckoutPhaseTracker.BIND_UNLOCK, 1L, 5L);
                    assertPhase(registry, CheckoutPhaseTracker.BIND_WRITE, 1L, 7L);
                    assertPhase(registry, CheckoutPhaseTracker.BIND_TOTAL, 1L, 65L);
                    assertClosedGroup(registry, BIND_SEGMENTS, CheckoutPhaseTracker.BIND_TOTAL, 1L);

                    state.skipRpc.set(true);
                    filter.doFilter(bindRequest, new MockHttpServletResponse(), (req, res) -> {
                        clock.add(Duration.ofMillis(2));
                        controller.applyCoupon("ORD-1", bindDto);
                        clock.add(Duration.ofMillis(3));
                    });
                    assertClosedGroup(registry, BIND_SEGMENTS, CheckoutPhaseTracker.BIND_TOTAL, 1L);
                    state.skipRpc.set(false);

                    state.failPay.set(true);
                    filter.doFilter(payRequest, new MockHttpServletResponse(), (req, res) -> {
                        assertThrows(BizException.class, () ->
                                controller.payWithReceipt("ORD-1", new ConfirmedPaymentRequest("12.30", "NONE")));
                        res.setStatus(200);
                    });
                    state.failPay.set(false);
                    assertNull(tracker.active());
                    assertClosedGroup(registry, PAY_SEGMENTS, CheckoutPhaseTracker.PAY_TOTAL, 1L);

                    filter.doFilter(payRequest, new MockHttpServletResponse(), (req, res) -> res.setStatus(401));
                    assertClosedGroup(registry, PAY_SEGMENTS, CheckoutPhaseTracker.PAY_TOTAL, 1L);

                    assertThrows(IOException.class, () -> filter.doFilter(payRequest, new MockHttpServletResponse(), (req, res) -> {
                        controller.payWithReceipt("ORD-1", new ConfirmedPaymentRequest("12.30", "NONE"));
                        throw new IOException("write failed");
                    }));
                    assertNull(tracker.active());
                    assertClosedGroup(registry, PAY_SEGMENTS, CheckoutPhaseTracker.PAY_TOTAL, 1L);

                    var statusError = new MockHttpServletResponse();
                    filter.doFilter(payRequest, statusError, (req, res) -> {
                        controller.payWithReceipt("ORD-1", new ConfirmedPaymentRequest("12.30", "NONE"));
                        statusError.setStatus(500);
                    });
                    assertClosedGroup(registry, PAY_SEGMENTS, CheckoutPhaseTracker.PAY_TOTAL, 1L);

                    state.failBind.set(true);
                    filter.doFilter(bindRequest, new MockHttpServletResponse(), (req, res) -> {
                        assertThrows(BizException.class, () -> controller.applyCoupon("ORD-1", bindDto));
                        res.setStatus(200);
                    });
                    state.failBind.set(false);
                    assertClosedGroup(registry, BIND_SEGMENTS, CheckoutPhaseTracker.BIND_TOTAL, 1L);

                    controller.payWithReceipt("ORD-1", new ConfirmedPaymentRequest("12.30", "NONE"));
                    controller.applyCoupon("ORD-1", bindDto);
                    assertClosedGroup(registry, PAY_SEGMENTS, CheckoutPhaseTracker.PAY_TOTAL, 1L);
                    assertClosedGroup(registry, BIND_SEGMENTS, CheckoutPhaseTracker.BIND_TOTAL, 1L);
                });
    }

    private static void assertPhase(MeterRegistry registry, String phase, long expectedCount, long expectedMillis) {
        Timer timer = registry.get(CheckoutPhaseTracker.METER).tag("phase", phase).timer();
        assertEquals(expectedCount, timer.count(), phase + " count");
        assertEquals(Duration.ofMillis(expectedMillis).toNanos(), Math.round(timer.totalTime(TimeUnit.NANOSECONDS)),
                phase + " total nanos");
    }

    private static void assertClosedGroup(MeterRegistry registry, List<String> segments, String totalPhase, long expectedCount) {
        Timer total = registry.get(CheckoutPhaseTracker.METER).tag("phase", totalPhase).timer();
        assertEquals(expectedCount, total.count(), totalPhase + " count");
        long sum = 0L;
        for (String phase : segments) {
            Timer segment = registry.get(CheckoutPhaseTracker.METER).tag("phase", phase).timer();
            assertEquals(expectedCount, segment.count(), phase + " count");
            sum += Math.round(segment.totalTime(TimeUnit.NANOSECONDS));
        }
        assertEquals(Math.round(total.totalTime(TimeUnit.NANOSECONDS)), sum, totalPhase + " closed sum");
    }

    @Configuration(proxyBeanMethods = false)
    static class PrometheusTestConfig {
        @Bean
        PrometheusMeterRegistry meterRegistry() {
            return new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        }
    }

    static final class FlowControl {
        final AtomicBoolean emitPublish = new AtomicBoolean(true);
        final AtomicReference<Delivery> publishDeliveryOverride = new AtomicReference<>();
        final AtomicBoolean skipRpc = new AtomicBoolean(false);
        final AtomicBoolean failPay = new AtomicBoolean(false);
        final AtomicBoolean failBind = new AtomicBoolean(false);
    }

    @Aspect
    static final class SimulatedIdempotencyAspect {
        private final MockClock clock;

        SimulatedIdempotencyAspect(MockClock clock) {
            this.clock = clock;
        }

        @Around("@annotation(noDuplicateSubmit)")
        public Object around(ProceedingJoinPoint pjp, NoDuplicateSubmit noDuplicateSubmit) throws Throwable {
            clock.add(Duration.ofMillis(7));
            try {
                return pjp.proceed();
            } finally {
                clock.add(Duration.ofMillis(5));
            }
        }
    }

    static class TimedLocalPayments extends LocalPayments {
        private final MockClock clock;
        private final MerchantPostingObserver observer;
        private final FlowControl state;

        TimedLocalPayments(MockClock clock, MeterRegistry registry,
                           MerchantPostingObserver observer, FlowControl state) {
            super(mock(LocalPaymentTransactions.class), mock(LocalPaymentMapper.class),
                    mock(SeckillOrderMapper.class), new MockEnvironment(), registry);
            this.clock = clock;
            this.observer = observer;
            this.state = state;
        }

        @Override
        public Receipt payWithReceipt(String orderId, long userId, ConfirmedPayment confirmed) {
            clock.add(Duration.ofMillis(19));
            if (state.failPay.get()) {
                throw new BizException(ResultCode.ORDER_STATUS_INVALID, "capture rejected");
            }
            if (state.emitPublish.get()) {
                Delivery override = state.publishDeliveryOverride.get();
                Delivery target = override == null ? new Delivery(userId, orderId) : override;
                observer.record(target, Point.ENQUEUED, clock.monotonicTime());
            }
            clock.add(Duration.ofMillis(3));
            return Receipt.captured(orderId, MerchantStatus.PENDING);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CheckoutFlowTestConfig {
        @Bean
        MockClock mockClock() {
            return new MockClock();
        }

        @Bean
        MeterRegistry meterRegistry(MockClock clock) {
            return new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        }

        @Bean
        FlowControl flowControl() {
            return new FlowControl();
        }

        @Bean
        SimulatedIdempotencyAspect simulatedIdempotencyAspect(MockClock clock) {
            return new SimulatedIdempotencyAspect(clock);
        }

        @Bean
        CouponFeignClient couponFeignClient(MockClock clock, FlowControl state) {
            return (CouponFeignClient) Proxy.newProxyInstance(
                    CouponFeignClient.class.getClassLoader(),
                    new Class<?>[]{CouponFeignClient.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "lockCoupon" -> {
                            clock.add(Duration.ofMillis(23));
                            if (state.failBind.get()) {
                                throw new BizException(ResultCode.SYSTEM_ERROR, "lock failed");
                            }
                            var lock = new CouponLockResult();
                            lock.setUserCouponId(501L);
                            lock.setDiscountAmount(new BigDecimal("2.00"));
                            lock.setPayAmount(new BigDecimal("10.30"));
                            yield R.ok(lock);
                        }
                        case "equals" -> proxy == args[0];
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "toString" -> "StubCouponFeignClient";
                        default -> R.ok();
                    });
        }

        @Bean
        LocalPayments localPayments(MockClock clock, MeterRegistry registry,
                                    MerchantPostingObserver observer, FlowControl state) {
            return new TimedLocalPayments(clock, registry, observer, state);
        }

        @Bean
        OrderService orderService(MockClock clock, LocalPayments payments,
                                  CouponFeignClient couponFeignClient, FlowControl state) {
            OrderService delegate = mock(OrderService.class);
            return (OrderService) Proxy.newProxyInstance(
                    OrderService.class.getClassLoader(),
                    new Class<?>[]{OrderService.class},
                    (proxy, method, args) -> {
                        if ("payWithReceipt".equals(method.getName())) {
                            return payments.payWithReceipt((String) args[0], (Long) args[1], (ConfirmedPayment) args[2]);
                        }
                        if ("payConfirmed".equals(method.getName())) {
                            return null;
                        }
                        if ("applyCoupon".equals(method.getName())) {
                            String orderId = (String) args[0];
                            long userId = (Long) args[1];
                            Long couponId = (Long) args[2];
                            clock.add(Duration.ofMillis(8));
                            if (!state.skipRpc.get()) {
                                var req = new CouponLockRequest();
                                req.setOrderId(orderId);
                                req.setUserId(userId);
                                req.setUserCouponId(couponId);
                                couponFeignClient.lockCoupon(req);
                                clock.add(Duration.ofMillis(9));
                            }
                            var order = new SeckillOrder();
                            order.setOrderId(orderId);
                            order.setUserId(userId);
                            order.setCouponId(couponId);
                            return order;
                        }
                        return method.invoke(delegate, args);
                    });
        }

        @Bean
        OrderController orderController(OrderService orderService) {
            return new OrderController(orderService, mock(OrderListService.class));
        }
    }
}
