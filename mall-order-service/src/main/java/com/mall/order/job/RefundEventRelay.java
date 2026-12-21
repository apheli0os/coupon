package com.mall.order.job;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class RefundEventRelay {

    private static final String METRIC = "mall.order.refund.relay";

    private final LocalPaymentMapper payments;
    private final SeckillOrderMapper orders;
    private final KafkaTemplate<String, Object> kafka;
    private final Counter acknowledged;
    private final Counter failed;
    private final Counter missingOrder;
    private final Counter backoffFailures;
    private final Counter ackFailures;

    public RefundEventRelay(LocalPaymentMapper payments, SeckillOrderMapper orders, KafkaTemplate<String, Object> kafka,
                            MeterRegistry meters) {
        this.payments = payments;
        this.orders = orders;
        this.kafka = kafka;
        acknowledged = meters.counter(METRIC, "result", "ack");
        failed = meters.counter(METRIC, "result", "failed");
        missingOrder = meters.counter(METRIC, "result", "missing_order");
        backoffFailures = meters.counter("mall.order.recovery.write.failures", "operation", "refund_backoff");
        ackFailures = meters.counter("mall.order.recovery.write.failures", "operation", "refund_ack");
    }

    @Scheduled(fixedDelayString = "${mall.local-payments.refund-relay-ms:1000}")
    public void relay() {
        var events = new ArrayList<OrderRefundedMessage>();
        for (var task : payments.dueRefundEvents()) {
            var event = resolve(task);
            if (event == null) {
                persistOutcome(task.userId(), task.orderId(), false);
            } else {
                events.add(event);
            }
        }

        var sends = events.stream().map(this::send).toList();
        for (int index = 0; index < events.size(); index++) {
            var event = events.get(index);
            persistOutcome(event.getUserId(), event.getOrderId(), sends.get(index).join());
        }
    }

    private void persistOutcome(long userId, String orderId, boolean sent) {
        try {
            if (sent) {
                payments.deliveredRefund(userId, orderId);
            } else {
                payments.retryRefundEvent(userId, orderId);
            }
        } catch (RuntimeException failure) {
            log.warn("Refund event write failed orderId={} acknowledged={} cause={}",
                    orderId, sent, failure.getClass().getSimpleName());
            (sent ? ackFailures : backoffFailures).increment();
        }
    }

    private OrderRefundedMessage resolve(Delivery task) {
        try {
            var order = orders.findOwned(task.orderId(), task.userId());
            if (order == null || !task.orderId().equals(order.getOrderId())
                    || !Long.valueOf(task.userId()).equals(order.getUserId())) {
                log.warn("Refund event order missing orderId={} userId={}", task.orderId(), task.userId());
                missingOrder.increment();
                return null;
            }
            Long couponId = order.getCouponId();
            if (couponId != null && couponId <= 0) {
                throw new IllegalStateException("Original order has a non-positive coupon ID");
            }
            var event = new OrderRefundedMessage();
            event.setUserId(task.userId());
            event.setOrderId(task.orderId());
            event.setRefundId(task.orderId());
            event.setCouponBound(couponId != null);
            event.setCouponId(couponId);
            return event;
        } catch (RuntimeException error) {
            recordFailure(task.orderId(), task.userId(), "lookup", error);
            return null;
        }
    }

    private CompletableFuture<Boolean> send(OrderRefundedMessage event) {
        try {
            return kafka.send(CommonConstant.MQ_TOPIC_ORDER_REFUNDED, event.getOrderId(), event)
                    .orTimeout(5, TimeUnit.SECONDS).handle((ack, error) -> {
                        if (error != null) {
                            recordFailure(event.getOrderId(), event.getUserId(), "send", error);
                            return false;
                        }
                        acknowledged.increment();
                        return true;
                    });
        } catch (RuntimeException error) {
            recordFailure(event.getOrderId(), event.getUserId(), "send", error);
            return CompletableFuture.completedFuture(false);
        }
    }

    private void recordFailure(String orderId, long userId, String phase, Throwable error) {
        log.warn("Refund event {} failed orderId={} userId={}", phase, orderId, userId, error);
        failed.increment();
    }
}
