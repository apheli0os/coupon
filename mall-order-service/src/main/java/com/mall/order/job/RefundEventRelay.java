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

    public RefundEventRelay(LocalPaymentMapper payments, SeckillOrderMapper orders, KafkaTemplate<String, Object> kafka,
                            MeterRegistry meters) {
        this.payments = payments;
        this.orders = orders;
        this.kafka = kafka;
        acknowledged = meters.counter(METRIC, "result", "ack");
        failed = meters.counter(METRIC, "result", "failed");
        missingOrder = meters.counter(METRIC, "result", "missing_order");
    }

    @Scheduled(fixedDelayString = "${mall.local-payments.refund-relay-ms:1000}")
    public void relay() {
        var events = new ArrayList<OrderRefundedMessage>();
        for (var task : payments.dueRefundEvents()) {
            var event = resolve(task);
            if (event == null) {
                payments.retryRefundEvent(task.userId(), task.orderId());
            } else {
                events.add(event);
            }
        }

        var sends = events.stream().map(this::send).toList();
        for (int index = 0; index < events.size(); index++) {
            var event = events.get(index);
            if (sends.get(index).join()) {
                payments.deliveredRefund(event.getUserId(), event.getOrderId());
            } else {
                payments.retryRefundEvent(event.getUserId(), event.getOrderId());
            }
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
