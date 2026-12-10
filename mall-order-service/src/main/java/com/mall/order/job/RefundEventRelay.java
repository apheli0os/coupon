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
        var tasks = payments.dueRefundEvents();
        var sends = tasks.stream().map(this::send).toList();
        for (int index = 0; index < tasks.size(); index++) {
            var task = tasks.get(index);
            if (sends.get(index).join()) {
                payments.deliveredRefund(task.userId(), task.orderId());
            } else {
                payments.retryRefundEvent(task.userId(), task.orderId());
            }
        }
    }

    private CompletableFuture<Boolean> send(Delivery task) {
        try {
            var order = orders.findOwned(task.orderId(), task.userId());
            if (order == null) {
                log.warn("Refund event order missing orderId={}", task.orderId());
                missingOrder.increment();
                return CompletableFuture.completedFuture(false);
            }
            var event = new OrderRefundedMessage();
            event.setUserId(task.userId());
            event.setOrderId(task.orderId());
            event.setRefundId(task.orderId());
            event.setCouponBound(order.getCouponId() != null);
            event.setCouponId(order.getCouponId());
            return kafka.send(CommonConstant.MQ_TOPIC_ORDER_REFUNDED, task.orderId(), event)
                    .orTimeout(5, TimeUnit.SECONDS).handle((ack, error) -> {
                        if (error != null) {
                            log.warn("退款事件待重发 orderId={}", task.orderId(), error);
                            failed.increment();
                        } else {
                            acknowledged.increment();
                        }
                        return error == null;
                    });
        } catch (RuntimeException error) {
            log.warn("Refund event lookup or send failed orderId={}", task.orderId(), error);
            failed.increment();
            return CompletableFuture.completedFuture(false);
        }
    }
}
