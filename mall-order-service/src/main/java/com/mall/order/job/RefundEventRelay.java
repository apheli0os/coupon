package com.mall.order.job;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.mapper.LocalPaymentMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class RefundEventRelay {

    private final LocalPaymentMapper payments;
    private final KafkaTemplate<String, Object> kafka;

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
        var event = new OrderRefundedMessage();
        event.setUserId(task.userId());
        event.setOrderId(task.orderId());
        event.setRefundId(task.orderId());
        try {
            return kafka.send(CommonConstant.MQ_TOPIC_ORDER_REFUNDED, task.orderId(), event)
                    .orTimeout(5, TimeUnit.SECONDS).handle((ack, error) -> {
                        if (error != null) {
                            log.warn("退款事件待重发 orderId={}", task.orderId(), error);
                        }
                        return error == null;
                    });
        } catch (RuntimeException error) {
            log.warn("退款事件发送失败 orderId={}", task.orderId(), error);
            return CompletableFuture.completedFuture(false);
        }
    }
}
