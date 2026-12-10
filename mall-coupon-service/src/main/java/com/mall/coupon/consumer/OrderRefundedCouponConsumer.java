package com.mall.coupon.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.coupon.config.RefundKafkaConfig;
import com.mall.coupon.service.CouponSettlementService;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class OrderRefundedCouponConsumer {
    private final CouponSettlementService settlements;

    @KafkaListener(id = RefundKafkaConfig.LISTENER_ID, topics = CommonConstant.MQ_TOPIC_ORDER_REFUNDED,
            groupId = CommonConstant.MQ_GROUP_COUPON_ORDER_REFUNDED, containerFactory = "refundKafkaListenerContainerFactory",
            concurrency = "${mall.kafka.refund.concurrency:${spring.kafka.listener.concurrency:1}}",
            autoStartup = "${mall.kafka.refund.auto-startup:${spring.kafka.listener.auto-startup:true}}")
    public void accept(OrderRefundedMessage message) {
        settlements.refundPaidOrder(message.getUserId(), message.getOrderId(), message.getRefundId(),
                message.getCouponBound(), message.getCouponId());
    }
}
