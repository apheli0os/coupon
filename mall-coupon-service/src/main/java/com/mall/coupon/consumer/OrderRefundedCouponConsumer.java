package com.mall.coupon.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.coupon.service.CouponSettlementService;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.List;

@Component
@RequiredArgsConstructor
public class OrderRefundedCouponConsumer {
    private final CouponSettlementService settlements;

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_ORDER_REFUNDED, groupId = CommonConstant.MQ_GROUP_COUPON_ORDER_REFUNDED)
    public void accept(List<OrderRefundedMessage> messages) {
        for (var message : messages) {
            if (message == null || message.getUserId() == null || !StringUtils.hasText(message.getOrderId())
                    || !StringUtils.hasText(message.getRefundId())) {
                throw new IllegalArgumentException("退款事件缺少原交易标识");
            }
            settlements.refundPaidOrder(message.getUserId(), message.getOrderId(), message.getRefundId());
        }
    }
}
