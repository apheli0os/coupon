package com.mall.coupon.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderPaidMessage;
import com.mall.coupon.service.CouponSettlementService;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Component
@RequiredArgsConstructor
public class OrderPaidCouponSettleConsumer {

    private final CouponSettlementService settlementService;

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_ORDER_PAID,
            groupId = CommonConstant.MQ_GROUP_COUPON_ORDER_PAID)
    public void onOrderPaid(List<OrderPaidMessage> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        var valid = new ArrayList<OrderPaidMessage>(messages.size());
        for (OrderPaidMessage msg : messages) {
            if (msg != null
                    && msg.getOrderId() != null
                    && !msg.getOrderId().isBlank()
                    && msg.getCouponId() != null) {
                valid.add(msg);
            }
        }
        if (valid.size() == 1) {
            OrderPaidMessage only = valid.get(0);
            settlementService.settleByOrder(only.getOrderId(), only.getUserId(), only.getCouponId());
        } else if (valid.size() > 1) {
            settlementService.settleBatchByOrders(valid);
        }
    }
}
