package com.mall.coupon.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderPaidMessage;
import com.mall.coupon.service.CouponSettlementService;
import com.mall.coupon.service.impl.GuardedCouponRedemption;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class OrderPaidCouponSettleConsumer {

    private final CouponSettlementService settlementService;
    private final boolean guarded;
    private final Timer duration;

    public OrderPaidCouponSettleConsumer(CouponSettlementService settlementService) {
        this(settlementService, null, null);
    }

    @Autowired
    public OrderPaidCouponSettleConsumer(CouponSettlementService settlementService, GuardedCouponRedemption redemption,
                                         MeterRegistry registry) {
        this.settlementService = settlementService;
        guarded = redemption != null && redemption.enabled();
        duration = registry == null ? null : registry.timer("mall.coupon.settlement.redemption.duration");
    }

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
        if (valid.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        try {
            if (valid.size() == 1 && !guarded) {
                OrderPaidMessage only = valid.get(0);
                settlementService.settleByOrder(only.getOrderId(), only.getUserId(), only.getCouponId());
            } else {
                settlementService.settleBatchByOrders(valid);
            }
        } finally {
            if (duration != null) {
                try {
                    duration.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                } catch (RuntimeException ignored) {
                }
            }
        }
    }
}
