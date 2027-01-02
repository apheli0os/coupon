package com.mall.coupon.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderPaidMessage;
import com.mall.coupon.service.CouponSettlementService;
import com.mall.coupon.service.impl.GuardedCouponRedemption;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class OrderPaidCouponSettleConsumer {

    private static final int DEFAULT_BATCH_FETCH_MIN_BYTES = 8192;
    private static final int MAX_BATCH_FETCH_WAIT_MS = 500;

    private final CouponSettlementService settlementService;
    private final boolean guarded;
    private final Timer duration;
    private volatile int fetchWaitMs;
    private volatile int fetchMinBytes;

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

    @Autowired(required = false)
    void configureFetch(
            @Value("${mall.coupon.settlement.redemption-fetch-wait-ms:0}") int waitMs,
            @Value("${mall.coupon.settlement.redemption-fetch-min-bytes:0}") int minBytes,
            ObjectProvider<MeterRegistry> registries) {
        if (waitMs < 0 || waitMs > MAX_BATCH_FETCH_WAIT_MS) {
            throw new IllegalArgumentException("Redemption fetch wait must be 0..500 ms");
        }
        if (minBytes < 0) {
            throw new IllegalArgumentException("Redemption fetch min bytes must be non-negative");
        }
        fetchWaitMs = waitMs;
        fetchMinBytes = minBytes;
        MeterRegistry registry = registries == null ? null : registries.getIfAvailable();
        if (registry != null) {
            registry.gauge("mall.coupon.settlement.redemption.fetch_wait_ms", this, consumer -> consumer.fetchWaitMs);
        }
    }

    public String[] redemptionFetchProperties() {
        int waitMs = fetchWaitMs;
        int minBytes = fetchMinBytes;
        if (waitMs <= 0 && minBytes <= 0) {
            return new String[0];
        }
        var options = new ArrayList<String>(2);
        if (waitMs > 0) {
            options.add("fetch.max.wait.ms=" + waitMs);
            options.add("fetch.min.bytes=" + (minBytes > 0 ? minBytes : DEFAULT_BATCH_FETCH_MIN_BYTES));
        } else {
            options.add("fetch.min.bytes=" + minBytes);
        }
        return options.toArray(String[]::new);
    }

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_ORDER_PAID,
            groupId = CommonConstant.MQ_GROUP_COUPON_ORDER_PAID,
            concurrency = "${mall.coupon.settlement.redemption-concurrency:${spring.kafka.listener.concurrency:1}}",
            properties = "#{__listener.redemptionFetchProperties()}")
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
