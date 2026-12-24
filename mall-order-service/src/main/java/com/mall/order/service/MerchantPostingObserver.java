package com.mall.order.service;

import com.mall.order.domain.dto.LocalPayment.Delivery;

import java.util.List;

@FunctionalInterface
public interface MerchantPostingObserver {
    enum Point {
        ENQUEUED, SEND_BEGIN, SEND_RETURN, BROKER_ACK, LISTENER, POST_BEGIN, BODY_BEGIN, BODY_END, POST_RETURN
    }

    void record(Delivery delivery, Point point, long nanos);

    static void mark(MerchantPostingObserver observer, Delivery delivery, Point point, long nanos) {
        if (observer != null) {
            try {
                observer.record(delivery, point, nanos);
            } catch (RuntimeException ignored) {
            }
        }
    }

    static void mark(MerchantPostingObserver observer, List<Delivery> deliveries, Point point, long nanos) {
        if (observer != null) {
            for (Delivery delivery : deliveries) {
                mark(observer, delivery, point, nanos);
            }
        }
    }
}
