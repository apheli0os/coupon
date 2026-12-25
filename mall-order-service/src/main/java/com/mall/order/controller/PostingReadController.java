package com.mall.order.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.OrderService;
import com.mall.order.service.PostingReadSignals;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.CompletionStage;

@RestController
@RequestMapping("/api/orders")
@ConditionalOnProperty(name = "mall.order.payment.await-posting", havingValue = "true")
public class PostingReadController {
    private final LocalPayments payments;
    private final OrderService orders;
    private final PostingReadSignals signals;

    public PostingReadController(LocalPayments payments, OrderService orders, PostingReadSignals signals) {
        this.payments = payments;
        this.orders = orders;
        this.signals = signals;
    }

    @GetMapping(value = "/{orderId}/payment", params = "awaitPosting=true")
    public CompletionStage<R<Ledger>> ledger(@PathVariable String orderId) {
        long userId = UserContext.getRequired();
        return signals.read(new Delivery(userId, orderId), () -> R.ok(payments.detail(orderId, userId)));
    }

    @GetMapping(value = "/{orderId}", params = {"awaitPosting=true", "includePayment=true"})
    public CompletionStage<R<SeckillOrder>> checkout(@PathVariable String orderId) {
        long userId = UserContext.getRequired();
        if (UserContext.isAdmin()) {
            return order(orderId);
        }
        return signals.read(new Delivery(userId, orderId), () -> R.ok(payments.checkoutView(orderId, userId)));
    }

    @GetMapping(value = "/{orderId}", params = "awaitPosting=true")
    public CompletionStage<R<SeckillOrder>> order(@PathVariable String orderId) {
        long userId = UserContext.getRequired();
        boolean admin = UserContext.isAdmin();
        return signals.read(new Delivery(userId, orderId),
                () -> R.ok(orders.findByOrderIdForUser(orderId, userId, admin)));
    }
}
