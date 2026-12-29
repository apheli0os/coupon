package com.mall.order.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Statement;
import com.mall.order.domain.dto.PaymentReceipt;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.LocalPayments;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class LocalPaymentController {

    private final LocalPayments payments;
    private final LocalPaymentTransactions channel;

    public record Notification(@NotNull Event event, @NotNull @PositiveOrZero @Digits(integer = 10, fraction = 2) BigDecimal amount) {
    }

    @GetMapping("/{orderId}/payment")
    public R<Ledger> detail(@PathVariable String orderId) {
        return R.ok(payments.detail(orderId, UserContext.getRequired()));
    }

    @GetMapping(value = "/{orderId}/payment-receipt", produces = MediaType.APPLICATION_JSON_VALUE)
    public R<PaymentReceipt> receipt(@PathVariable String orderId, HttpServletResponse response) {
        response.setHeader(HttpHeaders.CACHE_CONTROL, "private, no-store");
        return R.ok(channel.receiptInSnapshot(orderId, UserContext.getRequired()));
    }

    @PostMapping("/{orderId}/refund")
    public R<Ledger> refund(@PathVariable String orderId) {
        return R.ok(payments.refund(orderId, UserContext.getRequired()));
    }

    @PostMapping("/admin/local-channel/{userId}/{orderId}/entries")
    public R<Void> record(@PathVariable long userId, @PathVariable String orderId, @Valid @RequestBody Notification entry) {
        UserContext.requireAdmin();
        if (entry.event() == Event.CAPTURE) {
            channel.capture(userId, orderId, entry.amount());
        } else {
            channel.refundAtChannel(userId, orderId, entry.amount());
        }
        return R.ok();
    }

    @PostMapping("/admin/local-channel/{userId}/{orderId}/callback")
    public R<Ledger> callback(@PathVariable long userId, @PathVariable String orderId, @Valid @RequestBody Notification notice) {
        UserContext.requireAdmin();
        return R.ok(channel.apply(userId, orderId, notice.event(), notice.amount()));
    }

    @GetMapping("/admin/local-channel/{userId}/statement")
    public R<Statement> statement(@PathVariable long userId, @RequestParam(defaultValue = "") String after,
                                  @RequestParam(defaultValue = "50") int limit) {
        UserContext.requireAdmin();
        return R.ok(payments.statement(userId, after, limit));
    }
}
