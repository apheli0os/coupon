package com.mall.order.controller;

import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.pricing.OrderQuoteContext;
import com.mall.common.seckill.ReleaseReason;
import com.mall.order.service.OrderResultReads;
import com.mall.order.service.OrderService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CommittedResultControllerTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final OrderService orders = mock(OrderService.class);
    private final OrderResultReads signals = new OrderResultReads(Runnable::run, registry);
    private final OrderQuoteContext pricing = new OrderQuoteContext(
            (UUID.randomUUID().toString() + UUID.randomUUID()).replace("-", ""), registry);
    private final CommittedResultController controller = new CommittedResultController(orders, signals, Optional.of(pricing));

    @BeforeEach
    void login() {
        UserContext.set(17L, "USER");
    }

    @AfterEach
    void close() {
        UserContext.clear();
        registry.close();
    }

    @Test
    void rechecksCommittedStateOnEveryRequestAndQuotesOnlyPayableOrders() {
        signals.committed(42, 17, "A");
        var order = new OrderQueryResult();
        order.setUserId(17L);
        order.setOrderId("A");
        order.setProductCode("sku");
        order.setProductName("item");
        order.setTotalAmount(BigDecimal.ONE);
        order.setStatus(0);
        when(orders.queryResult(42L, 17L, "A")).thenReturn(order);
        var result = read();
        assertEquals("A", result.orderId());
        assertEquals("item", result.productName());
        assertEquals(0, pricing.price(result.quoteContext(), 17, "A").amount().compareTo(BigDecimal.ONE));
        assertFalse(result.toString().contains(result.quoteContext()));
        order.setStatus(2);
        assertEquals(2, read().orderStatus());
        assertNull(read().quoteContext());
        order.setUserId(19L);
        assertThrows(BizException.class, this::read);
        order.setUserId(17L);
        order.setOrderId("different");
        assertThrows(BizException.class, this::read);
        assertThrows(BizException.class, () -> controller.result(42, " "));
        assertThrows(BizException.class, () -> controller.result(-1, "A"));
    }

    @Test
    void timeoutAndLateNotificationDoNotCreateOrRestoreAnOrder() {
        signals.committed(42, 19, "A");
        assertNull(read().orderId());
        var release = new OrderQueryResult();
        release.setReceiptOrderId("A");
        release.setReleaseReason(ReleaseReason.RESERVATION_EXPIRED);
        when(orders.queryResult(42L, 17L, "A")).thenReturn(release);
        signals.committed(42, 17, "A");
        var result = read();
        assertEquals("A", result.receiptOrderId());
        assertEquals(ReleaseReason.RESERVATION_EXPIRED, result.releaseReason());
        assertNull(result.orderId());
        assertNull(result.quoteContext());
    }

    private CommittedResultController.Result read() {
        return controller.result(42, "A").toCompletableFuture().join().getData();
    }
}
