package com.mall.order.service;

import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.consumer.PaymentCapturedConsumer;
import com.mall.order.controller.LocalPaymentController;
import com.mall.order.controller.PostingReadController;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.entity.SeckillOrder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class PostingReadSignalsTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final Delivery first = new Delivery(31L, "first");
    private final Delivery second = new Delivery(32L, "second");
    private final PostingReadSignals signals = new PostingReadSignals(Runnable::run, registry, 1, 60000L);

    @AfterEach
    void cleanup() {
        UserContext.clear();
        registry.close();
    }

    @Test
    void waitDoesNotReadUntilSignalledAndDoesNotReuseLedgerContents() {
        var reads = new AtomicInteger();
        signals.track(first);
        var future = signals.read(first, reads::incrementAndGet).toCompletableFuture();
        assertFalse(future.isDone());
        assertEquals(0, reads.get());
        signals.afterPosting(List.of(new Delivery(9L, "first")));
        assertFalse(future.isDone());
        signals.afterPosting(List.of(first));
        assertEquals(1, future.join());
        assertEquals(2, signals.read(first, reads::incrementAndGet).toCompletableFuture().join());
        assertEquals(0, registry.get("mall.order.payment.receipt.read.waiting").gauge().value());
        assertEquals(1, registry.get("mall.order.payment.receipt.read").tag("outcome", "notified").counter().count());
    }

    @Test
    void cacheMissDuplicateAndSaturationDoNotAllocateMoreWaiters() {
        var gate = new PostingReadSignals(Runnable::run, new SimpleMeterRegistry(), 2, 60000L);
        assertEquals("direct", gate.read(first, () -> "direct").toCompletableFuture().join());
        gate.track(first);
        gate.track(second);
        var waiting = gate.read(first, () -> "one").toCompletableFuture();
        assertEquals("duplicate", gate.read(first, () -> "duplicate").toCompletableFuture().join());
        var other = gate.read(second, () -> "two").toCompletableFuture();
        var third = new Delivery(33L, "third");
        gate.track(third);
        assertEquals("full", gate.read(third, () -> "full").toCompletableFuture().join());
        waiting.cancel(false);
        var resumed = gate.read(third, () -> "later").toCompletableFuture();
        assertFalse(resumed.isDone());
        gate.afterPosting(List.of(first, second, third));
        assertEquals("two", other.join());
        assertEquals("later", resumed.join());
    }

    @Test
    void lostNotificationAndExecutorFailureCannotInventASettlementOrLeakAPermit() throws Exception {
        var shortGate = new PostingReadSignals(Runnable::run, registry, 1, 5);
        shortGate.track(first);
        assertNull(shortGate.read(first, () -> null).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(1, registry.get("mall.order.payment.receipt.read").tag("outcome", "timeout").counter().count());
        var separate = new SimpleMeterRegistry();
        var rejected = new PostingReadSignals(task -> {
            throw new RejectedExecutionException();
        }, separate, 1, 60000L);
        rejected.track(first);
        var missed = rejected.read(first, () -> "unreachable").toCompletableFuture();
        rejected.afterPosting(List.of(first));
        assertThrows(CompletionException.class, missed::join);
        assertEquals(0, separate.get("mall.order.payment.receipt.read.waiting").gauge().value());
        separate.close();
    }

    @Test
    void callerIdentityIsCapturedBeforeDispatchAndTheDatabaseStillDecidesTheResult() {
        var payments = mock(LocalPayments.class);
        var orders = mock(OrderService.class);
        var controller = new PostingReadController(payments, orders, signals);
        assertThrows(BizException.class, () -> controller.ledger("first"));
        UserContext.set(first.userId());
        signals.track(first);
        var read = controller.order("first").toCompletableFuture();
        verifyNoInteractions(orders);
        UserContext.set(44L, "ADMIN");
        var order = new SeckillOrder();
        order.setOrderId("first");
        when(orders.findByOrderIdForUser("first", first.userId(), false)).thenReturn(order);
        signals.afterPosting(List.of(first));
        assertEquals(order, read.join().getData());
        verify(orders).findByOrderIdForUser("first", 31L, false);
        verifyNoInteractions(payments);
    }

    @Test
    void combinedCheckoutRetainsTheVerifiedBuyerThroughAsyncDispatchAndLeavesAdminReadsUnchanged() throws Exception {
        var payments = mock(LocalPayments.class);
        var orders = mock(OrderService.class);
        var controller = new PostingReadController(payments, orders, signals);
        var mvc = MockMvcBuilders.standaloneSetup(controller).build();
        assertThrows(BizException.class, () -> controller.checkout("first"));
        UserContext.set(first.userId());
        signals.track(first);
        var request = get("/api/orders/first").param("awaitPosting", "true").param("includePayment", "true");
        var view = mvc.perform(request.accept("application/json")).andExpect(request().asyncStarted()).andReturn();
        verifyNoInteractions(payments, orders);
        UserContext.set(44L, "ADMIN");
        signals.afterPosting(List.of(first));
        mvc.perform(asyncDispatch(view)).andExpect(status().isOk());
        verify(payments).checkoutView("first", first.userId());
        controller.checkout("second").toCompletableFuture().join();
        verify(orders).findByOrderIdForUser("second", 44L, true);
    }

    @Test
    void optionalLedgerReadDoesNotReplaceTheSynchronousContract() throws Exception {
        var payments = mock(LocalPayments.class);
        var controller = new PostingReadController(payments, mock(OrderService.class), signals);
        var original = new LocalPaymentController(payments, mock(LocalPaymentTransactions.class));
        var mvc = MockMvcBuilders.standaloneSetup(original, controller).build();
        UserContext.set(first.userId());
        signals.track(first);
        var observation = mvc.perform(get("/api/orders/first/payment").param("awaitPosting", "true"))
                .andExpect(request().asyncStarted()).andReturn();
        verifyNoInteractions(payments);
        signals.afterPosting(List.of(first));
        mvc.perform(asyncDispatch(observation)).andExpect(status().isOk());
        verify(payments).detail("first", first.userId());
        mvc.perform(get("/api/orders/second/payment")).andExpect(request().asyncNotStarted()).andExpect(status().isOk());
        verify(payments).detail("second", first.userId());
    }

    @Test
    @SuppressWarnings("unchecked")
    void unconfirmedMerchantWorkDoesNotWakeReadsAndSuccessStillReadsTheLedger() {
        var tx = mock(LocalPaymentTransactions.class);
        var listener = new PaymentCapturedConsumer(tx, new MockEnvironment(), registry, 1);
        ReflectionTestUtils.invokeMethod(listener, "attachReadSignals", signals);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), any())).thenReturn(CompletableFuture.completedFuture(null));
        var writer = new PaymentCapturePublisher(kafka, registry);
        writer.attachReadSignals(signals);
        try {
            var event = new PaymentCapturedMessage(first.userId(), first.orderId());
            var records = List.of(new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 50L, event.orderId(), event));
            when(tx.postCapturedBatch(anyList())).thenThrow(new IllegalStateException("rollback")).thenReturn(1);
            writer.publish(first);
            var read = signals.read(first, () -> "ledger read").toCompletableFuture();
            assertThrows(IllegalStateException.class, () -> listener.consume(records));
            assertFalse(read.isDone());
            listener.consume(records);
            assertTrue(read.isDone());
            assertEquals("ledger read", read.join());
        } finally {
            writer.stop();
        }
    }
}
