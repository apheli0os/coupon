package com.mall.seckill.consumer;

import com.mall.common.R;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.feign.OrderFeignClient;
import org.junit.jupiter.api.BeforeEach;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.seckill.service.KafkaDurableMetrics;
import com.mall.seckill.service.SeckillSoldOutGate;
import com.mall.seckill.service.SkuSales;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class KafkaDurableCancelConsumerTest {
    private final KafkaDurableReservationStore store = mock(KafkaDurableReservationStore.class);
    private final SeckillSoldOutGate gate = mock(SeckillSoldOutGate.class);
    private final SkuSales skus = mock(SkuSales.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final OrderFeignClient orders = mock();
    private final KafkaDurableCancelConsumer consumer = new KafkaDurableCancelConsumer(
            store, gate, new KafkaDurableMetrics(registry), skus, orders);

    @BeforeEach
    void setUp() {
        when(orders.stockReturned(any())).thenReturn(R.ok(true));
    }

    @Test
    void lostConfirmationReplaysReturnWithoutAnotherCredit() {
        var event = cancel();
        when(store.release(42, 3, 77, "k", "o", 1, 1, 2, "ORDER_CANCELLED"))
                .thenReturn("RELEASED", "ALREADY_RELEASED");
        when(orders.stockReturned(event)).thenReturn(R.ok(false), R.ok(true));
        assertThrows(IllegalStateException.class, () -> consumer.onCancel(event));
        consumer.onCancel(event);
        verify(orders, times(2)).stockReturned(event);
        verify(gate).clear(42L);
        verifyNoInteractions(skus);
    }

    @Test
    void unknownAllocationNeverConfirmsTheReturn() {
        when(store.release(42, 3, 77, "k", "o", 1, 1, 2, "ORDER_CANCELLED")).thenReturn("MISSING");
        assertThrows(IllegalStateException.class, () -> consumer.onCancel(cancel()));
        verifyNoInteractions(orders, skus);
    }

    private SeckillOrderMessage cancel() {
        var event = new SeckillOrderMessage();
        event.setActivityId(42L);
        event.setUserId(77L);
        event.setRequestKey("k");
        event.setOrderId("o");
        event.setStockBucket(3);
        event.setAdmissionEpoch(1L);
        event.setAllocationSlot(1);
        event.setAllocationVersion(2);
        return event;
    }

    @Test
    void releaseInvalidatesOnlyTheOwnerOfTheReclaimedSlot() {
        consumer.configureActivityPartitions(8);
        var message = cancel();
        message.setAllocationSlot(6);
        message.setStockBucket(5);
        when(store.release(42, 5, 77, "k", "o", 1, 6, 2, "ORDER_CANCELLED", 8)).thenReturn("RELEASED");
        consumer.onCancel(message);
        verify(gate).clear(42L, 5);
        verifyNoInteractions(skus);
    }

    @Test
    void closedEventRetriesFailedSqlAndCountsOnlyOneReturn() {
        when(store.release(42, 3, 77, "k", "o", 1, 1, 2, "ORDER_CANCELLED")).thenReturn("RETURN_TO_SKU");
        when(skus.returnCancelledAllocation(42, 77, "o")).thenThrow(new IllegalStateException()).thenReturn(true, false);
        assertThrows(IllegalStateException.class, () -> consumer.onCancel(cancel()));
        consumer.onCancel(cancel());
        consumer.onCancel(cancel());
        verify(skus, times(3)).returnCancelledAllocation(42, 77, "o");
        verifyNoInteractions(gate);
        assertEquals(1, registry.get("mall.seckill.kafka_durable.operations")
                .tag("outcome", "returned_after_close").counter().count());
    }

    @Test
    void openReturnIsNotCreditedToSkuOnReplayAfterClose() {
        when(store.release(42, 3, 77, "k", "o", 1, 1, 2, "ORDER_CANCELLED"))
                .thenReturn("RELEASED", "ALREADY_RELEASED", "MISMATCH", "MISSING");
        consumer.onCancel(cancel());
        consumer.onCancel(cancel());
        verify(gate).clear(42L);
        assertThrows(IllegalStateException.class, () -> consumer.onCancel(cancel()));
        assertThrows(IllegalStateException.class, () -> consumer.onCancel(cancel()));
        verifyNoInteractions(skus);
    }
}
