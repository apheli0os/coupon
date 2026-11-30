package com.mall.seckill.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.mapper.SoldContribution;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.annotation.KafkaListener;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillSoldConsumerTest {

    private final SeckillActivityMapper mapper = mock(SeckillActivityMapper.class);
    private final SeckillSoldConsumer consumer = new SeckillSoldConsumer(mapper, mock(AdmissionMapper.class), mock(AdmissionInventory.class));

    @Test
    void duplicateSalesAndCancelledOrdersDoNotAddContributions() {
        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(1, List.of("A", "B"))).thenReturn(List.of(new SoldContribution("B", 0)));
        consumer.onSoldBatch(List.of(message("A"), message("A"), message("B")));
        verify(mapper).saveContributions(1, List.of(new SoldContribution("A", 3)));
        verify(mapper).addContributions(1, 3);
    }

    @Test
    void cancelUsesStoredQuantityAndCreatesTombstoneForUnseenOrders() {
        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(1, List.of("A", "B", "C")))
                .thenReturn(List.of(new SoldContribution("A", 5), new SoldContribution("C", 0)));
        consumer.onCancelBatch(List.of(message("A"), message("B"), message("C")));
        verify(mapper).saveContributions(1, List.of(new SoldContribution("A", 0), new SoldContribution("B", 0)));
        verify(mapper).addContributions(1, -5);
        verify(mapper, never()).addContributions(1, -3);
    }

    @Test
    void salesListenOnlyToCommittedOrders() throws NoSuchMethodException {
        var listener = SeckillSoldConsumer.class.getMethod("onSoldBatch", List.class).getAnnotation(KafkaListener.class);
        assertArrayEquals(new String[]{CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED, CommonConstant.MQ_TOPIC_DURABLE_CREATED}, listener.topics());
    }

    private SeckillOrderMessage message(String id) {
        var message = new SeckillOrderMessage();
        message.setActivityId(1L);
        message.setOrderId(id);
        message.setQuantity(3);
        return message;
    }
}
