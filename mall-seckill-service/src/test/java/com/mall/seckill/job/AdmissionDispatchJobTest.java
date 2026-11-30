package com.mall.seckill.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class AdmissionDispatchJobTest {
    private final AdmissionMapper rows = mock();
    private final PlatformTransactionManager manager = mock();
    private final KafkaTemplate<String, Object> broker = mock();
    private final AdmissionDispatchJob job = new AdmissionDispatchJob(rows, new TransactionTemplate(manager), new ObjectMapper(), broker);
    private final AdmissionMapper.Dispatch order = new AdmissionMapper.Dispatch("original",
            "{\"orderId\":\"original\",\"userId\":12,\"activityId\":9,\"durableAdmission\":true,\"stockBucket\":-1}");
    private final List<AdmissionMapper.Dispatch> batch = List.of(order);
    private final String topic = CommonConstant.MQ_TOPIC_DURABLE_ORDER;

    @BeforeEach
    void transaction() {
        when(manager.getTransaction(any())).thenAnswer(i -> new SimpleTransactionStatus());
    }

    @Test
    void brokerTimeoutRetriesTheOriginalIdOnlyAfterTheNextLease() {
        when(rows.due()).thenReturn(batch).thenReturn(List.of()).thenReturn(batch);
        when(broker.send(eq(topic),eq("original"),any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("unknown send")))
                .thenReturn(CompletableFuture.completedFuture(null));
        job.dispatch();
        job.dispatch();
        job.dispatch();
        var sequence = inOrder(rows, manager, broker);
        sequence.verify(rows).lease(batch);
        sequence.verify(manager).commit(any());
        sequence.verify(broker).send(eq(topic),eq("original"),any());
        sequence.verify(rows).due();
        sequence.verify(manager).commit(any());
        sequence.verify(rows).lease(batch);
        sequence.verify(manager).commit(any());
        sequence.verify(broker).send(eq(topic),eq("original"),any());
        var messages = ArgumentCaptor.forClass(SeckillOrderMessage.class);
        verify(broker, times(2)).send(eq(topic),eq("original"),messages.capture());
        for (var message : messages.getAllValues()) {
            assertEquals("original",message.getOrderId());
            assertEquals(12L,message.getUserId());
            assertNotNull(message.getProducerSendMillis());
        }
        verify(rows, never()).delivered(anyLong(),anyList());
    }

    @Test
    void failedLeaseDoesNotLeakAnyUncommittedSends() {
        when(rows.due()).thenReturn(batch);
        doThrow(new IllegalStateException("lease write unavailable")).when(rows).lease(batch);
        assertThrows(IllegalStateException.class,job::dispatch);
        verify(manager).rollback(any());
        verifyNoInteractions(broker);
    }

    @Test
    void malformedPayloadStaysPendingWhileHealthyOrdersInTheSameBatchAreSent() {
        var broken = new AdmissionMapper.Dispatch("broken","{");
        when(rows.due()).thenReturn(List.of(broken,order));
        when(broker.send(eq(topic),eq("original"),any())).thenReturn(CompletableFuture.completedFuture(null));
        job.dispatch();
        verify(broker,never()).send(eq(topic),eq("broken"),any());
        verify(broker).send(eq(topic),eq("original"),any());
        verify(rows,never()).delivered(anyLong(),anyList());
    }
}
