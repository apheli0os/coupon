package com.mall.seckill.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.service.DurableOrderPublisher;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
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
    private final DurableOrderPublisher publisher = new DurableOrderPublisher(broker, rows,
            new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    private final AdmissionDispatchJob job = dispatcher(SeckillAdmissionProperties.Mode.SQL_DURABLE);
    private final AdmissionMapper.Dispatch order = new AdmissionMapper.Dispatch("original",
            "{\"orderId\":\"original\",\"userId\":12,\"activityId\":9,\"durableAdmission\":true,\"stockBucket\":-1}", false);
    private final List<AdmissionMapper.Dispatch> batch = List.of(order);
    private final String topic = CommonConstant.MQ_TOPIC_DURABLE_ORDER;

    private AdmissionDispatchJob dispatcher(SeckillAdmissionProperties.Mode mode) {
        return new AdmissionDispatchJob(rows, new TransactionTemplate(manager), new ObjectMapper(), publisher,
                new SeckillAdmissionProperties(mode));
    }

    @Test
    void redisModesAvoidEmptyLeaseTransactionsButStillDrainOlderSqlReceipts() {
        for (var mode : List.of(SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE, SeckillAdmissionProperties.Mode.REDIS_SHARDED)) {
            dispatcher(mode).dispatch();
        }
        verify(rows, times(2)).hasDueDispatch();
        verify(rows, never()).due(anyInt());
        verifyNoInteractions(manager, broker);
        when(rows.hasDueDispatch()).thenReturn(true);
        when(rows.due(256)).thenReturn(batch);
        when(broker.send(eq(topic), eq("original"), any())).thenReturn(CompletableFuture.completedFuture(null));
        dispatcher(SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE).dispatch();
        var sequence = inOrder(manager, rows, broker);
        sequence.verify(manager).getTransaction(any());
        sequence.verify(rows).due(256);
        sequence.verify(rows).lease(batch);
        sequence.verify(manager).commit(any());
        sequence.verify(broker).send(eq(topic), eq("original"), any());
    }

    @Test
    void aProbeNeverClaimsTheRowOrReplacesTheLockingRead() {
        var redisMode = dispatcher(SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE);
        when(rows.hasDueDispatch()).thenReturn(true);
        when(rows.due(256)).thenReturn(List.of());
        redisMode.dispatch();
        verify(manager).commit(any());
        verify(rows).due(256);
        verify(rows, never()).lease(anyList());
        verifyNoInteractions(broker);
    }

    @Test
    void unavailableProbeLeavesWorkUntouchedAndSqlModeBypassesTheProbe() {
        when(rows.hasDueDispatch()).thenThrow(new IllegalStateException("database unreachable"));
        var redisMode = dispatcher(SeckillAdmissionProperties.Mode.REDIS_SHARDED);
        assertThrows(IllegalStateException.class, redisMode::dispatch);
        verifyNoInteractions(manager, broker);
        when(rows.due(256)).thenReturn(List.of());
        job.dispatch();
        verify(rows, times(1)).hasDueDispatch();
        verify(rows).due(256);
        verify(manager).commit(any());
    }

    @BeforeEach
    void transaction() {
        when(manager.getTransaction(any())).thenAnswer(i -> new SimpleTransactionStatus());
    }

    @AfterEach
    void shutdown() {
        publisher.destroy();
    }

    @Test
    void brokerTimeoutRetriesTheOriginalIdOnlyAfterTheNextLease() {
        when(rows.due(256)).thenReturn(batch).thenReturn(List.of()).thenReturn(batch);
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
        sequence.verify(rows).due(256);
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
        when(rows.due(256)).thenReturn(batch);
        doThrow(new IllegalStateException("lease write unavailable")).when(rows).lease(batch);
        assertThrows(IllegalStateException.class,job::dispatch);
        verify(manager).rollback(any());
        verifyNoInteractions(broker);
    }

    @Test
    void malformedPayloadStaysPendingWhileHealthyOrdersInTheSameBatchAreSent() {
        var broken = new AdmissionMapper.Dispatch("broken","{",false);
        when(rows.due(256)).thenReturn(List.of(broken,order));
        when(broker.send(eq(topic),eq("original"),any())).thenReturn(CompletableFuture.completedFuture(null));
        job.dispatch();
        verify(broker,never()).send(eq(topic),eq("broken"),any());
        verify(broker).send(eq(topic),eq("original"),any());
        verify(rows,never()).delivered(anyLong(),anyList());
    }

    @Test
    void verifiedFailuresAreRetriedWithoutBlockingNewOrderPartitions() {
        var delayed = new AdmissionMapper.Dispatch("delayed", order.payload(), true);
        when(rows.due(256)).thenReturn(List.of(order, delayed));
        when(broker.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
        job.dispatch();
        verify(broker).send(eq(topic), eq("original"), any());
        verify(broker).send(eq(OrderFailureProtocol.RETRY_TOPIC), eq("delayed"), any());
        verify(broker, never()).send(eq(topic), eq("delayed"), any());
    }
    @Test
    void drainsFullLeasesUntilAShortPage() {
        var full = Collections.nCopies(256, order);
        when(rows.due(256)).thenReturn(full).thenReturn(batch);
        when(broker.send(eq(topic), eq("original"), any())).thenReturn(CompletableFuture.completedFuture(null));

        job.dispatch();

        verify(rows, times(2)).due(256);
        verify(rows).lease(full);
        verify(rows).lease(batch);
        verify(broker, times(257)).send(eq(topic), eq("original"), any());
    }

    @Test
    void fullLeasesStopAtTheRoundsCap() {
        var full = Collections.nCopies(256, order);
        when(rows.due(256)).thenReturn(full);
        when(broker.send(eq(topic), eq("original"), any())).thenReturn(CompletableFuture.completedFuture(null));

        job.dispatch();

        verify(rows, times(16)).due(256);
        verify(rows, times(16)).lease(full);
        verify(broker, times(4096)).send(eq(topic), eq("original"), any());
    }

}
