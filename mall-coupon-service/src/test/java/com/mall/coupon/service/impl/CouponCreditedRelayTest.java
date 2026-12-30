package com.mall.coupon.service.impl;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.CouponCreditedEvent;
import com.mall.coupon.mapper.CouponCreditedEventMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponCreditedRelayTest {
    private static final String TOPIC = CommonConstant.MQ_TOPIC_COUPON_CREDITED;
    private final CouponCreditedEventMapper events = mock();
    private final CouponIssueTransactions transactions = mock();
    private final KafkaTemplate<String, Object> kafka = mock();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final CouponCreditedRelay relay = new CouponCreditedRelay(events, transactions, kafka, meters);

    @BeforeEach
    void commitLease() {
        when(transactions.commit(any())).thenAnswer(call -> call.<Supplier<?>>getArgument(0).get());
    }

    @AfterEach
    void close() {
        relay.close();
        meters.close();
    }

    @Test
    void sendsAfterCommitAndOnlyMarksAcknowledgedEvents() {
        var ids = List.of(41L, 42L, 43L);
        var committed = new AtomicBoolean();
        doAnswer(call -> {
            Object result = call.<Supplier<?>>getArgument(0).get();
            committed.set(true);
            return result;
        }).when(transactions).commit(any());
        when(events.due(anyInt())).thenReturn(ids);
        when(events.lease(anyString(), eq(ids))).thenReturn(3);
        when(kafka.send(TOPIC, "41", new CouponCreditedEvent(41))).thenAnswer(call -> {
            assertTrue(committed.get());
            return acknowledged();
        });
        when(kafka.send(TOPIC, "42", new CouponCreditedEvent(42)))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException()));
        when(kafka.send(TOPIC, "43", new CouponCreditedEvent(43))).thenThrow(new IllegalStateException("broker unavailable"));
        when(events.markSent(anyString(), eq(List.of(41L)))).thenReturn(1);
        when(events.retry(anyString(), eq(List.of(42L, 43L)))).thenReturn(2);

        relay.publishDue();

        var token = ArgumentCaptor.forClass(String.class);
        var order = inOrder(events, kafka);
        order.verify(events).lease(token.capture(), eq(ids));
        order.verify(kafka).send(TOPIC, "41", new CouponCreditedEvent(41));
        order.verify(events).markSent(token.getValue(), List.of(41L));
        order.verify(events).retry(token.getValue(), List.of(42L, 43L));
        assertEquals(1, count("sent"));
        assertEquals(2, count("retry"));
    }

    @Test
    void aFullBurstResumesWithoutIdlePollingAndThenYields() {
        var ids = LongStream.rangeClosed(1, 256).boxed().toList();
        var ack = acknowledged();
        when(events.due(256)).thenReturn(ids);
        when(events.lease(anyString(), eq(ids))).thenReturn(256);
        when(kafka.send(eq(TOPIC), anyString(), any(CouponCreditedEvent.class))).thenReturn(ack);
        when(events.markSent(anyString(), eq(ids))).thenReturn(256);
        assertTrue(relay.publishDue());
        verify(events, times(8)).markSent(anyString(), eq(ids));
        when(events.due(256)).thenReturn(List.of());
        assertEquals(false, relay.publishDue());
        assertEquals(2048, count("sent"));
    }

    @Test
    void incorrectLeaseCountPreventsSendingUntilRecovery() {
        var ids = List.of(41L);
        when(events.due(anyInt())).thenReturn(ids);
        when(events.lease(anyString(), eq(ids))).thenReturn(0);

        relay.publishDue();

        verifyNoInteractions(kafka);
        verify(events, never()).markSent(anyString(), any());
        assertEquals(1, count("poll_error"));
    }

    @Test
    void retriesSameEventIdAfterAcknowledgementWhenRecordingFails() {
        var ids = List.of(41L);
        when(events.due(anyInt())).thenReturn(ids);
        when(events.lease(anyString(), eq(ids))).thenReturn(1);
        when(kafka.send(TOPIC, "41", new CouponCreditedEvent(41))).thenAnswer(call -> acknowledged());
        when(events.markSent(anyString(), eq(ids)))
                .thenThrow(new DataAccessResourceFailureException("connection lost"))
                .thenReturn(1);

        relay.publishDue();
        relay.publishDue();

        var tokens = ArgumentCaptor.forClass(String.class);
        verify(events, times(2)).markSent(tokens.capture(), eq(ids));
        assertNotEquals(tokens.getAllValues().get(0), tokens.getAllValues().get(1));
        verify(kafka, times(2)).send(TOPIC, "41", new CouponCreditedEvent(41));
        verify(events, never()).retry(anyString(), any());
        assertEquals(1, count("poll_error"));
        assertEquals(1, count("sent"));
    }

    @Test
    void lostLeaseLeavesTheCurrentOwnerResponsibleForCompletion() {
        var ids = List.of(41L);
        when(events.due(anyInt())).thenReturn(ids);
        when(events.lease(anyString(), eq(ids))).thenReturn(1);
        when(kafka.send(TOPIC, "41", new CouponCreditedEvent(41))).thenAnswer(call -> acknowledged());
        when(events.markSent(anyString(), eq(ids))).thenReturn(0);

        relay.publishDue();

        verify(events, never()).retry(anyString(), any());
        assertEquals(0, count("sent"));
        assertEquals(1, count("lease_lost"));
    }

    @Test
    void producerCompletionWithoutBrokerOffsetRemainsPending() {
        var ids = List.of(41L);
        when(events.due(anyInt())).thenReturn(ids);
        when(events.lease(anyString(), eq(ids))).thenReturn(1);
        when(events.retry(anyString(), eq(ids))).thenReturn(1);
        when(kafka.send(TOPIC, "41", new CouponCreditedEvent(41))).thenAnswer(call -> sendResult(false));

        relay.publishDue();

        verify(events, never()).markSent(anyString(), any());
        assertEquals(1, count("retry"));
    }

    private static CompletableFuture<SendResult<String, Object>> acknowledged() {
        return sendResult(true);
    }

    private static CompletableFuture<SendResult<String, Object>> sendResult(boolean hasBrokerOffset) {
        RecordMetadata metadata = mock();
        SendResult<String, Object> result = mock();
        when(metadata.hasOffset()).thenReturn(hasBrokerOffset);
        when(result.getRecordMetadata()).thenReturn(metadata);
        return CompletableFuture.completedFuture(result);
    }

    private double count(String outcome) {
        return meters.get("mall.coupon.issue.credited.events").tag("outcome", outcome).counter().count();
    }
}
