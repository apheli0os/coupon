package com.mall.seckill.service;

import com.mall.common.R;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.exception.AdmissionBackpressureException;
import com.mall.common.message.KafkaDurableReceiptView;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.KafkaDurableReservationStore.RequestRecord;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationSnapshot;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationState;
import com.mall.common.seckill.KafkaDurableReservationStore.ReserveOutcome;
import com.mall.common.seckill.KafkaDurableReservationStore.ReserveResult;
import com.mall.common.trace.LocalTracing;
import com.mall.common.trace.TraceKafkaProducerInterceptor;
import com.mall.seckill.config.KafkaDurableProperties;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.job.KafkaDurableRecoveryJob;
import com.mall.seckill.service.KafkaDurableFenceFollower.ArbitrationResult;
import com.mall.seckill.service.KafkaDurableFenceFollower.CommittedEntry;
import com.mall.seckill.service.KafkaDurableFenceFollower.FenceArbiter;
import com.mall.seckill.service.KafkaDurableFenceFollower.FlowAwareFenceArbiter;
import com.mall.seckill.service.KafkaDurableMetrics.AdmissionFlow;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.mock.env.MockEnvironment;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaDurableAdmissionServiceTest {

    private KafkaDurableReservationStore store;
    private KafkaDurableProtectionGuard protectionGuard;
    private AtomicLong kafkaFenceSeq;
    private FenceArbiter arbiter;
    private KafkaDurableProperties properties;
    private SimpleMeterRegistry registry;
    private KafkaDurableMetrics durableMetrics;
    private KafkaTemplate<String, Object> kafkaTemplate;
    private OrderFeignClient orderFeignClient;
    private SeckillSoldOutGate soldOutGate;
    private SkuSales skus;
    private AdmissionBacklog backlog;
    private BusinessMetrics businessMetrics;
    private KafkaDurableAdmissionService service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        store = mock(KafkaDurableReservationStore.class);
        protectionGuard = mock(KafkaDurableProtectionGuard.class);
        kafkaFenceSeq = new AtomicLong(0L);
        arbiter = defaultWinningArbiter(kafkaFenceSeq);
        properties = KafkaDurableProperties.defaults();
        registry = new SimpleMeterRegistry();
        durableMetrics = new KafkaDurableMetrics(registry);
        kafkaTemplate = mock(KafkaTemplate.class);
        orderFeignClient = mock(OrderFeignClient.class);
        soldOutGate = mock(SeckillSoldOutGate.class);
        skus = mock(SkuSales.class);
        backlog = mock(AdmissionBacklog.class);
        businessMetrics = mock(BusinessMetrics.class);

        when(protectionGuard.isProtected()).thenReturn(true);
        when(backlog.draining()).thenReturn(false);
        when(soldOutGate.isSoldOut(anyLong())).thenReturn(false);
        when(skus.merchantId(anyString())).thenReturn(77L);
        when(store.currentServerRunId()).thenReturn("run-id-1");
        when(orderFeignClient.kafkaDurableRecordCount(anyLong())).thenReturn(R.ok(0));
        when(orderFeignClient.findKafkaDurableReceipt(anyLong(), anyLong(), anyString())).thenReturn(R.ok(null));

        service = createService(arbiter);
    }

    @Test
    void closingCoversEveryAcceptedSequenceEvenAfterALocalRestart() {
        when(orderFeignClient.kafkaDurableRecordCount(42L)).thenReturn(R.ok(2));
        assertFalse(service.coversAcceptedAllocations(42, 1));
        kafkaFenceSeq.set(5L);
        assertFalse(service.coversAcceptedAllocations(42, 4));
        assertTrue(service.coversAcceptedAllocations(42, 5));
    }

    private KafkaDurableAdmissionService createService(FenceArbiter customArbiter) {
        return createService(customArbiter, false);
    }

    private KafkaDurableAdmissionService createService(FenceArbiter customArbiter, boolean checkServingNode) {
        return new KafkaDurableAdmissionService(
                store,
                protectionGuard,
                customArbiter,
                properties,
                durableMetrics,
                kafkaTemplate,
                new InternalServiceKey("test-secret-key-2026", new MockEnvironment()),
                orderFeignClient,
                soldOutGate,
                skus,
                backlog,
                businessMetrics,
                checkServingNode);
    }

    private static FenceArbiter defaultWinningArbiter(AtomicLong seq) {
        return new FenceArbiter() {
            @Override
            public long syncAndGetMaxSeq(long activityId) {
                return seq.get();
            }

            @Override
            public ArbitrationResult arbitrate(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version, int partition, long offset,
                    Predicate<CommittedEntry> releasedChecker) {
                return ArbitrationResult.winner(partition, offset, orderId);
            }

            @Override
            public ArbitrationResult inspectExisting(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version,
                    Predicate<CommittedEntry> releasedChecker) {
                return ArbitrationResult.notFound("NOT_SENT");
            }
        };
    }

    private static SeckillActivity activity() {
        SeckillActivity act = new SeckillActivity();
        act.setId(100L);
        act.setProductCode("SKU-1");
        act.setProductName("Phone");
        act.setSeckillPrice(new BigDecimal("99.00"));
        act.setTotalStock(1);
        act.setStatus(1);
        act.setStartTime(LocalDateTime.now().minusMinutes(1));
        act.setEndTime(LocalDateTime.now().plusMinutes(10));
        return act;
    }

    private static SeckillOrderMessage message(String orderId, long userId) {
        SeckillOrderMessage msg = new SeckillOrderMessage();
        msg.setActivityId(100L);
        msg.setUserId(userId);
        msg.setOrderId(orderId);
        msg.setProductCode("SKU-1");
        msg.setProductName("Phone");
        msg.setSeckillPrice(new BigDecimal("99.00"));
        msg.setQuantity(1);
        msg.setCreateTime(LocalDateTime.now());
        return msg;
    }

    private static SendResult<String, Object> ackedSend(String topic, int partition, long offset) {
        RecordMetadata meta = new RecordMetadata(new TopicPartition(topic, partition), offset, 0, 0L, 0, 0);
        return new SendResult<>(new ProducerRecord<>(topic, "100", "v"), meta);
    }

    @Test
    void soldOutReservationIsCachedOnlyForTheBuyerLane() {
        when(protectionGuard.activityPartitions()).thenReturn(8);
        when(store.reserve(any(), eq("empty"), any(), eq("run-id-1"), eq(0L), eq(8)))
                .thenReturn(new ReserveResult(ReserveOutcome.SOLD_OUT, null, null, 0, 0, 0, 0, -1, -1, -1));
        var failure = assertThrows(com.mall.common.exception.BizException.class,
                () -> service.purchase(activity(), message("empty-lane", 10L), "empty", Duration.ofMinutes(5), 0L));
        assertEquals(com.mall.common.ResultCode.SECKILL_SOLD_OUT.getCode(), failure.getCode());
        verify(soldOutGate).isSoldOut(100L, 2);
        verify(soldOutGate).markSoldOut(100L, 2);
        verify(soldOutGate, never()).markSoldOut(anyLong());
    }

    @Test
    void returnsKafkaDurableAcceptedAfterSyncBrokerAckAndPartitionArbitration() {
        when(store.reserve(any(), eq("req-1"), any(), eq("run-id-1"), eq(0L)))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "ORD-1", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));
        when(protectionGuard.orderPartition(100L)).thenReturn(2);
        when(kafkaTemplate.send(eq(properties.topic()), eq(2), eq("100"), any()))
                .thenReturn(CompletableFuture.completedFuture(ackedSend(properties.topic(), 2, 55L)));
        when(store.markAcked(eq(100L), eq(10L), eq("req-1"), eq("ORD-1"),
                eq(1L), eq(1), eq(1), eq(2), eq(55L), any())).thenReturn("OK");

        SeckillReceipt receipt = service.purchase(activity(), message("ORD-1", 10L), "req-1", Duration.ofMinutes(5), 0L);

        assertEquals(SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED, receipt.state());
        assertEquals("ORD-1", receipt.orderId());
        assertEquals(2, receipt.partition());
        assertEquals(55L, receipt.offset());
        assertEquals("1:1:1", receipt.allocationToken());
        verify(store, never()).updateSignedPayload(anyLong(), anyString(), any());
    }

    @Test
    void inFlightRollbackConflictQuarantinesLoserAndPausesOnMarkAckedMissing() {
        FenceArbiter conflictArbiter = new FenceArbiter() {
            @Override
            public long syncAndGetMaxSeq(long activityId) {
                return 0L;
            }

            @Override
            public ArbitrationResult arbitrate(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version, int partition, long offset,
                    Predicate<CommittedEntry> releasedChecker) {
                if ("ORD-A".equals(orderId)) {
                    return ArbitrationResult.winner(0, 0L, "ORD-A");
                }
                return ArbitrationResult.loser("ORD-A", "SLOT_VERSION_CONFLICT");
            }

            @Override
            public ArbitrationResult inspectExisting(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version,
                    Predicate<CommittedEntry> releasedChecker) {
                return "ORD-B".equals(orderId)
                        ? ArbitrationResult.loser("ORD-A", "SLOT_VERSION_CONFLICT")
                        : ArbitrationResult.notFound("NONE");
            }
        };
        KafkaDurableAdmissionService svc = createService(conflictArbiter);

        when(store.reserve(any(), eq("req-a"), any(), eq("run-id-1"), eq(0L)))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "ORD-A", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any()))
                .thenReturn(CompletableFuture.completedFuture(ackedSend(properties.topic(), 0, 0L)));
        when(store.markAcked(eq(100L), eq(10L), eq("req-a"), eq("ORD-A"),
                eq(1L), eq(1), eq(1), eq(0), eq(0L), any())).thenReturn("MISSING");

        SeckillReceipt receiptA = svc.purchase(activity(), message("ORD-A", 10L), "req-a", Duration.ofMinutes(5), 0L);
        assertEquals(SeckillReceipt.State.PENDING_CONFIRMATION, receiptA.state());
        assertEquals("ORD-A", receiptA.orderId());
        verify(store).pause(100L);

        when(store.reserve(any(), eq("req-b"), any(), eq("run-id-1"), eq(1L)))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "ORD-B", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any()))
                .thenReturn(CompletableFuture.completedFuture(ackedSend(properties.topic(), 0, 1L)));

        assertThrows(AdmissionBackpressureException.class, () ->
                svc.purchase(activity(), message("ORD-B", 20L), "req-b", Duration.ofMinutes(5), 0L));
        verify(store).markQuarantined(100L, 20L, "req-b", "ORD-B", 1L, 1, 1, "SLOT_VERSION_CONFLICT");
        verify(store, never()).markAcked(eq(100L), eq(20L), eq("req-b"), eq("ORD-B"),
                anyLong(), anyInt(), anyInt(), anyInt(), anyLong(), any());
    }

    @Test
    void lookupReplayAndRecoveryCannotBypassArbitrationOrReturnUnconfirmedRedisAckAsSuccess() {
        FenceArbiter unconfirmedArbiter = new FenceArbiter() {
            @Override
            public long syncAndGetMaxSeq(long activityId) {
                return 0L;
            }

            @Override
            public ArbitrationResult arbitrate(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version, int partition, long offset,
                    Predicate<CommittedEntry> releasedChecker) {
                if ("ORD-LOSER".equals(orderId)) {
                    return ArbitrationResult.loser("ORD-WIN", "SLOT_VERSION_CONFLICT");
                }
                return ArbitrationResult.notFound("NOT_IN_KAFKA");
            }

            @Override
            public ArbitrationResult inspectExisting(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version,
                    Predicate<CommittedEntry> releasedChecker) {
                return ArbitrationResult.loser("ORD-WIN", "SLOT_VERSION_CONFLICT");
            }
        };
        KafkaDurableAdmissionService svc = createService(unconfirmedArbiter);

        when(store.findRequest(100L, 10L, "req-unconfirmed"))
                .thenReturn(new RequestRecord("ORD-UNCONFIRMED", ReservationState.KAFKA_ACKED, 1L, 1, 1, 1L, 0, 5L));
        SeckillReceipt looked = svc.lookupReceipt(100L, 10L, "req-unconfirmed");
        assertNotNull(looked);
        assertEquals(SeckillReceipt.State.PENDING_CONFIRMATION, looked.state());

        when(store.findRequest(100L, 20L, "req-loser"))
                .thenReturn(new RequestRecord("ORD-LOSER", ReservationState.KAFKA_ACKED, 1L, 1, 1, 1L, 0, 6L));
        assertThrows(AdmissionBackpressureException.class, () -> svc.lookupReceipt(100L, 20L, "req-loser"));
        verify(store).markQuarantined(100L, 20L, "req-loser", "ORD-LOSER", 1L, 1, 1, "SLOT_VERSION_CONFLICT");

        SeckillOrderMessage pendingLoser = message("ORD-PENDING-LOSER", 30L);
        pendingLoser.setRequestKey("req-pending-loser");
        when(store.catalogActivities()).thenReturn(Set.of("100"));
        when(store.dueOrderIds(eq(100L), anyLong(), anyInt())).thenReturn(Set.of("ORD-PENDING-LOSER"));
        when(store.findReservation(100L, "ORD-PENDING-LOSER"))
                .thenReturn(new ReservationSnapshot("ORD-PENDING-LOSER", ReservationState.RESERVED_PENDING,
                        30L, "req-pending-loser", 0, 1L, 1, 1, 1L, -1, -1L, pendingLoser));
        KafkaDurableRecoveryJob job = new KafkaDurableRecoveryJob(
                new SeckillAdmissionProperties(SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE),
                protectionGuard, store, svc);
        job.recoverPending();
        verify(store).markQuarantined(100L, 30L, "req-pending-loser", "ORD-PENDING-LOSER", 1L, 1, 1, "SLOT_VERSION_CONFLICT");
        verify(kafkaTemplate, never()).send(anyString(), anyInt(), anyString(), any());
    }

    @Test
    void tracingWrapsOnlyTheActualSendAndLeavesAnUnknownAckPending() {
        when(store.reserve(any(), eq("req-timeout"), any(), eq("run-id-1"), eq(0L)))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "ORD-TIMEOUT", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any())).thenAnswer(call -> {
            var record = new ProducerRecord<Object, Object>(properties.topic(), "100", call.getArgument(3));
            new TraceKafkaProducerInterceptor().onSend(record);
            assertNotNull(record.headers().lastHeader("traceparent"));
            return CompletableFuture.failedFuture(new RuntimeException("unknown broker outcome"));
        });
        try (var tracing = new LocalTracing("publisher", 1, SpanExporter.composite())) {
            service.setTracing(tracing);
            var receipt = service.purchase(activity(), message("ORD-TIMEOUT", 10L), "req-timeout", Duration.ofMinutes(5), 0L);
            assertEquals(SeckillReceipt.State.PENDING_CONFIRMATION, receipt.state());
            assertFalse(Span.current().getSpanContext().isValid());
            verify(kafkaTemplate).send(eq(properties.topic()), eq(0), eq("100"), any());
            verify(store, never()).release(anyLong(), anyInt(), anyLong(), anyString(), anyString(),
                    anyLong(), anyInt(), anyInt(), anyString());
        }
    }

    @Test
    void kafkaAckFailureReturnsPendingConfirmationWithoutReleasingReservation() {
        when(store.reserve(any(), eq("req-timeout"), any(), eq("run-id-1"), eq(0L)))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "ORD-TIMEOUT", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker timeout"));
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any())).thenReturn(failed);

        SeckillReceipt receipt = service.purchase(
                activity(), message("ORD-TIMEOUT", 10L), "req-timeout", Duration.ofMinutes(5), 0L);

        assertEquals(SeckillReceipt.State.PENDING_CONFIRMATION, receipt.state());
        assertEquals("ORD-TIMEOUT", receipt.orderId());
        verify(store, never()).release(anyLong(), anyInt(), anyLong(), anyString(), anyString(),
                anyLong(), anyInt(), anyInt(), anyString());
        verify(store, never()).markAcked(anyLong(), anyLong(), anyString(), anyString(),
                anyLong(), anyInt(), anyInt(), anyInt(), anyLong(), any());
    }

    @Test
    void blocksNewPurchaseWhenTopicProtectionIsUnhealthy() {
        when(protectionGuard.isProtected()).thenReturn(false);
        when(store.findRequest(100L, 10L, "req-unprotected")).thenReturn(null);
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "req-unprotected")).thenReturn(R.ok(null));

        assertThrows(AdmissionBackpressureException.class, () ->
                service.purchase(activity(), message("ORD-X", 10L), "req-unprotected", Duration.ofMinutes(5), 0L));
        verify(store, never()).reserve(any(), anyString(), any(), anyString(), anyLong());
        verify(kafkaTemplate, never()).send(anyString(), anyInt(), anyString(), any());
    }

    @Test
    void servingNodeFenceRetainsTheKafkaFloorAndBuyerLaneWithoutASeparateIdentityRead() {
        service = createService(arbiter, true);
        kafkaFenceSeq.set(7L);
        when(protectionGuard.activityPartitions()).thenReturn(8);
        when(store.reserveOnServingNode(any(), eq("rollback"), any(), eq(7L), eq(8)))
                .thenReturn(new ReserveResult(ReserveOutcome.FENCE_MISMATCH, null, null, 0L, 0, 0, 0L, -1, -1, -1L));
        assertThrows(AdmissionBackpressureException.class, () ->
                service.purchase(activity(), message("ORD-F", 20L), "rollback", Duration.ofMinutes(5), 0L));
        verify(store).reserveOnServingNode(any(), eq("rollback"), any(), eq(7L), eq(8));
        verify(store, never()).currentServerRunId();
        verify(kafkaTemplate, never()).send(anyString(), anyInt(), anyString(), any());
    }

    @Test
    void unavailableServingNodeNeverFallsBackToAnUnfencedReservation() {
        service = createService(arbiter, true);
        when(protectionGuard.activityPartitions()).thenReturn(1);
        when(store.reserveOnServingNode(any(), eq("unavailable"), any(), eq(0L), eq(1)))
                .thenThrow(new IllegalStateException("Unavailable Redis server identity"));
        assertThrows(AdmissionBackpressureException.class, () ->
                service.purchase(activity(), message("ORD-N", 20L), "unavailable", Duration.ofMinutes(5), 0L));
        verify(store, never()).currentServerRunId();
        verify(store, never()).reserve(any(), anyString(), any(), anyString(), anyLong());
        verify(store, never()).reserve(any(), anyString(), any(), anyString(), anyLong(), anyInt());
        verify(kafkaTemplate, never()).send(anyString(), anyInt(), anyString(), any());
    }

    @Test
    void crossInstancePreConsumeRedisRollbackBlockedByKafkaFenceBeforeSending() {
        kafkaFenceSeq.set(1L);
        when(orderFeignClient.kafkaDurableRecordCount(100L)).thenReturn(R.ok(0));
        when(store.reserve(any(), eq("req-rollback"), any(), eq("run-id-1"), eq(1L)))
                .thenReturn(new ReserveResult(ReserveOutcome.FENCE_MISMATCH, null, null, 0L, 0, 0, 0L, -1, -1, -1L));
        when(orderFeignClient.findKafkaDurableReceipt(100L, 20L, "req-rollback")).thenReturn(R.ok(null));

        assertThrows(AdmissionBackpressureException.class, () ->
                service.purchase(activity(), message("ORD-B", 20L), "req-rollback", Duration.ofMinutes(5), 0L));
        verify(store).reserve(any(), eq("req-rollback"), any(), eq("run-id-1"), eq(1L));
        verify(kafkaTemplate, never()).send(anyString(), anyInt(), anyString(), any());
    }

    @Test
    void replayAndLookupOfReleasedReservationPreserveOriginalOrderIdentityWithoutResurrecting() {
        when(store.reserve(any(), eq("req-cancelled"), any(), eq("run-id-1"), eq(0L)))
                .thenReturn(new ReserveResult(ReserveOutcome.REPLAY, "ORD-OLD", ReservationState.RELEASED,
                        1L, 1, 1, 1L, -1, 0, 14L));

        SeckillReceipt replay = service.purchase(
                activity(), message("ORD-NEW", 10L), "req-cancelled", Duration.ofMinutes(5), 0L);
        assertEquals(SeckillReceipt.State.RELEASED, replay.state());
        assertEquals("ORD-OLD", replay.orderId());
        assertEquals(0, replay.partition());
        assertEquals(14L, replay.offset());
        assertEquals("1:1:1", replay.allocationToken());
        verify(kafkaTemplate, never()).send(anyString(), anyInt(), anyString(), any());

        when(store.findRequest(100L, 10L, "req-cancelled"))
                .thenReturn(new RequestRecord("ORD-OLD", ReservationState.RELEASED, 1L, 1, 1, 1L, 0, 14L));
        SeckillReceipt lookedUp = service.lookupReceipt(100L, 10L, "req-cancelled");
        assertNotNull(lookedUp);
        assertEquals(SeckillReceipt.State.RELEASED, lookedUp.state());
        assertEquals("ORD-OLD", lookedUp.orderId());
    }

    @Test
    void neverFabricatesNegativePartitionOrOffsetAsKafkaDurableAccepted() {
        assertThrows(IllegalArgumentException.class, () ->
                SeckillReceipt.kafkaDurableAccepted("ORD-BAD", -1, -1L, "1:1:1"));

        when(store.findRequest(100L, 10L, "req-neg"))
                .thenReturn(new RequestRecord("ORD-NEG", ReservationState.KAFKA_ACKED, 1L, 1, 1, 1L, -1, -1L));
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "req-neg"))
                .thenReturn(R.ok(new KafkaDurableReceiptView("ORD-NEG", "CREATED", 1L, 1, 1, null, null, null)));

        SeckillReceipt receipt = service.lookupReceipt(100L, 10L, "req-neg");
        assertNotNull(receipt);
        assertEquals(SeckillReceipt.State.PENDING_CONFIRMATION, receipt.state());
        assertEquals("ORD-NEG", receipt.orderId());
    }

    @Test
    void incompleteShardCommitPreservesPendingOrderIdentity() {
        when(store.findRequest(100L, 10L, "partial")).thenThrow(new RedisConnectionFailureException("redis down"));
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "partial"))
                .thenReturn(R.ok(new KafkaDurableReceiptView("ORD-4", "PENDING", 1L, 1, 1, 1, 7L, null)));
        var receipt = service.lookupReceipt(100L, 10L, "partial");
        assertNotNull(receipt);
        assertEquals(SeckillReceipt.State.PENDING_CONFIRMATION, receipt.state());
        assertEquals("ORD-4", receipt.orderId());
    }

    @Test
    void lookupReceiptFallsBackToOrderDbForCreatedAndReleasedWhenRedisUnavailable() {
        when(store.findRequest(100L, 10L, "req-db")).thenThrow(new RedisConnectionFailureException("redis down"));
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "req-db"))
                .thenReturn(R.ok(new KafkaDurableReceiptView("ORD-DB-1", "CREATED", 1L, 1, 1, 1, 99L, null)));

        SeckillReceipt receipt = service.lookupReceipt(100L, 10L, "req-db");
        assertNotNull(receipt);
        assertEquals(SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED, receipt.state());
        assertEquals("ORD-DB-1", receipt.orderId());
        assertEquals(1, receipt.partition());
        assertEquals(99L, receipt.offset());
        assertEquals("1:1:1", receipt.allocationToken());

        when(store.findRequest(100L, 10L, "req-db-rel")).thenThrow(new RedisConnectionFailureException("redis down"));
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "req-db-rel"))
                .thenReturn(R.ok(new KafkaDurableReceiptView("ORD-DB-REL", "RELEASED", 1L, 1, 1, 0, 12L, null)));
        SeckillReceipt rel = service.lookupReceipt(100L, 10L, "req-db-rel");
        assertNotNull(rel);
        assertEquals(SeckillReceipt.State.RELEASED, rel.state());
        assertEquals("ORD-DB-REL", rel.orderId());
    }

    @Test
    void recoveryJobResendsOriginalOrderIdWithActivityKeyAndNeverReleasesOnFailure() {
        SeckillOrderMessage orig = message("ORD-PENDING-1", 10L);
        orig.setRequestKey("req-pending-1");
        when(store.catalogActivities()).thenReturn(Set.of("100"));
        when(store.dueOrderIds(eq(100L), anyLong(), anyInt())).thenReturn(Set.of("ORD-PENDING-1"));
        when(store.findReservation(100L, "ORD-PENDING-1"))
                .thenReturn(new ReservationSnapshot("ORD-PENDING-1", ReservationState.RESERVED_PENDING,
                        10L, "req-pending-1", 0, 1L, 1, 1, 1L, -1, -1L, orig));
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any()))
                .thenReturn(CompletableFuture.completedFuture(ackedSend(properties.topic(), 0, 12L)));
        when(store.markAcked(eq(100L), eq(10L), eq("req-pending-1"), eq("ORD-PENDING-1"),
                eq(1L), eq(1), eq(1), eq(0), eq(12L), any())).thenReturn("OK");

        KafkaDurableRecoveryJob job = new KafkaDurableRecoveryJob(
                new SeckillAdmissionProperties(SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE),
                protectionGuard, store, service);
        job.recoverPending();

        verify(store).markAcked(eq(100L), eq(10L), eq("req-pending-1"), eq("ORD-PENDING-1"),
                eq(1L), eq(1), eq(1), eq(0), eq(12L), any());
        verify(store, never()).release(anyLong(), anyInt(), anyLong(), anyString(), anyString(),
                anyLong(), anyInt(), anyInt(), anyString());
    }

    @Test
    void replayOfPendingReservationResendsOriginalOrderId() {
        SeckillOrderMessage orig = message("ORD-ORIG", 10L);
        orig.setRequestKey("req-pending-replay");
        when(store.reserve(any(), eq("req-pending-replay"), any(), eq("run-id-1"), eq(0L)))
                .thenReturn(new ReserveResult(ReserveOutcome.REPLAY, "ORD-ORIG", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, -1, -1, -1L));
        when(store.findReservation(100L, "ORD-ORIG"))
                .thenReturn(new ReservationSnapshot("ORD-ORIG", ReservationState.RESERVED_PENDING,
                        10L, "req-pending-replay", 0, 1L, 1, 1, 1L, -1, -1L, orig));
        when(protectionGuard.orderPartition(100L)).thenReturn(1);
        when(kafkaTemplate.send(eq(properties.topic()), eq(1), eq("100"), any()))
                .thenReturn(CompletableFuture.completedFuture(ackedSend(properties.topic(), 1, 88L)));
        when(store.markAcked(eq(100L), eq(10L), eq("req-pending-replay"), eq("ORD-ORIG"),
                eq(1L), eq(1), eq(1), eq(1), eq(88L), any())).thenReturn("OK");

        SeckillReceipt receipt = service.purchase(
                activity(), message("ORD-RETRY-DIFFERENT", 10L), "req-pending-replay", Duration.ofMinutes(5), 0L);

        assertEquals(SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED, receipt.state());
        assertEquals("ORD-ORIG", receipt.orderId());
    }

    @Test
    void ackedReceiptReturnedWhenAuthoritativelyConfirmedDuringProtectionBlock() {
        when(protectionGuard.isProtected()).thenReturn(false);
        when(store.findRequest(100L, 10L, "req-acked"))
                .thenReturn(new RequestRecord("ORD-ACKED", ReservationState.KAFKA_ACKED, 1L, 1, 1, 1L, 0, 7L));

        SeckillReceipt receipt = service.purchase(
                activity(), message("ORD-NEW", 10L), "req-acked", Duration.ofMinutes(5), 0L);

        assertEquals(SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED, receipt.state());
        assertEquals("ORD-ACKED", receipt.orderId());
        verify(kafkaTemplate, never()).send(anyString(), anyInt(), anyString(), any());
    }

    @Test
    void lateConflictCannotHideTheAlreadyCreatedOrderWithTheSameId() {
        var indexed = mock(FenceArbiter.class);
        when(indexed.arbitrate(eq(100L), eq("A"), eq(10L), eq("key"),
                eq(1L), eq(1), eq(1), eq(0), eq(9L), any()))
                .thenReturn(ArbitrationResult.loser("B", "SLOT_VERSION_CONFLICT"));
        var original = new KafkaDurableReceiptView("A", "CREATED", 1L, 1, 1, 0, 9L, null);
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "key")).thenReturn(R.ok(original));
        when(store.reserve(any(), eq("key"), any(), anyString(), anyLong()))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "A", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any()))
                .thenReturn(CompletableFuture.completedFuture(ackedSend(properties.topic(), 0, 9L)));
        var svc = createService(indexed);
        assertThrows(AdmissionBackpressureException.class, () ->
                svc.purchase(activity(), message("A", 10L), "key", Duration.ofMinutes(5), 0L));
        verify(store).pause(100L);
        verify(store, never()).markQuarantined(anyLong(), anyLong(), anyString(), anyString(),
                anyLong(), anyInt(), anyInt(), anyString());
        when(store.findRequest(100L, 10L, "key"))
                .thenReturn(new RequestRecord("A", ReservationState.QUARANTINED, 1L, 1, 1, 1L, 0, 9L));
        assertEquals("A", svc.lookupReceipt(100L, 10L, "key").orderId());
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "key")).thenReturn(R.ok(null));
        assertThrows(AdmissionBackpressureException.class, () -> svc.lookupReceipt(100L, 10L, "key"));
    }

    @Test
    void quarantinedDuplicateCannotHideTheDurableOriginalForTheSameRequest() {
        when(store.findRequest(100L, 10L, "key"))
                .thenReturn(new RequestRecord("B", ReservationState.QUARANTINED, 1L, 1, 1, 1L, 0, 8L));
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "key"))
                .thenReturn(R.ok(new KafkaDurableReceiptView("A", "CREATED", 1L, 1, 1, 0, 7L, null)));
        assertEquals("A", service.lookupReceipt(100L, 10L, "key").orderId());
        when(store.reserve(any(), eq("key"), any(), anyString(), anyLong()))
                .thenReturn(new ReserveResult(ReserveOutcome.REPLAY, "B", ReservationState.QUARANTINED,
                        1L, 1, 1, 1L, 0, 0, 8L));
        assertEquals("A", service.purchase(activity(), message("C", 10L), "key", Duration.ofMinutes(5), 0L).orderId());
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "key")).thenReturn(R.ok(null));
        assertThrows(AdmissionBackpressureException.class, () -> service.lookupReceipt(100L, 10L, "key"));
        verify(kafkaTemplate, never()).send(anyString(), anyInt(), anyString(), any());
    }

    @Test
    void refusesWrongPartitionAndProtectionLossDuringSend() {
        when(store.reserve(any(), eq("key"), any(), anyString(), anyLong()))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "A", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any()))
                .thenReturn(CompletableFuture.completedFuture(ackedSend(properties.topic(), 1, 7L)))
                .thenAnswer(call -> {
                    when(protectionGuard.isProtected()).thenReturn(false);
                    return CompletableFuture.completedFuture(ackedSend(properties.topic(), 0, 8L));
                });
        for (int attempt = 0; attempt < 2; attempt++) {
            assertEquals(SeckillReceipt.State.PENDING_CONFIRMATION,
                    service.purchase(activity(), message("A", 10L), "key", Duration.ofMinutes(5), 0L).state());
        }
        verify(store, never()).markAcked(anyLong(), anyLong(), anyString(), anyString(),
                anyLong(), anyInt(), anyInt(), anyInt(), anyLong(), any());
    }

    @Test
    void priorQuarantineIsNotEvidenceThatTheNextAllocationLost() {
        var indexed = mock(FenceArbiter.class);
        when(indexed.arbitrate(eq(100L), eq("NEW"), eq(10L), eq("new-key"),
                eq(1L), eq(1), eq(2), eq(0), eq(9L), any())).thenAnswer(call -> {
                    Predicate<CommittedEntry> released = call.getArgument(9);
                    var prior = new CommittedEntry(100L, "OLD", 10L, "old-key", 1L, 1, 1, 1L, 0, 7L);
                    assertThrows(IllegalStateException.class, () -> released.test(prior));
                    return ArbitrationResult.unknown("RELEASE_CHECK_UNAVAILABLE");
                });
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "old-key"))
                .thenReturn(R.ok(new KafkaDurableReceiptView("OLD", "QUARANTINED", 1L, 1, 1, 0, 7L, "CONFLICT")));
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "new-key"))
                .thenReturn(R.ok(new KafkaDurableReceiptView("NEW", "CREATED", 1L, 1, 2, 0, 9L, null)));
        when(store.reserve(any(), eq("new-key"), any(), anyString(), anyLong()))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "NEW", ReservationState.RESERVED_PENDING,
                        1L, 1, 2, 2L, 0, -1, -1L));
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any()))
                .thenReturn(CompletableFuture.completedFuture(ackedSend(properties.topic(), 0, 9L)));
        SeckillReceipt receipt = createService(indexed).purchase(
                activity(), message("NEW", 10L), "new-key", Duration.ofMinutes(5), 0L);
        assertEquals(SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED, receipt.state());
        assertEquals("NEW", receipt.orderId());
        verify(store, never()).markQuarantined(anyLong(), anyLong(), anyString(), anyString(),
                anyLong(), anyInt(), anyInt(), anyString());
    }

    @Test
    void recordsBoundedPurchaseAndLookupStagesWithSeparateFlows() {
        var observedFlows = new java.util.ArrayList<AdmissionFlow>();
        FlowAwareFenceArbiter flowArbiter = new FlowAwareFenceArbiter() {
            @Override
            public long syncAndGetMaxSeq(long activityId) {
                return 0L;
            }

            @Override
            public ArbitrationResult arbitrate(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version, int partition, long offset,
                    Predicate<CommittedEntry> releasedChecker) {
                return ArbitrationResult.winner(partition, offset, orderId);
            }

            @Override
            public ArbitrationResult arbitrate(
                    AdmissionFlow flow, long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version, int partition, long offset,
                    Predicate<CommittedEntry> releasedChecker) {
                observedFlows.add(flow);
                return ArbitrationResult.winner(partition, offset, orderId);
            }

            @Override
            public ArbitrationResult inspectExisting(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version,
                    Predicate<CommittedEntry> releasedChecker) {
                return ArbitrationResult.notFound("NONE");
            }

            @Override
            public ArbitrationResult inspectExisting(
                    AdmissionFlow flow, long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version,
                    Predicate<CommittedEntry> releasedChecker) {
                observedFlows.add(flow);
                return ArbitrationResult.notFound("NONE");
            }
        };
        var svc = createService(flowArbiter);
        when(store.reserve(any(), eq("req-s1"), any(), eq("run-id-1"), eq(0L)))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "ORD-S1", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));
        when(protectionGuard.orderPartition(100L)).thenReturn(0);
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any()))
                .thenReturn(CompletableFuture.completedFuture(ackedSend(properties.topic(), 0, 11L)));
        when(store.markAcked(eq(100L), eq(10L), eq("req-s1"), eq("ORD-S1"),
                eq(1L), eq(1), eq(1), eq(0), eq(11L), any())).thenReturn("OK");

        SeckillReceipt bought = svc.purchase(activity(), message("ORD-S1", 10L), "req-s1", Duration.ofMinutes(5), 0L);
        assertEquals(SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED, bought.state());

        when(store.findRequest(100L, 10L, "req-s1"))
                .thenReturn(new RequestRecord("ORD-S1", ReservationState.KAFKA_ACKED, 1L, 1, 1, 1L, 0, 11L));
        SeckillReceipt checked = svc.lookupReceipt(100L, 10L, "req-s1");
        assertEquals(SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED, checked.state());

        assertEquals(java.util.List.of(AdmissionFlow.PURCHASE, AdmissionFlow.LOOKUP), observedFlows);
        assertEquals(1L, registry.get("mall.seckill.kafka_durable.ack.latency").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "redis_run_id", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "min_seq_seed_rpc", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "redis_reserve", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "redis_signed_payload", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "kafka_produce", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "redis_mark_acked", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_redis", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "ok").timer().count());
    }

    @Test
    void recordsErrorOutcomeWhenKafkaProduceFailsWithoutIncrementingAckLatency() {
        when(store.reserve(any(), eq("req-err"), any(), eq("run-id-1"), eq(0L)))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "ORD-ERR", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));
        when(protectionGuard.orderPartition(100L)).thenReturn(0);
        when(kafkaTemplate.send(eq(properties.topic()), eq(0), eq("100"), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

        SeckillReceipt receipt = service.purchase(activity(), message("ORD-ERR", 10L), "req-err", Duration.ofMinutes(5), 0L);

        assertEquals(SeckillReceipt.State.PENDING_CONFIRMATION, receipt.state());
        assertEquals(0L, registry.get("mall.seckill.kafka_durable.ack.latency").timer().count());
        assertEquals(0L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "kafka_produce", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "kafka_produce", "outcome", "error").timer().count());
    }

    @Test
    void purchaseLookupAndExternalLookupStayIsolatedAndRpcTimingRecordsOncePerCall() {
        when(store.findRequest(100L, 10L, "k-p"))
                .thenReturn(new RequestRecord("ORD-P", ReservationState.KAFKA_ACKED, 1L, 1, 1, 1L, 0, 3L));
        when(store.findRequest(100L, 10L, "k-l"))
                .thenThrow(new RedisConnectionFailureException("redis down"));
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "k-l"))
                .thenThrow(new com.mall.common.exception.BizException(com.mall.common.ResultCode.SYSTEM_ERROR, "rpc biz error"));

        service.lookupReceiptForPurchase(100L, 10L, "k-p");
        assertThrows(com.mall.common.exception.BizException.class, () -> service.lookupReceipt(100L, 10L, "k-l"));

        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "lookup_redis", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "lookup_order_rpc", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_redis", "outcome", "error").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "error").timer().count());
        assertEquals(0L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "ok").timer().count());

        @SuppressWarnings("unchecked")
        R<KafkaDurableReceiptView> brokenPayload = mock(R.class);
        when(brokenPayload.isSuccess()).thenReturn(true);
        when(brokenPayload.getData()).thenThrow(new IllegalStateException("bad response body"));
        when(store.findRequest(100L, 10L, "k-parse")).thenReturn(null);
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "k-parse")).thenReturn(brokenPayload);

        service.lookupReceipt(100L, 10L, "k-parse");
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "error").timer().count());
    }

    @Test
    void enrichAndSignFailureRecordsErrorAndStopsBeforeKafkaSend() {
        when(store.reserve(any(), eq("req-sign-fail"), any(), eq("run-id-1"), eq(0L)))
                .thenReturn(new ReserveResult(ReserveOutcome.RESERVED, "", ReservationState.RESERVED_PENDING,
                        1L, 1, 1, 1L, 0, -1, -1L));

        assertThrows(IllegalArgumentException.class, () ->
                service.purchase(activity(), message("", 10L), "req-sign-fail", Duration.ofMinutes(5), 0L));

        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "redis_signed_payload", "outcome", "error").timer().count());
        assertEquals(0L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "redis_signed_payload", "outcome", "ok").timer().count());
        verify(kafkaTemplate, never()).send(anyString(), anyInt(), anyString(), any());
    }

    @Test
    void lookupDbReceiptRethrowsSameBackpressureWithoutArbitrationAndHandlesIsSuccessFailure() {
        var spyArbiter = mock(FenceArbiter.class);
        var svc = createService(spyArbiter);
        var backpressure = new AdmissionBackpressureException();
        when(store.findRequest(100L, 10L, "k-bp"))
                .thenReturn(new RequestRecord("ORD-BP", ReservationState.KAFKA_ACKED, 1L, 1, 1, 1L, 0, 5L));
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "k-bp")).thenThrow(backpressure);

        AdmissionBackpressureException thrown = assertThrows(
                AdmissionBackpressureException.class, () -> svc.lookupReceipt(100L, 10L, "k-bp"));
        org.junit.jupiter.api.Assertions.assertSame(backpressure, thrown);
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "error").timer().count());
        assertEquals(0L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "ok").timer().count());
        verify(spyArbiter, never()).arbitrate(anyLong(), anyString(), anyLong(), anyString(),
                anyLong(), anyInt(), anyInt(), anyInt(), anyLong(), any());

        @SuppressWarnings("unchecked")
        R<KafkaDurableReceiptView> badSuccess = mock(R.class);
        when(badSuccess.isSuccess()).thenThrow(new IllegalStateException("corrupt flag"));
        when(store.findRequest(100L, 10L, "k-flag")).thenReturn(null);
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "k-flag")).thenReturn(badSuccess);
        org.junit.jupiter.api.Assertions.assertNull(svc.lookupReceipt(100L, 10L, "k-flag"));
        assertEquals(2L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "error").timer().count());
        assertEquals(0L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "ok").timer().count());

        when(store.findRequest(100L, 10L, "k-biz")).thenReturn(null);
        when(orderFeignClient.findKafkaDurableReceipt(100L, 10L, "k-biz"))
                .thenThrow(new com.mall.common.exception.BizException(com.mall.common.ResultCode.SYSTEM_ERROR, "non-propagated"));
        org.junit.jupiter.api.Assertions.assertNull(svc.lookupReceipt(100L, 10L, "k-biz"));
        assertEquals(3L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "lookup_order_rpc", "outcome", "error").timer().count());
    }
}
