package com.mall.seckill.service;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.exception.AdmissionBackpressureException;
import com.mall.common.exception.BizException;
import com.mall.common.message.KafkaDurableReceiptView;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.KafkaDurableReservationStore.RequestRecord;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationSnapshot;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationState;
import com.mall.common.seckill.KafkaDurableReservationStore.ReserveOutcome;
import com.mall.common.seckill.KafkaDurableReservationStore.ReserveResult;
import com.mall.common.trace.LocalTracing;
import com.mall.common.trace.TraceOperation;
import com.mall.seckill.config.KafkaDurableProperties;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.service.KafkaDurableFenceFollower.ArbitrationOutcome;
import com.mall.seckill.service.KafkaDurableFenceFollower.ArbitrationResult;
import com.mall.seckill.service.KafkaDurableFenceFollower.CommittedEntry;
import com.mall.seckill.service.KafkaDurableFenceFollower.FenceArbiter;
import com.mall.seckill.service.KafkaDurableFenceFollower.FlowAwareFenceArbiter;
import com.mall.seckill.service.KafkaDurableMetrics.AdmissionFlow;
import com.mall.seckill.service.KafkaDurableMetrics.AdmissionStage;
import com.mall.seckill.service.KafkaDurableMetrics.StageOutcome;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Service
@ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
public class KafkaDurableAdmissionService {

    private static final long RECOVERY_BACKOFF_MILLIS = 5_000L;

    private final KafkaDurableReservationStore store;
    private final KafkaDurableProtectionGuard protectionGuard;
    private final FenceArbiter fenceArbiter;
    private final KafkaDurableProperties properties;
    private final KafkaDurableMetrics durableMetrics;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final InternalServiceKey internalServiceKey;
    private final OrderFeignClient orderFeignClient;
    private final SeckillSoldOutGate soldOutGate;
    private final SkuSales skus;
    private final AdmissionBacklog backlog;
    private final BusinessMetrics businessMetrics;
    private final ConcurrentHashMap<Long, AtomicLong> maxSeenSeq = new ConcurrentHashMap<>();
    private final boolean checkServingNode;
    private LocalTracing tracing;

    @Autowired(required = false)
    void setTracing(LocalTracing tracing) {
        this.tracing = tracing;
    }

    @Autowired
    public KafkaDurableAdmissionService(
            KafkaDurableReservationStore store,
            KafkaDurableProtectionGuard protectionGuard,
            KafkaDurableFenceFollower fenceFollower,
            KafkaDurableProperties properties,
            KafkaDurableMetrics durableMetrics,
            @Qualifier("kafkaDurableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            InternalServiceKey internalServiceKey,
            OrderFeignClient orderFeignClient,
            SeckillSoldOutGate soldOutGate,
            SkuSales skus,
            AdmissionBacklog backlog,
            BusinessMetrics businessMetrics,
            @Value("${mall.seckill.kafka-durable.check-serving-node:false}") boolean checkServingNode) {
        this(store, protectionGuard, fenceFollower.asArbiter(), properties, durableMetrics, kafkaTemplate,
                internalServiceKey, orderFeignClient, soldOutGate, skus, backlog, businessMetrics, checkServingNode);
    }

    public KafkaDurableAdmissionService(
            KafkaDurableReservationStore store,
            KafkaDurableProtectionGuard protectionGuard,
            FenceArbiter fenceArbiter,
            KafkaDurableProperties properties,
            KafkaDurableMetrics durableMetrics,
            KafkaTemplate<String, Object> kafkaTemplate,
            InternalServiceKey internalServiceKey,
            OrderFeignClient orderFeignClient,
            SeckillSoldOutGate soldOutGate,
            SkuSales skus,
            AdmissionBacklog backlog,
            BusinessMetrics businessMetrics,
            boolean checkServingNode) {
        this.checkServingNode = checkServingNode;
        this.store = store;
        this.protectionGuard = protectionGuard;
        this.fenceArbiter = fenceArbiter;
        this.properties = properties;
        this.durableMetrics = durableMetrics;
        this.kafkaTemplate = kafkaTemplate;
        this.internalServiceKey = internalServiceKey;
        this.orderFeignClient = orderFeignClient;
        this.soldOutGate = soldOutGate;
        this.skus = skus;
        this.backlog = backlog;
        this.businessMetrics = businessMetrics;
    }

    public SeckillReceipt purchase(
            SeckillActivity activity,
            SeckillOrderMessage message,
            String requestId,
            Duration receiptTtl,
            long startNanos) {
        if (requestId == null || requestId.isBlank()) {
            throw new BizException(ResultCode.PARAM_ERROR, "redis-kafka-durable 模式必须提供 Idempotency-Key");
        }
        long activityId = message.getActivityId();
        long userId = message.getUserId();

        if (backlog.draining()) {
            SeckillReceipt existing = lookupExistingTerminalOrAccepted(activityId, userId, requestId);
            if (existing != null) {
                return existing;
            }
            backlog.recordRejection();
            businessMetrics.recordRejected();
            throw new AdmissionBackpressureException();
        }

        if (!protectionGuard.isProtected()) {
            SeckillReceipt existing = lookupExistingTerminalOrAccepted(activityId, userId, requestId);
            if (existing != null) {
                return existing;
            }
            durableMetrics.record("protection_blocked");
            businessMetrics.recordRejected();
            throw new AdmissionBackpressureException();
        }

        int lanes = protectionGuard.activityPartitions();
        if (lanes > 1 ? soldOutGate.isSoldOut(activityId, KafkaDurablePartitioning.buyerLane(userId, lanes))
                : soldOutGate.isSoldOut(activityId)) {
            SeckillReceipt existing = lookupReceipt(activityId, userId, requestId, AdmissionFlow.PURCHASE);
            if (existing != null) {
                return existing;
            }
            durableMetrics.record("sold_out");
            businessMetrics.recordSoldOut();
            throw new BizException(ResultCode.SECKILL_SOLD_OUT);
        }

        message.setMerchantId(skus.merchantId(message.getProductCode()));
        message.setProducerSendMillis(System.currentTimeMillis());
        message.setRequestKey(requestId);
        message.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
        message.setDurableAdmission(false);
        message.setReservationTracked(false);

        String liveRunId;
        long minSeq;
        ReserveResult reserved;
        try {
            liveRunId = checkServingNode ? null : readServerRunId();
            minSeq = resolveAuthoritativeMinSeq(activityId);
            reserved = reserveInRedis(message, requestId, receiptTtl, liveRunId, minSeq);
        } catch (DataAccessException | IllegalStateException unavailable) {
            SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, false, AdmissionFlow.PURCHASE);
            if (persisted != null) {
                return persisted;
            }
            durableMetrics.record("paused_blocked");
            businessMetrics.recordRejected();
            throw new AdmissionBackpressureException();
        }

        return handleReserveResult(activityId, userId, requestId, message, reserved, startNanos);
    }

    private String readServerRunId() {
        long started = System.nanoTime();
        try {
            String runId = store.currentServerRunId();
            durableMetrics.recordStageNanos(
                    AdmissionFlow.PURCHASE, AdmissionStage.REDIS_RUN_ID, StageOutcome.OK, System.nanoTime() - started);
            return runId;
        } catch (RuntimeException failure) {
            durableMetrics.recordStageNanos(
                    AdmissionFlow.PURCHASE, AdmissionStage.REDIS_RUN_ID, StageOutcome.ERROR, System.nanoTime() - started);
            throw failure;
        }
    }

    private ReserveResult reserveInRedis(
            SeckillOrderMessage message,
            String requestId,
            Duration receiptTtl,
            String liveRunId,
            long minSeq) {
        long started = System.nanoTime();
        try {
            int lanes = protectionGuard.activityPartitions();
            ReserveResult result;
            if (checkServingNode) {
                result = store.reserveOnServingNode(message, requestId, receiptTtl, minSeq, lanes);
            } else if (lanes > 1) {
                result = store.reserve(message, requestId, receiptTtl, liveRunId, minSeq, lanes);
            } else {
                result = store.reserve(message, requestId, receiptTtl, liveRunId, minSeq);
            }
            durableMetrics.recordStageNanos(
                    AdmissionFlow.PURCHASE, AdmissionStage.REDIS_RESERVE, StageOutcome.OK, System.nanoTime() - started);
            return result;
        } catch (RuntimeException failure) {
            durableMetrics.recordStageNanos(
                    AdmissionFlow.PURCHASE, AdmissionStage.REDIS_RESERVE, StageOutcome.ERROR, System.nanoTime() - started);
            throw failure;
        }
    }

    private SeckillReceipt handleReserveResult(
            long activityId,
            long userId,
            String requestId,
            SeckillOrderMessage message,
            ReserveResult reserved,
            long startNanos) {
        ReserveOutcome outcome = reserved.outcome();
        if (outcome == ReserveOutcome.RESERVED) {
            advanceMinSeq(activityId, reserved.seq());
            long signStart = System.nanoTime();
            try {
                enrichAndSign(message, reserved.epoch(), reserved.slot(), reserved.version(), reserved.seq(), reserved.bucket());
            } catch (RuntimeException failure) {
                durableMetrics.recordStageNanos(
                        AdmissionFlow.PURCHASE, AdmissionStage.REDIS_SIGNED_PAYLOAD, StageOutcome.ERROR, System.nanoTime() - signStart);
                throw failure;
            }
            try {
                store.updateSignedPayload(activityId, message.getOrderId(), message);
                durableMetrics.recordStageNanos(
                        AdmissionFlow.PURCHASE, AdmissionStage.REDIS_SIGNED_PAYLOAD, StageOutcome.OK, System.nanoTime() - signStart);
            } catch (RuntimeException failure) {
                durableMetrics.recordStageNanos(
                        AdmissionFlow.PURCHASE, AdmissionStage.REDIS_SIGNED_PAYLOAD, StageOutcome.ERROR, System.nanoTime() - signStart);
                log.warn("Unable to persist signed payload in Redis before Kafka send activityId={} orderId={}",
                        activityId, message.getOrderId(), failure);
            }
            return sendAndConfirm(activityId, userId, requestId, message, startNanos, "accepted", AdmissionFlow.PURCHASE);
        }
        if (outcome == ReserveOutcome.REPLAY) {
            advanceMinSeq(activityId, reserved.seq());
            return handleReplay(activityId, userId, requestId, reserved, startNanos);
        }
        if (outcome == ReserveOutcome.SOLD_OUT) {
            int lanes = protectionGuard.activityPartitions();
            if (lanes > 1) {
                soldOutGate.markSoldOut(activityId, KafkaDurablePartitioning.buyerLane(userId, lanes));
            } else {
                soldOutGate.markSoldOut(activityId);
            }
            durableMetrics.record("sold_out");
            businessMetrics.recordSoldOut();
            throw new BizException(ResultCode.SECKILL_SOLD_OUT);
        }
        if (outcome == ReserveOutcome.DUPLICATE) {
            durableMetrics.record("duplicate");
            businessMetrics.recordRejected();
            throw new BizException(ResultCode.SECKILL_DUPLICATE);
        }
        if (outcome == ReserveOutcome.NOT_ACTIVE) {
            SeckillReceipt existing = lookupReceipt(activityId, userId, requestId, AdmissionFlow.PURCHASE);
            if (existing != null) {
                return existing;
            }
            businessMetrics.recordRejected();
            throw new BizException(ResultCode.SECKILL_NOT_STARTED);
        }
        if (outcome == ReserveOutcome.FENCE_MISMATCH) {
            durableMetrics.record("fence_mismatch");
            businessMetrics.recordRejected();
            SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, false, AdmissionFlow.PURCHASE);
            if (persisted != null) {
                return persisted;
            }
            throw new AdmissionBackpressureException();
        }
        durableMetrics.record("paused_blocked");
        businessMetrics.recordRejected();
        SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, false, AdmissionFlow.PURCHASE);
        if (persisted != null) {
            return persisted;
        }
        throw new AdmissionBackpressureException();
    }

    private SeckillReceipt handleReplay(
            long activityId,
            long userId,
            String requestId,
            ReserveResult replay,
            long startNanos) {
        ReservationState state = replay.state();
        String orderId = replay.orderId();
        String token = validToken(replay.epoch(), replay.slot(), replay.version());
        if (state == ReservationState.KAFKA_ACKED || state == ReservationState.ORDER_CREATED) {
            durableMetrics.record("replay_acked");
            return confirmAuthoritativeReceipt(
                    activityId, userId, requestId, orderId,
                    replay.epoch(), replay.slot(), replay.version(),
                    replay.partition(), replay.offset(), token, AdmissionFlow.PURCHASE);
        }
        if (state == ReservationState.RELEASED) {
            durableMetrics.record("cancelled_replay");
            return SeckillReceipt.released(orderId, replay.partition(), replay.offset(), token);
        }
        if (state == ReservationState.QUARANTINED) {
            return resolveQuarantinedRequest(activityId, userId, requestId, AdmissionFlow.PURCHASE);
        }
        ReservationSnapshot snapshot = store.findReservation(activityId, orderId);
        if (snapshot == null || snapshot.message() == null) {
            SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, false, AdmissionFlow.PURCHASE);
            if (persisted != null) {
                return persisted;
            }
            durableMetrics.record("replay_pending");
            return SeckillReceipt.pendingConfirmation(orderId);
        }
        ArbitrationResult existing = inspectExistingWithFlow(
                AdmissionFlow.PURCHASE,
                activityId, orderId, userId, requestId,
                snapshot.epoch(), snapshot.slot(), snapshot.version());
        if (existing.outcome() == ArbitrationOutcome.CONFLICT_LOSER) {
            quarantineConflictInRedis(activityId, userId, requestId, orderId,
                    snapshot.epoch(), snapshot.slot(), snapshot.version(), existing.reason(), AdmissionFlow.PURCHASE);
            businessMetrics.recordRejected();
            throw new AdmissionBackpressureException();
        }
        if (existing.outcome() == ArbitrationOutcome.UNKNOWN) {
            durableMetrics.record("replay_pending");
            return SeckillReceipt.pendingConfirmation(orderId);
        }
        SeckillOrderMessage original = snapshot.message();
        original.setOrderId(orderId);
        original.setUserId(userId);
        original.setActivityId(activityId);
        original.setRequestKey(requestId);
        enrichAndSign(original, snapshot.epoch(), snapshot.slot(), snapshot.version(), snapshot.seq(), snapshot.bucket());
        if (existing.outcome() == ArbitrationOutcome.WINNER) {
            return finalizeWinnerAck(
                    activityId, userId, requestId, original,
                    existing.canonicalPartition(), existing.canonicalOffset(),
                    startNanos, "replay_acked", AdmissionFlow.PURCHASE);
        }
        return sendAndConfirm(activityId, userId, requestId, original, startNanos, "replay_acked", AdmissionFlow.PURCHASE);
    }

    SeckillReceipt sendAndConfirm(
            long activityId,
            long userId,
            String requestId,
            SeckillOrderMessage message,
            long startNanos,
            String successMetric) {
        return sendAndConfirm(activityId, userId, requestId, message, startNanos, successMetric, AdmissionFlow.PURCHASE);
    }

    private SeckillReceipt sendAndConfirm(
            long activityId,
            long userId,
            String requestId,
            SeckillOrderMessage message,
            long startNanos,
            String successMetric,
            AdmissionFlow flow) {
        if (!protectionGuard.isProtected()) {
            durableMetrics.record("protection_blocked");
            return SeckillReceipt.pendingConfirmation(message.getOrderId());
        }
        long ackStart = System.nanoTime();
        RecordMetadata metadata;
        try (var attempt = tracing == null ? TraceOperation.DISABLED : tracing.send()) {
            int partition = protectionGuard.activityPartitions() > 1
                    ? protectionGuard.orderPartition(activityId, userId)
                    : protectionGuard.orderPartition(activityId);
            SendResult<String, Object> result = kafkaTemplate
                    .send(properties.topic(), partition, Long.toString(activityId), message)
                    .get(properties.ackTimeout().toMillis(), TimeUnit.MILLISECONDS);
            metadata = result == null ? null : result.getRecordMetadata();
            if (metadata == null || !properties.topic().equals(metadata.topic()) || metadata.partition() != partition
                    || !metadata.hasOffset() || metadata.offset() < 0L) {
                throw new IllegalStateException("Kafka send completed without authoritative partition/offset");
            }
            attempt.completed();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            durableMetrics.recordStageNanos(flow, AdmissionStage.KAFKA_PRODUCE, StageOutcome.ERROR, System.nanoTime() - ackStart);
            durableMetrics.record("pending_unknown");
            return SeckillReceipt.pendingConfirmation(message.getOrderId());
        } catch (TimeoutException | ExecutionException | RuntimeException failure) {
            durableMetrics.recordStageNanos(flow, AdmissionStage.KAFKA_PRODUCE, StageOutcome.ERROR, System.nanoTime() - ackStart);
            log.warn("Kafka durable send unconfirmed; keeping reservation pending activityId={} orderId={}",
                    activityId, message.getOrderId(), failure);
            durableMetrics.record("pending_unknown");
            return SeckillReceipt.pendingConfirmation(message.getOrderId());
        }

        long ackNanos = System.nanoTime() - ackStart;
        durableMetrics.recordAckNanos(ackNanos);
        durableMetrics.recordStageNanos(flow, AdmissionStage.KAFKA_PRODUCE, StageOutcome.OK, ackNanos);
        ArbitrationResult arbitration = arbitrateWithFlow(
                flow,
                activityId,
                message.getOrderId(),
                userId,
                requestId,
                message.getAdmissionEpoch(),
                message.getAllocationSlot(),
                message.getAllocationVersion(),
                metadata.partition(),
                metadata.offset());
        if (arbitration.outcome() == ArbitrationOutcome.CONFLICT_LOSER) {
            quarantineConflictInRedis(
                    activityId, userId, requestId, message.getOrderId(),
                    message.getAdmissionEpoch(), message.getAllocationSlot(), message.getAllocationVersion(),
                    arbitration.reason(), flow);
            businessMetrics.recordRejected();
            throw new AdmissionBackpressureException();
        }
        if (arbitration.outcome() != ArbitrationOutcome.WINNER) {
            SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, false, flow);
            if (persisted != null) {
                return persisted;
            }
            durableMetrics.record("pending_unknown");
            return SeckillReceipt.pendingConfirmation(message.getOrderId());
        }
        return finalizeWinnerAck(
                activityId, userId, requestId, message,
                arbitration.canonicalPartition(), arbitration.canonicalOffset(),
                startNanos, successMetric, flow);
    }

    private SeckillReceipt finalizeWinnerAck(
            long activityId,
            long userId,
            String requestId,
            SeckillOrderMessage message,
            int partition,
            long offset,
            long startNanos,
            String successMetric,
            AdmissionFlow flow) {
        int expectedPartition = protectionGuard.activityPartitions() > 1
                ? protectionGuard.orderPartition(activityId, userId)
                : protectionGuard.orderPartition(activityId);
        if (!protectionGuard.isProtected() || partition != expectedPartition) {
            durableMetrics.record("pending_unknown");
            return SeckillReceipt.pendingConfirmation(message.getOrderId());
        }
        long markStart = System.nanoTime();
        String ackStatus;
        StageOutcome markOutcome = StageOutcome.ERROR;
        try {
            ackStatus = store.markAcked(
                    activityId,
                    userId,
                    requestId,
                    message.getOrderId(),
                    message.getAdmissionEpoch(),
                    message.getAllocationSlot(),
                    message.getAllocationVersion(),
                    partition,
                    offset,
                    message);
            if ("OK".equals(ackStatus) || "ORDER_CREATED".equals(ackStatus) || "RELEASED".equals(ackStatus)) {
                markOutcome = StageOutcome.OK;
            }
        } catch (RuntimeException redisFailure) {
            durableMetrics.record("redis_mark_acked_failed");
            log.warn("Kafka ACK succeeded but Redis mark_acked failed activityId={} orderId={} partition={} offset={}",
                    activityId, message.getOrderId(), partition, offset, redisFailure);
            ackStatus = "ERR";
        }
        durableMetrics.recordStageNanos(flow, AdmissionStage.REDIS_MARK_ACKED, markOutcome, System.nanoTime() - markStart);
        String token = allocationToken(
                message.getAdmissionEpoch(), message.getAllocationSlot(), message.getAllocationVersion());
        if ("RELEASED".equals(ackStatus)) {
            durableMetrics.record("cancelled_replay");
            return SeckillReceipt.released(message.getOrderId(), partition, offset, token);
        }
        if ("QUARANTINED".equals(ackStatus)) {
            throw new AdmissionBackpressureException();
        }
        if ("OK".equals(ackStatus) || "ORDER_CREATED".equals(ackStatus)) {
            durableMetrics.record(successMetric);
            businessMetrics.recordSuccess();
            businessMetrics.recordLatency(Duration.ofNanos(System.nanoTime() - startNanos));
            return SeckillReceipt.kafkaDurableAccepted(message.getOrderId(), partition, offset, token);
        }
        pauseActivitySafely(activityId);
        durableMetrics.record("redis_mark_acked_diverged");
        SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, false, flow);
        if (persisted != null) {
            return persisted;
        }
        return SeckillReceipt.pendingConfirmation(message.getOrderId());
    }

    public boolean recoverPendingOrder(long activityId, String orderId, long nowMillis) {
        if (!protectionGuard.isProtected()) {
            return false;
        }
        ReservationSnapshot snapshot = store.findReservation(activityId, orderId);
        if (snapshot == null || snapshot.state() != ReservationState.RESERVED_PENDING || snapshot.message() == null) {
            return false;
        }
        ArbitrationResult existing = inspectExistingWithFlow(
                AdmissionFlow.RECOVERY,
                activityId, orderId, snapshot.userId(), snapshot.requestKey(),
                snapshot.epoch(), snapshot.slot(), snapshot.version());
        if (existing.outcome() == ArbitrationOutcome.CONFLICT_LOSER) {
            quarantineConflictInRedis(
                    activityId, snapshot.userId(), snapshot.requestKey(), orderId,
                    snapshot.epoch(), snapshot.slot(), snapshot.version(), existing.reason(), AdmissionFlow.RECOVERY);
            return false;
        }
        try {
            if (existing.outcome() == ArbitrationOutcome.UNKNOWN) {
                SeckillReceipt persisted = lookupDbReceipt(
                        activityId, snapshot.userId(), snapshot.requestKey(), false, AdmissionFlow.RECOVERY);
                if (persisted != null && orderId.equals(persisted.orderId())
                        && persisted.state() == SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED
                        && allocationToken(snapshot.epoch(), snapshot.slot(), snapshot.version()).equals(persisted.allocationToken())) {
                    String result = store.complete(activityId, snapshot.userId(), snapshot.requestKey(), orderId,
                            snapshot.epoch(), snapshot.slot(), snapshot.version());
                    if ("OK".equals(result)) {
                        return true;
                    }
                }
                store.deferDue(activityId, orderId, nowMillis + RECOVERY_BACKOFF_MILLIS);
                durableMetrics.record("recovery_failed");
                return false;
            }
            SeckillOrderMessage message = snapshot.message();
            message.setOrderId(orderId);
            message.setUserId(snapshot.userId());
            message.setActivityId(activityId);
            message.setRequestKey(snapshot.requestKey());
            enrichAndSign(message, snapshot.epoch(), snapshot.slot(), snapshot.version(), snapshot.seq(), snapshot.bucket());
            SeckillReceipt receipt;
            if (existing.outcome() == ArbitrationOutcome.WINNER) {
                receipt = finalizeWinnerAck(
                        activityId, snapshot.userId(), snapshot.requestKey(), message,
                        existing.canonicalPartition(), existing.canonicalOffset(),
                        System.nanoTime(), "recovered_ack", AdmissionFlow.RECOVERY);
            } else {
                receipt = sendAndConfirm(
                        activityId, snapshot.userId(), snapshot.requestKey(), message,
                        System.nanoTime(), "recovered_ack", AdmissionFlow.RECOVERY);
            }
            if (receipt.state() == SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED
                    || receipt.state() == SeckillReceipt.State.RELEASED) {
                return true;
            }
            store.deferDue(activityId, orderId, nowMillis + RECOVERY_BACKOFF_MILLIS);
            durableMetrics.record("recovery_failed");
            return false;
        } catch (AdmissionBackpressureException conflict) {
            return false;
        } catch (RuntimeException failure) {
            log.warn("Kafka durable pending order recovery retry deferred activityId={} orderId={}",
                    activityId, orderId, failure);
            store.deferDue(activityId, orderId, nowMillis + RECOVERY_BACKOFF_MILLIS);
            durableMetrics.record("recovery_failed");
            return false;
        }
    }

    public SeckillReceipt lookupReceipt(long activityId, long userId, String requestId) {
        return lookupReceipt(activityId, userId, requestId, AdmissionFlow.LOOKUP);
    }

    public SeckillReceipt lookupReceiptForPurchase(long activityId, long userId, String requestId) {
        return lookupReceipt(activityId, userId, requestId, AdmissionFlow.PURCHASE);
    }

    private SeckillReceipt lookupReceipt(long activityId, long userId, String requestId, AdmissionFlow flow) {
        RequestRecord redisRecord = null;
        RuntimeException redisFailure = null;
        long redisStart = System.nanoTime();
        try {
            redisRecord = store.findRequest(activityId, userId, requestId);
            durableMetrics.recordStageNanos(flow, AdmissionStage.LOOKUP_REDIS, StageOutcome.OK, System.nanoTime() - redisStart);
        } catch (RuntimeException failure) {
            durableMetrics.recordStageNanos(flow, AdmissionStage.LOOKUP_REDIS, StageOutcome.ERROR, System.nanoTime() - redisStart);
            redisFailure = failure;
        }
        if (redisRecord != null) {
            String token = validToken(redisRecord.epoch(), redisRecord.slot(), redisRecord.version());
            if (redisRecord.state() == ReservationState.QUARANTINED) {
                return resolveQuarantinedRequest(activityId, userId, requestId, flow);
            }
            if (redisRecord.state() == ReservationState.KAFKA_ACKED
                    || redisRecord.state() == ReservationState.ORDER_CREATED) {
                return confirmAuthoritativeReceipt(
                        activityId, userId, requestId, redisRecord.orderId(),
                        redisRecord.epoch(), redisRecord.slot(), redisRecord.version(),
                        redisRecord.partition(), redisRecord.offset(), token, flow);
            }
            if (redisRecord.state() == ReservationState.RELEASED) {
                if (redisRecord.partition() >= 0 && redisRecord.offset() >= 0L) {
                    return SeckillReceipt.released(
                            redisRecord.orderId(), redisRecord.partition(), redisRecord.offset(), token);
                }
                SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, false, flow);
                return persisted != null
                        ? persisted
                        : SeckillReceipt.released(redisRecord.orderId(), null, null, token);
            }
            if (redisRecord.state() == ReservationState.RESERVED_PENDING) {
                SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, false, flow);
                if (persisted != null) {
                    return persisted;
                }
                return SeckillReceipt.pendingConfirmation(redisRecord.orderId());
            }
        }
        SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, redisFailure != null, flow);
        if (persisted != null) {
            durableMetrics.record("lookup_db_fallback");
            return persisted;
        }
        if (redisFailure != null) {
            durableMetrics.record("lookup_failed");
            throw redisFailure;
        }
        return null;
    }

    private SeckillReceipt resolveQuarantinedRequest(long activityId, long userId, String requestId, AdmissionFlow flow) {
        SeckillReceipt original = lookupDbReceipt(activityId, userId, requestId, false, flow);
        if (original != null) {
            durableMetrics.record("lookup_db_fallback");
            return original;
        }
        durableMetrics.record("paused_blocked");
        throw new AdmissionBackpressureException();
    }

    private SeckillReceipt confirmAuthoritativeReceipt(
            long activityId,
            long userId,
            String requestId,
            String orderId,
            long epoch,
            int slot,
            int version,
            int partition,
            long offset,
            String token,
            AdmissionFlow flow) {
        SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestId, false, flow);
        if (persisted != null) {
            return persisted;
        }
        int expectedPartition = protectionGuard.activityPartitions() > 1
                ? protectionGuard.orderPartition(activityId, userId)
                : protectionGuard.orderPartition(activityId);
        if (partition < 0 || offset < 0L || token == null || partition != expectedPartition) {
            return SeckillReceipt.pendingConfirmation(orderId);
        }
        ArbitrationResult arbitration = arbitrateWithFlow(
                flow,
                activityId, orderId, userId, requestId,
                epoch, slot, version, partition, offset);
        if (arbitration.outcome() == ArbitrationOutcome.WINNER) {
            return SeckillReceipt.kafkaDurableAccepted(
                    orderId, arbitration.canonicalPartition(), arbitration.canonicalOffset(), token);
        }
        if (arbitration.outcome() == ArbitrationOutcome.CONFLICT_LOSER) {
            quarantineConflictInRedis(activityId, userId, requestId, orderId,
                    epoch, slot, version, arbitration.reason(), flow);
            throw new AdmissionBackpressureException();
        }
        return SeckillReceipt.pendingConfirmation(orderId);
    }

    private SeckillReceipt lookupExistingTerminalOrAccepted(long activityId, long userId, String requestId) {
        try {
            SeckillReceipt receipt = lookupReceipt(activityId, userId, requestId, AdmissionFlow.PURCHASE);
            if (receipt == null) {
                return null;
            }
            if (receipt.state() == SeckillReceipt.State.KAFKA_DURABLE_ACCEPTED
                    || receipt.state() == SeckillReceipt.State.RELEASED) {
                return receipt;
            }
            return null;
        } catch (AdmissionBackpressureException quarantined) {
            throw quarantined;
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private SeckillReceipt lookupDbReceipt(
            long activityId,
            long userId,
            String requestId,
            boolean propagateFailure,
            AdmissionFlow flow) {
        R<KafkaDurableReceiptView> response;
        boolean success;
        long rpcStart = System.nanoTime();
        try {
            response = orderFeignClient.findKafkaDurableReceipt(activityId, userId, requestId);
            success = response != null && response.isSuccess();
        } catch (AdmissionBackpressureException quarantined) {
            durableMetrics.recordStageNanos(flow, AdmissionStage.LOOKUP_ORDER_RPC, StageOutcome.ERROR, System.nanoTime() - rpcStart);
            throw quarantined;
        } catch (RuntimeException failure) {
            durableMetrics.recordStageNanos(flow, AdmissionStage.LOOKUP_ORDER_RPC, StageOutcome.ERROR, System.nanoTime() - rpcStart);
            if (propagateFailure) {
                throw failure;
            }
            return null;
        }
        if (!success) {
            durableMetrics.recordStageNanos(flow, AdmissionStage.LOOKUP_ORDER_RPC, StageOutcome.ERROR, System.nanoTime() - rpcStart);
            if (propagateFailure) {
                throw new BizException(ResultCode.SYSTEM_ERROR, "回执查询服务暂不可用");
            }
            return null;
        }
        durableMetrics.recordStageNanos(flow, AdmissionStage.LOOKUP_ORDER_RPC, StageOutcome.OK, System.nanoTime() - rpcStart);
        try {
            KafkaDurableReceiptView view = response.getData();
            if (view == null) {
                return null;
            }
            if ("QUARANTINED".equals(view.state())) {
                throw new AdmissionBackpressureException();
            }
            if ("PENDING".equals(view.state())) {
                return SeckillReceipt.pendingConfirmation(view.orderId());
            }
            String token = validToken(view.admissionEpoch(), view.allocationSlot(), view.allocationVersion());
            if ("RELEASED".equals(view.state())) {
                return SeckillReceipt.released(view.orderId(), view.partition(), view.offset(), token);
            }
            if ("CREATED".equals(view.state())) {
                if (view.partition() != null && view.partition() >= 0
                        && view.offset() != null && view.offset() >= 0L && token != null) {
                    return SeckillReceipt.kafkaDurableAccepted(
                            view.orderId(), view.partition(), view.offset(), token);
                }
                return SeckillReceipt.pendingConfirmation(view.orderId());
            }
            return null;
        } catch (AdmissionBackpressureException quarantined) {
            throw quarantined;
        } catch (RuntimeException failure) {
            if (propagateFailure) {
                throw failure;
            }
            return null;
        }
    }

    private boolean isConfirmedReleasedInDb(CommittedEntry earlier) {
        R<KafkaDurableReceiptView> response = orderFeignClient.findKafkaDurableReceipt(
                earlier.activityId(), earlier.userId(), earlier.requestKey());
        if (response == null || !response.isSuccess()) {
            throw new IllegalStateException("Authoritative order receipt query unavailable");
        }
        KafkaDurableReceiptView view = response.getData();
        if (view == null || !earlier.orderId().equals(view.orderId())
                || !("RELEASED".equals(view.state()) || "CREATED".equals(view.state()))) {
            throw new IllegalStateException("Earlier allocation has no confirmed ownership state");
        }
        return "RELEASED".equals(view.state());
    }

    private void quarantineConflictInRedis(
            long activityId,
            long userId,
            String requestKey,
            String orderId,
            long epoch,
            int slot,
            int version,
            String reason,
            AdmissionFlow flow) {
        try {
            SeckillReceipt persisted = lookupDbReceipt(activityId, userId, requestKey, false, flow);
            if (persisted != null && orderId.equals(persisted.orderId())) {
                pauseActivitySafely(activityId);
                return;
            }
            String outcome = store.markQuarantined(activityId, userId, requestKey, orderId, epoch, slot, version, reason);
            if ("QUARANTINED".equals(outcome)) {
                durableMetrics.record("conflict_quarantined");
            }
        } catch (RuntimeException failure) {
            log.warn("Unable to persist Redis conflict quarantine activityId={} orderId={} reason={}",
                    activityId, orderId, reason, failure);
            pauseActivitySafely(activityId);
        }
    }

    private void pauseActivitySafely(long activityId) {
        try {
            store.pause(activityId);
        } catch (RuntimeException failure) {
            log.warn("Unable to pause activity in Redis activityId={}", activityId, failure);
        }
    }

    public void enrichAndSign(
            SeckillOrderMessage message,
            long epoch,
            int slot,
            int version,
            long seq,
            int bucket) {
        message.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
        message.setAdmissionEpoch(epoch);
        message.setAllocationSlot(slot);
        message.setAllocationVersion(version);
        message.setAllocationSeq(seq);
        message.setStockBucket(bucket);
        String signature = KafkaDurableCredential.sign(
                internalServiceKey.value(),
                message.getActivityId(),
                epoch,
                slot,
                version,
                message.getOrderId(),
                message.getUserId(),
                message.getRequestKey());
        message.setAllocationSignature(signature);
    }

    public void seedActivityZero(long activityId) {
        maxSeenSeq.putIfAbsent(activityId, new AtomicLong(0L));
    }

    public boolean coversAcceptedAllocations(long activityId, long sequence) {
        return sequence >= 0 && sequence >= resolveAuthoritativeMinSeq(activityId);
    }

    private long resolveAuthoritativeMinSeq(long activityId) {
        long kafkaSeq = Math.max(0L, fenceArbiter.syncAndGetMaxSeq(activityId));
        AtomicLong tracked = maxSeenSeq.get(activityId);
        if (tracked == null) {
            long seedStart = System.nanoTime();
            R<Integer> countResponse;
            try {
                countResponse = orderFeignClient.kafkaDurableRecordCount(activityId);
            } catch (RuntimeException failure) {
                durableMetrics.recordStageNanos(
                        AdmissionFlow.PURCHASE, AdmissionStage.MIN_SEQ_SEED_RPC, StageOutcome.ERROR, System.nanoTime() - seedStart);
                throw failure;
            }
            if (countResponse == null || !countResponse.isSuccess() || countResponse.getData() == null) {
                durableMetrics.recordStageNanos(
                        AdmissionFlow.PURCHASE, AdmissionStage.MIN_SEQ_SEED_RPC, StageOutcome.ERROR, System.nanoTime() - seedStart);
                throw new IllegalStateException("Unable to seed kafka durable minSeq from authoritative order store");
            }
            durableMetrics.recordStageNanos(
                    AdmissionFlow.PURCHASE, AdmissionStage.MIN_SEQ_SEED_RPC, StageOutcome.OK, System.nanoTime() - seedStart);
            long floor = Math.max(kafkaSeq, Math.max(0L, countResponse.getData()));
            AtomicLong installed = maxSeenSeq.computeIfAbsent(activityId, key -> new AtomicLong(floor));
            return installed.accumulateAndGet(floor, Math::max);
        }
        return tracked.accumulateAndGet(kafkaSeq, Math::max);
    }

    private void advanceMinSeq(long activityId, long seq) {
        if (seq > 0L) {
            maxSeenSeq.computeIfAbsent(activityId, key -> new AtomicLong(0L)).accumulateAndGet(seq, Math::max);
        }
    }

    private ArbitrationResult arbitrateWithFlow(
            AdmissionFlow flow,
            long activityId,
            String orderId,
            long userId,
            String requestKey,
            long epoch,
            int slot,
            int version,
            int partition,
            long offset) {
        if (fenceArbiter instanceof FlowAwareFenceArbiter flowAware) {
            return flowAware.arbitrate(
                    flow, activityId, orderId, userId, requestKey,
                    epoch, slot, version, partition, offset, this::isConfirmedReleasedInDb);
        }
        return fenceArbiter.arbitrate(
                activityId, orderId, userId, requestKey,
                epoch, slot, version, partition, offset, this::isConfirmedReleasedInDb);
    }

    private ArbitrationResult inspectExistingWithFlow(
            AdmissionFlow flow,
            long activityId,
            String orderId,
            long userId,
            String requestKey,
            long epoch,
            int slot,
            int version) {
        if (fenceArbiter instanceof FlowAwareFenceArbiter flowAware) {
            return flowAware.inspectExisting(
                    flow, activityId, orderId, userId, requestKey,
                    epoch, slot, version, this::isConfirmedReleasedInDb);
        }
        return fenceArbiter.inspectExisting(
                activityId, orderId, userId, requestKey,
                epoch, slot, version, this::isConfirmedReleasedInDb);
    }

    private static String validToken(long epoch, int slot, int version) {
        return epoch >= 1L && slot >= 1 && version >= 1 ? allocationToken(epoch, slot, version) : null;
    }

    public static String allocationToken(long epoch, int slot, int version) {
        return epoch + ":" + slot + ":" + version;
    }
}
