package com.mall.seckill.service.impl;

import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.flow.FlowException;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.AdmissionBackpressureException;
import com.mall.common.exception.BizException;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.pricing.OrderQuoteContext;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.trace.TraceIdSupport;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.util.IdGenerator;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.domain.vo.SeckillResultVO;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.service.AdmissionBacklog;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.KafkaDurableAdmissionService;
import com.mall.seckill.service.SeckillActivityService;
import com.mall.seckill.service.SeckillService;
import com.mall.seckill.service.SeckillSoldOutGate;
import com.mall.seckill.service.SkuSales;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static com.mall.seckill.domain.vo.SeckillReceipt.State.DURABLY_ACCEPTED;
import static com.mall.seckill.domain.vo.SeckillReceipt.State.PROVISIONAL;

@Slf4j
@Service
public class SeckillServiceImpl implements SeckillService {

    private static final Pattern REQUEST_ID = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    private final SeckillActivityService activityService;
    private final SeckillReservationStore reservations;
    private final AdmissionInventory admissions;
    private final IdGenerator idGenerator;
    private final OrderFeignClient orderFeignClient;
    private final BusinessMetrics metrics;
    private final SeckillAdmissionProperties admissionMode;
    private final SeckillSoldOutGate soldOutGate;
    private final SkuSales skus;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AdmissionBacklog backlog;
    private final Supplier<KafkaDurableAdmissionService> kafkaDurableAdmission;
    private final AtomicBoolean metricFailureLogged = new AtomicBoolean();
    private volatile OrderQuoteContext quoteContext;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void setQuoteContext(OrderQuoteContext context) {
        this.quoteContext = context;
    }

    public SeckillServiceImpl(
            SeckillActivityService activityService,
            SeckillReservationStore reservations,
            AdmissionInventory admissions,
            IdGenerator idGenerator,
            OrderFeignClient orderFeignClient,
            BusinessMetrics metrics,
            SeckillAdmissionProperties admissionMode,
            SeckillSoldOutGate soldOutGate,
            SkuSales skus,
            KafkaTemplate<String, Object> kafkaTemplate,
            AdmissionBacklog backlog) {
        this(activityService, reservations, admissions, idGenerator, orderFeignClient, metrics,
                admissionMode, soldOutGate, skus, kafkaTemplate, backlog, (KafkaDurableAdmissionService) null);
    }

    @Autowired
    public SeckillServiceImpl(
            SeckillActivityService activityService,
            SeckillReservationStore reservations,
            AdmissionInventory admissions,
            IdGenerator idGenerator,
            OrderFeignClient orderFeignClient,
            BusinessMetrics metrics,
            SeckillAdmissionProperties admissionMode,
            SeckillSoldOutGate soldOutGate,
            SkuSales skus,
            KafkaTemplate<String, Object> kafkaTemplate,
            AdmissionBacklog backlog,
            ObjectProvider<KafkaDurableAdmissionService> kafkaDurableAdmission) {
        this.activityService = activityService;
        this.reservations = reservations;
        this.admissions = admissions;
        this.idGenerator = idGenerator;
        this.orderFeignClient = orderFeignClient;
        this.metrics = metrics;
        this.admissionMode = admissionMode;
        this.soldOutGate = soldOutGate;
        this.skus = skus;
        this.kafkaTemplate = kafkaTemplate;
        this.backlog = backlog;
        this.kafkaDurableAdmission = kafkaDurableAdmission == null ? () -> null : kafkaDurableAdmission::getIfAvailable;
    }

    public SeckillServiceImpl(
            SeckillActivityService activityService,
            SeckillReservationStore reservations,
            AdmissionInventory admissions,
            IdGenerator idGenerator,
            OrderFeignClient orderFeignClient,
            BusinessMetrics metrics,
            SeckillAdmissionProperties admissionMode,
            SeckillSoldOutGate soldOutGate,
            SkuSales skus,
            KafkaTemplate<String, Object> kafkaTemplate,
            AdmissionBacklog backlog,
            KafkaDurableAdmissionService kafkaDurableAdmission) {
        this.activityService = activityService;
        this.reservations = reservations;
        this.admissions = admissions;
        this.idGenerator = idGenerator;
        this.orderFeignClient = orderFeignClient;
        this.metrics = metrics;
        this.admissionMode = admissionMode;
        this.soldOutGate = soldOutGate;
        this.skus = skus;
        this.kafkaTemplate = kafkaTemplate;
        this.backlog = backlog;
        this.kafkaDurableAdmission = () -> kafkaDurableAdmission;
    }

    private KafkaDurableAdmissionService durableAdmission() {
        return kafkaDurableAdmission.get();
    }

    @Override
    @SentinelResource(value = "seckill", blockHandler = "seckillBlockHandler")
    public String seckill(Long activityId) {
        return requireAcceptedOrderId(purchase(activityId, null));
    }

    @Override
    @SentinelResource(value = "seckill", blockHandler = "keyedSeckillBlockHandler")
    public String seckill(Long activityId, String requestId) {
        return requireAcceptedOrderId(purchase(activityId, requestId));
    }

    private static String requireAcceptedOrderId(SeckillReceipt receipt) {
        if (receipt.state() == SeckillReceipt.State.PENDING_CONFIRMATION) {
            throw new AdmissionBackpressureException();
        }
        if (receipt.state() == SeckillReceipt.State.RELEASED) {
            throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "订单已取消释放，请使用新请求重新下单");
        }
        return receipt.orderId();
    }

    @Override
    @SentinelResource(value = "seckill", blockHandler = "purchaseBlockHandler")
    public SeckillReceipt purchase(Long activityId, String requestId) {
        if (requestId != null) {
            validateRequestId(requestId);
        }
        long start = System.nanoTime();
        long userId = UserContext.getRequired();
        boolean redisSharded = admissionMode.redisSharded();
        boolean kafkaDurable = admissionMode.redisKafkaDurable();
        if (kafkaDurable) {
            if (requestId == null) {
                throw new BizException(ResultCode.PARAM_ERROR, "redis-kafka-durable 模式必须提供 Idempotency-Key");
            }
            if (durableAdmission() == null) {
                throw new AdmissionBackpressureException();
            }
        }
        if (redisSharded && backlog.draining()) {
            SeckillReceipt previous = redisFirstReceipt(activityId, userId, requestId, true);
            if (previous != null) {
                return previous;
            }
            backlog.recordRejection();
            metrics.recordRejected();
            throw new AdmissionBackpressureException();
        }
        if (redisSharded && soldOutGate.isSoldOut(activityId)) {
            SeckillReceipt previous = soldOutReceipt(activityId, userId, requestId);
            if (previous != null) {
                return previous;
            }
            throw soldOut();
        }
        SeckillActivity activity;
        try {
            activity = activityService.getDetail(activityId);
        } catch (DataAccessException unavailable) {
            if (!isRedisFailure(unavailable)) {
                throw unavailable;
            }
            if (kafkaDurable) {
                SeckillReceipt recovered = durableAdmission().lookupReceiptForPurchase(activityId, userId, requestId);
                if (recovered != null) {
                    return recovered;
                }
                throw unavailable;
            }
            return recoverAfterRedisFailure(activityId, userId, requestId, unavailable);
        }
        LocalDateTime now = LocalDateTime.now();
        ResultCode unavailable = availability(activity, now, redisSharded || kafkaDurable);
        if (unavailable != null) {
            if (requestId != null) {
                SeckillReceipt previous = kafkaDurable
                        ? durableAdmission().lookupReceiptForPurchase(activityId, userId, requestId)
                        : (redisSharded
                                ? redisFirstReceipt(activityId, userId, requestId, unavailable == ResultCode.SECKILL_ENDED)
                                : durableFirstReceipt(activityId, userId, requestId));
                if (previous != null) {
                    return previous;
                }
            }
            throw new BizException(unavailable);
        }

        String orderId;
        try {
            orderId = idGenerator.nextIdStr();
        } catch (RuntimeException failure) {
            if (requestId != null) {
                SeckillReceipt previous = kafkaDurable
                        ? durableAdmission().lookupReceiptForPurchase(activityId, userId, requestId)
                        : (redisSharded ? redisFirstReceipt(activityId, userId, requestId, true)
                                : sqlReceipt(activityId, userId, requestId));
                if (previous != null) {
                    return previous;
                }
            }
            throw failure;
        }
        SeckillOrderMessage message = newOrder(activity, activityId, userId, now, orderId);
        if (kafkaDurable) {
            return durableAdmission().purchase(
                    activity, message, requestId, RedisKey.activityKeyTtl(now, activity.getEndTime()), start);
        }
        if (redisSharded) {
            return reserveAndDispatch(message, requestId, RedisKey.activityKeyTtl(now, activity.getEndTime()), start);
        }
        return acceptDurably(message, requestId, start);
    }

    private ResultCode availability(SeckillActivity activity, LocalDateTime now, boolean redisSharded) {
        if (activity == null) {
            return ResultCode.SECKILL_ACTIVITY_NOT_FOUND;
        }
        if (now.isBefore(activity.getStartTime())) {
            return ResultCode.SECKILL_NOT_STARTED;
        }
        if (!now.isBefore(activity.getEndTime())) {
            return ResultCode.SECKILL_ENDED;
        }
        return redisSharded && !Integer.valueOf(1).equals(activity.getStatus()) ? ResultCode.SECKILL_NOT_STARTED : null;
    }

    private SeckillOrderMessage newOrder(SeckillActivity activity, long activityId, long userId, LocalDateTime now, String orderId) {
        SeckillOrderMessage message = new SeckillOrderMessage();
        message.setOriginTraceId(TraceIdSupport.currentOrNew());
        message.setOrderId(orderId);
        message.setUserId(userId);
        message.setActivityId(activityId);
        message.setProductCode(activity.getProductCode());
        message.setProductName(activity.getProductName());
        message.setSeckillPrice(activity.getSeckillPrice());
        message.setQuantity(1);
        message.setCreateTime(now);
        return message;
    }

    private SeckillReceipt acceptDurably(SeckillOrderMessage message, String requestId, long start) {
        message.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        message.setDurableAdmission(true);
        AdmissionInventory.AdmissionResult result;
        try {
            result = admissions.accept(message, requestId);
        } catch (BizException failure) {
            if (ResultCode.SECKILL_SOLD_OUT.getCode() == failure.getCode()) {
                metrics.recordSoldOut();
            } else {
                metrics.recordRejected();
            }
            throw failure;
        }
        if (result.newlyAccepted()) {
            recordSuccess(message, result.receipt().orderId(), start);
        }
        return result.receipt();
    }

    private SeckillReceipt reserveAndDispatch(SeckillOrderMessage message, String requestId, Duration receiptTtl, long start) {
        message.setMerchantId(skus.merchantId(message.getProductCode()));
        message.setProducerSendMillis(System.currentTimeMillis());
        message.setReservationTracked(true);
        message.setDurableAdmission(false);
        message.setStockBucket(0);
        long activityId = message.getActivityId();
        long userId = message.getUserId();
        long[] result;
        try {
            result = reservations.reserve(message, requestId, receiptTtl);
        } catch (DataAccessException unavailable) {
            return recoverAfterRedisFailure(activityId, userId, requestId, unavailable);
        }
        long code = result[0];
        if (code == 0) {
            message.setStockBucket((int) result[1]);
            dispatch(message);
            recordSuccess(message, message.getOrderId(), start);
            return new SeckillReceipt(message.getOrderId(), PROVISIONAL);
        }
        if (code == 1) {
            SeckillReceipt previous = redisFirstReceipt(activityId, userId, requestId, false);
            if (previous != null) {
                return previous;
            }
        }
        if (code == -5 || code == -1 || code == -4) {
            SeckillReceipt previous = sqlReceipt(activityId, userId, requestId);
            if (previous != null) {
                return previous;
            }
        }
        if (code == -3) {
            soldOutGate.markSoldOut(activityId);
            throw soldOut();
        }
        metrics.recordRejected();
        if (code == -1) {
            throw new BizException(ResultCode.SECKILL_NOT_STARTED);
        }
        if (code == -2) {
            throw new BizException(ResultCode.SECKILL_DUPLICATE);
        }
        throw new BizException(ResultCode.SECKILL_SYSTEM_BUSY);
    }

    private void dispatch(SeckillOrderMessage message) {
        CompletableFuture<SendResult<String, Object>> send;
        try {
            send = kafkaTemplate.send(CommonConstant.MQ_TOPIC_SECKILL, message.getUserId().toString(), message);
            if (send.isCompletedExceptionally()) {
                send.join();
            }
        } catch (RuntimeException failure) {
            if (!resolveDispatchFailure(message, failure)) {
                metrics.recordRejected();
                throw new BizException(ResultCode.MQ_SEND_FAILED);
            }
            return;
        }
        send.whenComplete((result, failure) -> {
            if (failure != null) {
                resolveDispatchFailure(message, failure);
            }
        });
    }

    private boolean resolveDispatchFailure(SeckillOrderMessage message, Throwable failure) {
        long activityId = message.getActivityId();
        String orderId = message.getOrderId();
        log.warn("Seckill Kafka dispatch failed activityId={} orderId={}", activityId, orderId, failure);
        boolean claimed;
        try {
            claimed = reservations.confirmClaimOrRelease(activityId, orderId);
        } catch (RuntimeException compensationFailure) {
            log.warn("Seckill reservation requires recovery activityId={} orderId={}", activityId, orderId,
                    compensationFailure);
            return false;
        }
        if (!claimed) {
            soldOutGate.clear(activityId);
        }
        return claimed;
    }

    private BizException soldOut() {
        metrics.recordSoldOut();
        return new BizException(ResultCode.SECKILL_SOLD_OUT);
    }

    private void recordSuccess(SeckillOrderMessage message, String receipt, long start) {
        metrics.recordSuccess();
        metrics.recordLatency(Duration.ofNanos(System.nanoTime() - start));
        log.debug("秒杀抢购成功 activityId={} userId={} orderId={}", message.getActivityId(), message.getUserId(), receipt);
    }

    @Override
    public String findReceipt(Long activityId, String requestId) {
        SeckillReceipt receipt = lookupReceipt(activityId, requestId);
        if (receipt == null || receipt.state() == SeckillReceipt.State.PENDING_CONFIRMATION
                || receipt.state() == SeckillReceipt.State.RELEASED) {
            return null;
        }
        return receipt.orderId();
    }

    @Override
    public SeckillReceipt lookupReceipt(Long activityId, String requestId) {
        validateRequestId(requestId);
        long userId = UserContext.getRequired();
        if (admissionMode.redisKafkaDurable()) {
            KafkaDurableAdmissionService admission = durableAdmission();
            if (admission == null) {
                throw new AdmissionBackpressureException();
            }
            return admission.lookupReceipt(activityId, userId, requestId);
        }
        if (admissionMode.redisSharded()) {
            return redisFirstReceipt(activityId, userId, requestId, true);
        }
        SeckillReceipt receipt;
        try {
            receipt = sqlReceipt(activityId, userId, requestId);
        } catch (DataAccessException unavailable) {
            SeckillReceipt legacy = redisReceipt(activityId, userId, requestId);
            if (legacy == null) {
                throw unavailable;
            }
            return legacy;
        }
        return receipt != null ? receipt : redisReceipt(activityId, userId, requestId);
    }

    private SeckillReceipt redisFirstReceipt(long activityId, long userId, String requestId, boolean fallbackIfMissing) {
        SeckillReceipt receipt;
        try {
            receipt = redisReceipt(activityId, userId, requestId);
        } catch (DataAccessException unavailable) {
            return recoverAfterRedisFailure(activityId, userId, requestId, unavailable);
        }
        return receipt != null || !fallbackIfMissing ? receipt : sqlReceipt(activityId, userId, requestId);
    }

    private SeckillReceipt recoverAfterRedisFailure(long activityId, long userId, String requestId, DataAccessException failure) {
        SeckillReceipt receipt = sqlReceipt(activityId, userId, requestId);
        if (receipt == null) {
            throw failure;
        }
        return receipt;
    }

    private static boolean isRedisFailure(DataAccessException failure) {
        return failure instanceof RedisConnectionFailureException || failure instanceof RedisSystemException
                || failure instanceof QueryTimeoutException && !failure.contains(SQLException.class);
    }

    private SeckillReceipt soldOutReceipt(long activityId, long userId, String requestId) {
        if (requestId == null) {
            return null;
        }
        SeckillReservationStore.RequestReceipt previous;
        try {
            previous = reservations.findRequestReceiptWithStatus(activityId, userId, requestId);
        } catch (DataAccessException unavailable) {
            return recoverAfterRedisFailure(activityId, userId, requestId, unavailable);
        }
        if (previous.orderId() != null) {
            return new SeckillReceipt(previous.orderId(), PROVISIONAL);
        }
        return RedisKey.STATUS_ACTIVE.equals(previous.activityStatus()) ? null : sqlReceipt(activityId, userId, requestId);
    }

    private void validateRequestId(String requestId) {
        if (requestId == null || !REQUEST_ID.matcher(requestId).matches()) {
            throw new BizException(ResultCode.PARAM_ERROR, "无效的 Idempotency-Key");
        }
    }

    private SeckillReceipt durableFirstReceipt(long activityId, long userId, String requestId) {
        SeckillReceipt receipt = sqlReceipt(activityId, userId, requestId);
        return receipt != null ? receipt : redisReceipt(activityId, userId, requestId);
    }

    private SeckillReceipt sqlReceipt(long activityId, long userId, String requestId) {
        String receipt = requestId == null ? null : admissions.receipt(activityId, userId, requestId);
        if (receipt != null || requestId == null) {
            return receipt == null ? null : new SeckillReceipt(receipt, DURABLY_ACCEPTED);
        }
        String archived = admissions.archivedReceipt(activityId, userId, requestId);
        return archived == null ? null : new SeckillReceipt(archived, PROVISIONAL);
    }

    private SeckillReceipt redisReceipt(long activityId, long userId, String requestId) {
        String receipt = requestId == null ? null : reservations.findRequestReceipt(activityId, userId, requestId);
        return receipt == null ? null : new SeckillReceipt(receipt, PROVISIONAL);
    }

    /**
     * Sentinel 限流降级。返回类型必须与业务方法 seckill() 一致（String），
     * 否则 Sentinel 匹配不到 blockHandler，FlowException 会逃逸并被 JDK 动态代理
     * 包装成 UndeclaredThrowableException，最终误报 500 而不是 429。
     */
    public String seckillBlockHandler(Long activityId, BlockException e) {
        recordSentinelBlock(e);
        throw new BizException(ResultCode.TOO_MANY_REQUESTS);
    }

    public String keyedSeckillBlockHandler(Long activityId, String requestId, BlockException e) {
        return seckillBlockHandler(activityId, e);
    }

    public SeckillReceipt purchaseBlockHandler(Long activityId, String requestId, BlockException e) {
        recordSentinelBlock(e);
        throw new BizException(ResultCode.TOO_MANY_REQUESTS);
    }

    private void recordSentinelBlock(BlockException e) {
        try {
            metrics.recordRejected();
        } catch (RuntimeException failure) {
            warnMetricFailure("seckill rejection", failure);
        }
        try {
            metrics.recordSentinelRejected(sentinelRejectionKind(e));
        } catch (RuntimeException failure) {
            warnMetricFailure("sentinel rejection", failure);
        }
    }

    private void warnMetricFailure(String metric, RuntimeException failure) {
        if (metricFailureLogged.compareAndSet(false, true)) {
            log.warn("Failed to record {} metric: {}", metric, failure.getClass().getSimpleName());
        }
    }

    private static String sentinelRejectionKind(BlockException e) {
        if (!(e instanceof FlowException flowException)) {
            return "other";
        }
        FlowRule rule;
        try {
            rule = flowException.getRule();
        } catch (RuntimeException unavailableRule) {
            return "other";
        }
        if (rule == null) {
            return "other";
        }
        return switch (rule.getGrade()) {
            case RuleConstant.FLOW_GRADE_QPS -> "qps";
            case RuleConstant.FLOW_GRADE_THREAD -> "concurrency";
            default -> "other";
        };
    }

    @Override
    public SeckillResultVO result(Long activityId, String orderId) {
        return prepareResult(activityId, orderId).get();
    }

    @Override
    public Supplier<SeckillResultVO> prepareResult(Long activityId, String orderId) {
        long userId = UserContext.getRequired();
        if (orderId != null && (orderId.isBlank() || orderId.length() > 64)) {
            throw new BizException(ResultCode.PARAM_ERROR, "无效的订单号");
        }
        return () -> ownedResult(userId, activityId, orderId);
    }

    private SeckillResultVO ownedResult(long userId, Long activityId, String orderId) {
        SeckillActivity activity = activityService.getDetail(activityId);
        SeckillResultVO vo = new SeckillResultVO();
        if (activity != null) {
            vo.setProductName(activity.getProductName());
            vo.setSeckillPrice(activity.getSeckillPrice());
        }
        R<OrderQueryResult> response = orderFeignClient.findByActivity(activityId, userId, orderId);
        if (response == null || !response.isSuccess()) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "订单查询暂时不可用，请稍后重新查询");
        }
        OrderQueryResult order = response.getData();
        if (order != null && order.getUserId() != null && order.getUserId() != userId) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "订单查询身份不匹配");
        }
        if (order != null && orderId != null && orderId.equals(order.getReceiptOrderId()) && order.getReleaseReason() != null) {
            vo.setReceiptOrderId(orderId);
            vo.setReleaseReason(order.getReleaseReason());
            vo.setMessage(switch (order.getReleaseReason()) {
                case RESERVATION_EXPIRED -> "订单未生成，预占已超时释放";
                case DISPATCH_UNCONFIRMED -> "订单投递未确认，预占已释放";
            });
            return vo;
        }
        if (order == null || orderId != null && !orderId.equals(order.getOrderId())) {
            vo.setMessage(orderId == null ? "暂未查到此活动的订单" : "暂未查到本次订单，请稍后重新查询");
            return vo;
        }
        vo.setOrderId(order.getOrderId());
        vo.setOrderStatus(order.getStatus());
        vo.setStockRestored(order.getStockRestored());
        vo.setStatusDesc(order.getStatusDesc());
        vo.setTotalAmount(order.getTotalAmount());
        var context = quoteContext;
        if (context != null) {
            vo.setQuoteContext(context.issue(order, userId, orderId));
        }
        vo.setMessage(Integer.valueOf(2).equals(order.getStatus()) ? "订单已取消" : "订单已生成");
        return vo;
    }
}
