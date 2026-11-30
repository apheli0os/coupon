package com.mall.seckill.service.impl;

import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.util.IdGenerator;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillResultVO;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.SeckillActivityService;
import com.mall.seckill.service.SeckillService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.regex.Pattern;

@Slf4j
@Service
@RequiredArgsConstructor
public class SeckillServiceImpl implements SeckillService {

    private static final Pattern REQUEST_ID = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    private final SeckillActivityService activityService;
    private final SeckillReservationStore reservations;
    private final AdmissionInventory admissions;
    private final IdGenerator idGenerator;
    private final OrderFeignClient orderFeignClient;
    private final BusinessMetrics metrics;

    @Override
    @SentinelResource(value = "seckill", blockHandler = "seckillBlockHandler")
    public String seckill(Long activityId) {
        return seckill(activityId, null);
    }

    @Override
    @SentinelResource(value = "seckill", blockHandler = "keyedSeckillBlockHandler")
    public String seckill(Long activityId, String requestId) {
        long start = System.nanoTime();
        long userId = UserContext.getRequired();
        if (requestId != null) {
            String previous = findReceipt(activityId, requestId);
            if (previous != null) {
                return previous;
            }
        }
        SeckillActivity activity = activityService.getDetail(activityId);
        if (activity == null) {
            throw new BizException(ResultCode.SECKILL_ACTIVITY_NOT_FOUND);
        }
        LocalDateTime now = LocalDateTime.now();
        if (now.isBefore(activity.getStartTime())) {
            throw new BizException(ResultCode.SECKILL_NOT_STARTED);
        }
        if (!now.isBefore(activity.getEndTime())) {
            throw new BizException(ResultCode.SECKILL_ENDED);
        }

        String orderId = idGenerator.nextIdStr();
        SeckillOrderMessage message = new SeckillOrderMessage();
        message.setOrderId(orderId);
        message.setUserId(userId);
        message.setActivityId(activityId);
        message.setProductCode(activity.getProductCode());
        message.setProductName(activity.getProductName());
        message.setSeckillPrice(activity.getSeckillPrice());
        message.setQuantity(1);
        message.setCreateTime(now);
        message.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        message.setDurableAdmission(true);
        String receipt;
        try {
            receipt = admissions.accept(message, requestId);
        } catch (BizException failure) {
            if (ResultCode.SECKILL_SOLD_OUT.getCode() == failure.getCode()) {
                metrics.recordSoldOut();
            } else {
                metrics.recordRejected();
            }
            throw failure;
        }
        metrics.recordSuccess();
        metrics.recordLatency(Duration.ofNanos(System.nanoTime() - start));
        log.info("秒杀抢购成功 activityId={} userId={} orderId={}", activityId, userId, receipt);
        return receipt;
    }

    @Override
    public String findReceipt(Long activityId, String requestId) {
        if (requestId == null || !REQUEST_ID.matcher(requestId).matches()) {
            throw new BizException(ResultCode.PARAM_ERROR, "无效的 Idempotency-Key");
        }
        long userId = UserContext.getRequired();
        String receipt = admissions.receipt(activityId, userId, requestId);
        return receipt != null ? receipt : reservations.findRequestReceipt(activityId, userId, requestId);
    }

    /**
     * Sentinel 限流降级。返回类型必须与业务方法 seckill() 一致（String），
     * 否则 Sentinel 匹配不到 blockHandler，FlowException 会逃逸并被 JDK 动态代理
     * 包装成 UndeclaredThrowableException，最终误报 500 而不是 429。
     */
    public String seckillBlockHandler(Long activityId, BlockException e) {
        metrics.recordRejected();
        throw new BizException(ResultCode.TOO_MANY_REQUESTS);
    }

    public String keyedSeckillBlockHandler(Long activityId, String requestId, BlockException e) {
        return seckillBlockHandler(activityId, e);
    }

    @Override
    public SeckillResultVO result(Long activityId, String orderId) {
        long userId = UserContext.getRequired();
        if (orderId != null && (orderId.isBlank() || orderId.length() > 64)) {
            throw new BizException(ResultCode.PARAM_ERROR, "无效的订单号");
        }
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
        vo.setMessage(Integer.valueOf(2).equals(order.getStatus()) ? "订单已取消" : "订单已生成");
        return vo;
    }
}
