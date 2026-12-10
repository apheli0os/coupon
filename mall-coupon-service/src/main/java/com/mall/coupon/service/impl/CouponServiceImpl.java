package com.mall.coupon.service.impl;

import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.mall.common.PageResult;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.pricing.CouponPricingResult;
import com.mall.common.pricing.CouponPricingRule;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.dto.CouponQuoteRequestDTO;
import com.mall.coupon.domain.dto.CouponQuoteResponseDTO;
import com.mall.coupon.domain.dto.CouponUseDTO;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponExpirationCandidate;
import com.mall.coupon.domain.model.CouponExpirationCursor;
import com.mall.coupon.domain.vo.CouponQuoteItemVO;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.CouponService;
import com.mall.coupon.service.CouponTemplateService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class CouponServiceImpl implements CouponService {

    private final CouponTemplateService templateService;
    private final UserCouponMapper userCouponMapper;
    private final CouponClaimReservations reservations;
    private final IdGenerator idGenerator;
    private final OrderFeignClient orderFeignClient;
    private final BusinessMetrics metrics;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final UserCouponCacheService userCouponCacheService;
    private final DataSource dataSource;

    @Override
    @SentinelResource(value = "couponClaim", blockHandler = "claimBlockHandler")
    public void claim(Long templateId) {
        long userId = UserContext.getRequired();
        CouponTemplate template = templateService.getDetail(templateId);
        if (template == null) {
            throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
        }
        LocalDateTime now = LocalDateTime.now();
        if (now.isBefore(template.getStartTime())) {
            throw new BizException(ResultCode.COUPON_NOT_STARTED);
        }
        if (now.isAfter(template.getEndTime())) {
            throw new BizException(ResultCode.COUPON_ENDED);
        }

        long userCouponId = idGenerator.nextId();
        CouponClaimMessage message = new CouponClaimMessage();
        message.setId(userCouponId);
        message.setUserId(userId);
        message.setTemplateId(templateId);
        message.setMerchantId(template.getMerchantId());
        message.setCouponName(template.getName());
        message.setType(template.getType());
        message.setDiscountValue(template.getDiscountValue());
        message.setMaxDiscountAmount(template.getMaxDiscountAmount());
        message.setThreshold(template.getThreshold());
        message.setTarget(template.getTarget() == null ? Integer.valueOf(CouponEnums.TARGET_ALL) : template.getTarget());
        message.setProductCode(template.getProductCode());
        message.setStatus(CouponEnums.COUPON_UNUSED);
        message.setCreateTime(now);
        message.setUpdateTime(now);
        LocalDateTime validUntil = now.plusDays(template.getValidDays());
        message.setExpireTime(validUntil.isAfter(template.getEndTime()) ? template.getEndTime() : validUntil);

        message.setReservationTracked(true);
        long reserved = reservations.reserve(message, template.getPerUserLimit());
        if (reserved != 0) {
            if (reserved == -5) {
                throw new BizException(ResultCode.SYSTEM_ERROR, "模板库存待核对，暂缓开放领取");
            }
            throw new BizException(switch ((int) reserved) {
                case -1 -> ResultCode.COUPON_NOT_STARTED;
                case -2 -> ResultCode.COUPON_LIMIT_EXCEEDED;
                case -3 -> ResultCode.COUPON_SOLD_OUT;
                default -> ResultCode.SYSTEM_ERROR;
            });
        }

        if (!reservations.beginDispatch(message)) {
            throw new BizException(ResultCode.MQ_SEND_FAILED);
        }
        try {
            SendResult<String, Object> result = kafkaTemplate.send(
                    CommonConstant.MQ_TOPIC_COUPON_CLAIM,
                    String.valueOf(userCouponId), message).get(3, TimeUnit.SECONDS);
            var metadata = result.getRecordMetadata();
            log.debug("领券消息已投递 topic={} partition={} offset={} userId={} couponId={}",
                    metadata.topic(), metadata.partition(), metadata.offset(), userId, userCouponId);
        } catch (Exception e) {
            if (reservations.releaseOrConfirmClaim(message)) {
                log.warn("领券消息确认超时但消费端已认领，保留扣减 templateId={} userId={} couponId={}",
                        templateId, userId, userCouponId);
            } else {
                log.error("领券消息发送未确认 templateId={} userId={} couponId={}",
                        templateId, userId, userCouponId, e);
                throw new BizException(ResultCode.MQ_SEND_FAILED);
            }
        }

        metrics.recordCouponClaim();
        log.info("领券预扣成功 userId={} templateId={} userCouponId={}", userId, templateId, userCouponId);
    }

    /** Sentinel 限流降级 */
    public void claimBlockHandler(Long templateId, BlockException e) {
        throw new BizException(ResultCode.TOO_MANY_REQUESTS);
    }

    @Override
    public List<UserCoupon> listMyCoupons(Integer status) {
        long userId = UserContext.getRequired();
        if (Integer.valueOf(CouponEnums.COUPON_UNUSED).equals(status)) {
            List<UserCoupon> cached = new ArrayList<>(
                    userCouponCacheService.listUnusedCoupons(userId, LocalDateTime.now()));
            cached.sort(Comparator.comparing(
                    UserCoupon::getCreateTime,
                    Comparator.nullsLast(Comparator.reverseOrder())));
            return cached;
        }
        LambdaQueryWrapper<UserCoupon> query = new LambdaQueryWrapper<UserCoupon>()
                .eq(UserCoupon::getUserId, userId)
                .orderByDesc(UserCoupon::getCreateTime);
        if (status != null) {
            query.eq(UserCoupon::getStatus, status);
        }
        return userCouponMapper.selectList(query);
    }

    @Override
    public PageResult<UserCoupon> pageMyCoupons(long pageNum, long pageSize, Integer status) {
        long userId = UserContext.getRequired();
        long safeNum = Math.max(1L, pageNum);
        long safeSize = Math.min(100L, Math.max(1L, pageSize));
        LambdaQueryWrapper<UserCoupon> query = new LambdaQueryWrapper<UserCoupon>()
                .eq(UserCoupon::getUserId, userId)
                .eq(status != null, UserCoupon::getStatus, status)
                .gt(Integer.valueOf(CouponEnums.COUPON_UNUSED).equals(status),
                        UserCoupon::getExpireTime, LocalDateTime.now())
                .orderByDesc(UserCoupon::getCreateTime);
        Page<UserCoupon> page = userCouponMapper.selectPage(new Page<>(safeNum, safeSize), query);
        if (page == null) {
            return PageResult.of(safeNum, safeSize, 0L, List.of());
        }
        return PageResult.of(page.getCurrent(), page.getSize(), page.getTotal(), page.getRecords());
    }

    @Override
    public CouponQuoteResponseDTO quoteCoupons(CouponQuoteRequestDTO dto) {
        long userId = UserContext.getRequired();
        QuoteOrder order = resolveQuoteOrder(dto, userId);
        if (order.amount() == null || order.amount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR, "订单金额必须大于 0");
        }
        LocalDateTime now = LocalDateTime.now();
        List<UserCoupon> coupons = userCouponCacheService.listUnusedCoupons(userId, now);
        List<CouponQuoteItemVO> available = new ArrayList<>();
        List<CouponQuoteItemVO> unavailable = new ArrayList<>();
        if (coupons != null) {
            for (UserCoupon coupon : coupons) {
                evaluateCouponQuote(coupon, order, available, unavailable);
            }
        }
        Comparator<LocalDateTime> expireOrder = Comparator.nullsLast(Comparator.naturalOrder());
        available.sort(Comparator.comparing(CouponQuoteItemVO::getDiscountAmount).reversed()
                .thenComparing(CouponQuoteItemVO::getExpireTime, expireOrder)
                .thenComparing(CouponQuoteItemVO::getUserCouponId));
        unavailable.sort(Comparator.comparing(CouponQuoteItemVO::getExpireTime, expireOrder)
                .thenComparing(CouponQuoteItemVO::getUserCouponId));
        return new CouponQuoteResponseDTO(available, unavailable);
    }

    private void evaluateCouponQuote(
            UserCoupon coupon,
            QuoteOrder order,
            List<CouponQuoteItemVO> available,
            List<CouponQuoteItemVO> unavailable) {
        int target = coupon.getTarget() == null ? CouponEnums.TARGET_ALL : coupon.getTarget();
        CouponPricingRule rule = new CouponPricingRule(
                coupon.getType() == null ? 0 : coupon.getType(),
                coupon.getDiscountValue(),
                coupon.getMaxDiscountAmount(),
                coupon.getThreshold(),
                target,
                coupon.getProductCode());
        CouponQuoteItemVO.CouponQuoteItemVOBuilder item = CouponQuoteItemVO.builder()
                .userCouponId(coupon.getId())
                .templateId(coupon.getTemplateId())
                .merchantId(coupon.getMerchantId())
                .couponName(coupon.getCouponName())
                .type(coupon.getType())
                .discountValue(coupon.getDiscountValue())
                .maxDiscountAmount(coupon.getMaxDiscountAmount())
                .threshold(coupon.getThreshold())
                .target(target)
                .productCode(coupon.getProductCode())
                .expireTime(coupon.getExpireTime());
        try {
            CouponPricing.requireMerchant(coupon.getMerchantId(), order.merchant());
            CouponPricingResult priced = CouponPricing.calculate(rule, order.amount(), order.product());
            available.add(item
                    .discountAmount(priced.discountAmount())
                    .payAmount(priced.payAmount())
                    .available(true)
                    .build());
        } catch (BizException ex) {
            unavailable.add(item
                    .available(false)
                    .unavailableReason(ex.getMessage())
                    .build());
        }
    }

    private QuoteOrder resolveQuoteOrder(CouponQuoteRequestDTO dto, long userId) {
        if (dto == null) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        if (dto.getOrderId() == null || dto.getOrderId().isBlank()) {
            return new QuoteOrder(dto.getOrderAmount(), dto.getProductCode(), null);
        }
        String id = dto.getOrderId().trim();
        R<OrderQueryResult> reply = orderFeignClient.getOrder(id, userId);
        if (reply == null || !reply.isSuccess()) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "暂时无法核实订单");
        }
        OrderQueryResult order = reply.getData();
        if (order == null || !id.equals(order.getOrderId()) || !Long.valueOf(userId).equals(order.getUserId())) {
            throw new BizException(ResultCode.NOT_FOUND);
        }
        return new QuoteOrder(order.getTotalAmount(), order.getProductCode(), order.getMerchantId());
    }

    private record QuoteOrder(BigDecimal amount, String product, Long merchant) { }

    @Override
    public void useCoupon(CouponUseDTO dto) {
        long userId = UserContext.getRequired();
        R<Void> response;
        try {
            response = orderFeignClient.applyCoupon(dto.getOrderId(), userId, dto.getUserCouponId());
        } catch (Exception e) {
            log.error("转发订单绑券失败 orderId={} userId={} couponId={} cause={}",
                    dto.getOrderId(), userId, dto.getUserCouponId(), e.getMessage());
            throw new BizException(ResultCode.SYSTEM_ERROR, "订单服务暂不可用，请稍后重试");
        }
        if (response == null) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "订单服务暂不可用，请稍后重试");
        }
        if (!response.isSuccess()) {
            throw new BizException(response.getCode(), response.getMessage());
        }
    }

    @Override
    public ExpirationResult expireDueCoupons(LocalDateTime cutoff) {
        var route = CouponExpirationRoutes.forDataSource(dataSource);
        long scanned = 0;
        long updated = 0;
        CouponExpirationCursor after = null;
        while (true) {
            List<CouponExpirationCandidate> page = userCouponMapper.selectExpirationPage(cutoff, after);
            if (page.isEmpty()) {
                return new ExpirationResult(scanned, updated);
            }
            scanned += page.size();
            after = CouponExpirationCursor.afterPage(page, after);
            Map<Object, List<CouponExpirationCandidate>> candidatesByShard = new LinkedHashMap<>();
            for (CouponExpirationCandidate candidate : page) {
                candidatesByShard.computeIfAbsent(route.apply(candidate.userId()), shard -> new ArrayList<>()).add(candidate);
            }
            for (var group : candidatesByShard.values()) {
                List<Long> users = group.stream().map(CouponExpirationCandidate::userId).distinct().toList();
                updated += userCouponMapper.expireCandidateGroup(cutoff, users, group);
            }
        }
    }
}
