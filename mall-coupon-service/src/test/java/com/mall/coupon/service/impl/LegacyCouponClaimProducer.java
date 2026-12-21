package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.CouponTemplateService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;

@Slf4j
@RequiredArgsConstructor
public final class LegacyCouponClaimProducer {
    private final CouponTemplateService templateService;
    private final CouponClaimReservations reservations;
    private final IdGenerator idGenerator;
    private final BusinessMetrics metrics;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @SuppressWarnings("unchecked")
    public static LegacyCouponClaimProducer from(ApplicationContext context) {
        return new LegacyCouponClaimProducer(context.getBean(CouponTemplateService.class),
                context.getBean(CouponClaimReservations.class), context.getBean(IdGenerator.class),
                context.getBean(BusinessMetrics.class), context.getBean(KafkaTemplate.class));
    }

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
        CouponClaimMessage message = CouponIssueSnapshot.create(template, userId, userCouponId, now);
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
}
