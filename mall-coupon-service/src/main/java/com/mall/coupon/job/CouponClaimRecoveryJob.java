package com.mall.coupon.job;

import com.mall.coupon.consumer.CouponClaimConsumer;
import com.mall.coupon.service.CouponClaimReservations;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RedissonClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Slf4j
@Component
@RequiredArgsConstructor
public class CouponClaimRecoveryJob {

    private static final int BATCH_SIZE = 100;
    private static final Pattern DUE_KEY = Pattern.compile("coupon:\\{(\\d+)\\}:claim:due");

    private final RedissonClient redisson;
    private final CouponClaimReservations reservations;
    private final CouponClaimConsumer consumer;

    @Scheduled(fixedDelayString = "${mall.coupon.claim-recovery-ms:10000}", initialDelay = 10000)
    public void recover() {
        for (String key : redisson.getKeys().getKeysByPattern("coupon:{*}:claim:due", BATCH_SIZE)) {
            Matcher matcher = DUE_KEY.matcher(key);
            if (matcher.matches()) {
                long templateId = Long.parseLong(matcher.group(1));
                for (String id : reservations.due(templateId, BATCH_SIZE)) {
                    try {
                        reservations.recover(templateId, id).ifPresent(message -> consumer.onMessage(List.of(message)));
                    } catch (RuntimeException e) {
                        log.error("领券恢复失败 templateId={} couponId={}", templateId, id, e);
                    }
                }
            }
        }
    }
}
