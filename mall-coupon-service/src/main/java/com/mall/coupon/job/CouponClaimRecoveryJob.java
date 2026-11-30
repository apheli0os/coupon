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
                try {
                    recoverTemplate(Long.parseLong(matcher.group(1)));
                } catch (RuntimeException e) {
                    log.error("读取领券恢复队列失败 key={}", key, e);
                }
            }
        }
    }

    private void recoverTemplate(long templateId) {
        int deferred = 0;
        for (String id : reservations.due(templateId, BATCH_SIZE)) {
            if (recoverOrDefer(templateId, id)) {
                deferred++;
            }
        }
        if (deferred > 0) {
            log.warn("异常领券记录已延期重试 templateId={} deferred={}", templateId, deferred);
        }
    }

    private boolean recoverOrDefer(long templateId, String id) {
        try {
            var message = reservations.recover(templateId, id);
            if (message.isPresent()) {
                consumer.onMessage(List.of(message.get()));
                return false;
            }
        } catch (RuntimeException e) {
            log.error("领券恢复失败 templateId={} couponId={}", templateId, id, e);
        }
        try {
            return reservations.deferIfDue(templateId, id);
        } catch (RuntimeException e) {
            log.error("领券恢复延期失败 templateId={} couponId={}", templateId, id, e);
            return false;
        }
    }
}
