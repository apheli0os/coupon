package com.mall.coupon.job;

import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.consumer.CouponClaimConsumer;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.impl.CouponIssueHolds;
import com.mall.coupon.service.impl.CouponIssueMetrics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RedissonClient;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Slf4j
@Component
@RequiredArgsConstructor
public class CouponClaimRecoveryJob {

    private static final int BATCH_SIZE = 100;
    private static final Pattern RECOVERY_KEY = Pattern.compile("coupon:\\{(\\d+)\\}:claim:(due|payloads)");

    private final RedissonClient redisson;
    private final CouponClaimReservations reservations;
    private final CouponClaimConsumer consumer;
    private final CouponIssueHolds holds;
    private final CouponIssueMetrics metrics;

    @Scheduled(fixedDelayString = "${mall.coupon.claim-recovery-ms:10000}", initialDelay = 10000)
    public void recover() {
        for (String key : redisson.getKeys().getKeysByPattern("coupon:{*}:claim:[dp]*", BATCH_SIZE)) {
            Matcher matcher = RECOVERY_KEY.matcher(key);
            if (matcher.matches()) {
                try {
                    long template = Long.parseLong(matcher.group(1));
                    if ("payloads".equals(matcher.group(2))) {
                        metrics.record("reindexed", reservations.restoreMissingDeadlines(template, BATCH_SIZE));
                    } else {
                        recoverTemplate(template);
                    }
                } catch (RuntimeException e) {
                    metrics.record("recovery_error", 1);
                    log.error("读取领券恢复队列失败 key={}", key, e);
                }
            }
        }
    }

    private void recoverTemplate(long templateId) {
        int deferred = 0;
        var ready = new ArrayList<CouponClaimMessage>();
        for (String id : reservations.due(templateId, BATCH_SIZE)) {
            if (recoverOrDefer(templateId, id, ready)) {
                deferred++;
            }
        }
        if (!ready.isEmpty()) {
            try {
                consumer.onMessage(ready);
            } catch (DataIntegrityViolationException failure) {
                if (ready.size() == 1) {
                    throw failure;
                }
                for (var message : ready) {
                    try {
                        consumer.onMessage(List.of(message));
                    } catch (DataIntegrityViolationException singleFailure) {
                        log.error("Claim recovery awaiting retry templateId={} couponId={}", templateId, message.getId(), singleFailure);
                    }
                }
            }
        }
        if (deferred > 0) {
            log.warn("异常领券记录已延期重试 templateId={} deferred={}", templateId, deferred);
        }
    }

    private boolean recoverOrDefer(long templateId, String id, List<CouponClaimMessage> ready) {
        try {
            if (holds.recover(templateId, id)) {
                return false;
            }
            var message = reservations.recover(templateId, id);
            if (message.isPresent()) {
                ready.add(message.get());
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
