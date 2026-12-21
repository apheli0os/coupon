package com.mall.seckill.job;

import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.service.KafkaDurableAdmissionService;
import com.mall.seckill.service.KafkaDurableProtectionGuard;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Set;

@Slf4j
@Component
@ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
public class KafkaDurableRecoveryJob {

    private static final int BATCH_LIMIT = 64;

    private final SeckillAdmissionProperties admissionMode;
    private final KafkaDurableProtectionGuard protectionGuard;
    private final KafkaDurableReservationStore store;
    private final KafkaDurableAdmissionService admissionService;

    public KafkaDurableRecoveryJob(
            SeckillAdmissionProperties admissionMode,
            KafkaDurableProtectionGuard protectionGuard,
            KafkaDurableReservationStore store,
            KafkaDurableAdmissionService admissionService) {
        this.admissionMode = admissionMode;
        this.protectionGuard = protectionGuard;
        this.store = store;
        this.admissionService = admissionService;
    }

    @Scheduled(fixedDelayString = "${mall.seckill.kafka-durable.recovery-poll-ms:2000}")
    public void recoverPending() {
        if (!admissionMode.redisKafkaDurable() || !protectionGuard.isProtected()) {
            return;
        }
        Set<String> activities;
        try {
            activities = store.catalogActivities();
        } catch (RuntimeException unavailable) {
            log.warn("Unable to read kafka durable activity catalog during recovery", unavailable);
            return;
        }
        long now = System.currentTimeMillis();
        for (String rawActivityId : activities) {
            long activityId;
            try {
                activityId = Long.parseLong(rawActivityId);
            } catch (NumberFormatException ignored) {
                continue;
            }
            recoverActivity(activityId, now);
        }
    }

    public int recoverActivity(long activityId, long nowMillis) {
        if (!protectionGuard.isProtected()) {
            return 0;
        }
        int recovered = 0;
        Set<String> dueIds = store.dueOrderIds(activityId, nowMillis, BATCH_LIMIT);
        for (String orderId : dueIds) {
            if (!protectionGuard.isProtected()) {
                break;
            }
            if (admissionService.recoverPendingOrder(activityId, orderId, nowMillis)) {
                recovered++;
            }
        }
        return recovered;
    }
}
