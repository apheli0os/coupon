package com.mall.coupon.service.impl;

import com.alibaba.csp.sentinel.AsyncEntry;
import com.alibaba.csp.sentinel.EntryType;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.regex.Pattern;

@Slf4j
@Service
@RequiredArgsConstructor
public class CouponIssueRequests {
    private static final Pattern KEY = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private final CouponIssueLedger ledger;
    private final CouponIssueSnapshot snapshots;
    private final CouponIssueMetrics metrics;
    private final BusinessMetrics businessMetrics;
    private final KafkaTemplate<String, Object> kafka;
    private final CouponIssueBatcher batcher;
    private CouponIssuePartitioning partitioning;
    private CouponInitialPublisher initialPublisher;

    @Autowired(required = false)
    void configureInitialPublisher(CouponInitialPublisher publisher) {
        this.initialPublisher = publisher;
    }

    @Autowired(required = false)
    void configurePartitioning(CouponIssuePartitioning partitioning) {
        this.partitioning = partitioning;
    }

    @Autowired(required = false)
    void observeProducer(MeterRegistry registry) {
        registry.gauge("mall.coupon.issue.producer.linger.ms", this, CouponIssueRequests::producerLinger);
    }

    private double producerLinger() {
        try {
            Object configured = kafka.getProducerFactory().getConfigurationProperties().get(ProducerConfig.LINGER_MS_CONFIG);
            return configured == null ? Double.NaN : Long.parseLong(configured.toString());
        } catch (RuntimeException unavailable) {
            return Double.NaN;
        }
    }

    public CouponClaimReceipt lookup(long template, String key) {
        validate(template, key);
        long buyer = UserContext.getRequired();
        var redis = batcher.redisWallet();
        var selected = redis == null ? null : redis.forClaim(template);
        if (selected != null) {
            return redis.lookup(selected, buyer, key);
        }
        var direct = batcher.directWallet();
        return direct == null ? ledger.receipt(template, buyer, key) : direct.lookup(template, buyer, key);
    }

    public void requireVersionedForRedis(long template) {
        var redis = batcher.redisWallet();
        if (redis == null) {
            return;
        }
        UserContext.getRequired();
        if (redis.selected(template) != null) {
            throw new BizException(ResultCode.PARAM_ERROR, "此活动须使用带回执的领取接口");
        }
    }

    @SentinelResource(value = "couponClaim", blockHandler = "blocked")
    public CouponClaimReceipt accept(long template, String key) {
        validate(template, key);
        return issue(template, key);
    }

    public boolean asynchronous() {
        return batcher.asynchronous();
    }

    public CompletionStage<CouponClaimReceipt> acceptAsync(long template, String key) {
        validate(template, key);
        long buyer = UserContext.getRequired();
        AsyncEntry entry;
        try {
            entry = SphU.asyncEntry("couponClaim", EntryType.OUT);
        } catch (BlockException failure) {
            throw sentinelBlocked();
        }
        try {
            return batcher.submit(template, buyer, key, this::throttled)
                    .thenApply(this::finish).whenComplete((value, failure) -> entry.exit());
        } catch (RuntimeException | Error failure) {
            entry.exit();
            throw failure;
        }
    }

    public void acceptUnkeyed(long template) {
        if (template <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        issue(template, "!" + UUID.randomUUID());
    }

    private CouponClaimReceipt issue(long template, String key) {
        long buyer = UserContext.getRequired();
        return finish(batcher.accept(template, buyer, key, this::throttled));
    }

    private CouponClaimReceipt finish(CouponIssueLedger.Acceptance decision) {
        var row = decision.issue();
        if (decision.walletReceipt() != null) {
            return decision.walletReceipt();
        }
        if (batcher.directWallet() != null && !row.delivered()) {
            throw new IllegalStateException("Direct receipt must be committed");
        }
        if (decision.created()) {
            businessMetrics.recordCouponClaim();
            log.debug("Coupon issue accepted claimId={} origin={}", row.claimId(), row.traceId());
            if (batcher.directWallet() != null) {
                metrics.record("accepted", 1);
                metrics.record("delivered", 1);
            } else if (initialPublisher != null && row.requestKey() != null && !row.requestKey().startsWith("!")) {
                initialPublisher.submit(() -> dispatch(decision));
            } else {
                dispatch(decision);
            }
        } else {
            metrics.record("key_reused", 1);
        }
        return row.receipt();
    }

    private void dispatch(CouponIssueLedger.Acceptance decision) {
        var row = decision.issue();
        try {
            String key = Long.toString(row.claimId());
            var message = decision.takeCreated();
            boolean prepared = message != null;
            if (!prepared) {
                message = snapshots.decode(row);
            }
            metrics.observeDispatchSource(prepared);
            Integer partition = partitioning == null ? null : partitioning.partition(row);
            var send = partition == null ? kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, key, message)
                    : kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, partition, key, message);
            send.whenComplete((result, failure) -> {
                if (failure != null) {
                    metrics.record("dispatch_failed", 1);
                    log.warn("Issue dispatch deferred claimId={} origin={}", row.claimId(), row.traceId());
                }
            });
        } catch (RuntimeException failure) {
            metrics.record("dispatch_failed", 1);
            log.warn("Issue dispatch deferred claimId={} origin={}", row.claimId(), row.traceId(), failure);
        }
    }

    public CouponClaimReceipt blocked(long template, String key, BlockException failure) {
        throw sentinelBlocked();
    }

    CouponClaimThrottledException sentinelBlocked() {
        metrics.record("sentinel_rejected", 1);
        return throttled();
    }

    private CouponClaimThrottledException throttled() {
        metrics.record("throttled", 1);
        return new CouponClaimThrottledException();
    }

    private static void validate(long template, String key) {
        if (template <= 0 || key == null || !KEY.matcher(key).matches()) {
            throw new BizException(ResultCode.PARAM_ERROR, "需要有效的模板和 Idempotency-Key");
        }
    }
}
