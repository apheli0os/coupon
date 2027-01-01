package com.mall.coupon.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.impl.CouponIssueDelivery;
import com.mall.coupon.service.impl.RedisCouponWallet;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.TreeMap;

@Slf4j
@Component
@RequiredArgsConstructor
public class CouponClaimConsumer {
    private final UserCouponMapper userCouponMapper;
    private final LuaScriptExecutor luaExecutor;
    private final CouponClaimReservations reservations;
    private final CouponIssueDelivery delivery;
    private RedisCouponWallet redisWallet;

    private volatile int fetchWaitMillis;
    private volatile int fetchMinimumBytes;
    private volatile int heartbeatMillis;
    private DistributionSummary fetched;

    @Autowired(required = false)
    void configureRedisWallet(RedisCouponWallet wallet) {
        redisWallet = wallet;
    }

    @Autowired
    void configureIssueFetch(@Value("${mall.coupon.issue.fetch-wait-ms:0}") int millis, MeterRegistry registry) {
        if (millis < 0 || millis > 250) {
            throw new IllegalArgumentException("Issue fetch wait must be 0..250 ms");
        }
        fetchWaitMillis = millis;
        registry.gauge("mall.coupon.issue.fetch.override.ms", this, consumer -> consumer.fetchWaitMillis);
        fetched = registry.summary("mall.coupon.issue.fetch.records");
    }

    @Autowired
    void configureIssueFetchMinimum(@Value("${mall.coupon.issue.fetch-min-bytes:0}") int bytes, MeterRegistry registry) {
        if (bytes < 0 || bytes > 1048576) {
            throw new IllegalArgumentException("Issue fetch minimum must be 0..1048576 bytes");
        }
        fetchMinimumBytes = bytes;
        registry.gauge("mall.coupon.issue.fetch.override.bytes", this, consumer -> consumer.fetchMinimumBytes);
    }

    @Autowired
    void configureIssueHeartbeat(@Value("${mall.coupon.issue.heartbeat-ms:0}") int millis, MeterRegistry registry) {
        if (millis < 0) {
            throw new IllegalArgumentException("Issue heartbeat must be nonnegative");
        }
        heartbeatMillis = millis;
        registry.gauge("mall.coupon.issue.heartbeat.override.ms", this, consumer -> consumer.heartbeatMillis);
    }

    public String[] issueFetchProperties() {
        var options = new ArrayList<String>(3);
        if (fetchWaitMillis > 0) {
            options.add("fetch.max.wait.ms=" + fetchWaitMillis);
        }
        if (fetchMinimumBytes > 0) {
            options.add("fetch.min.bytes=" + fetchMinimumBytes);
        }
        if (heartbeatMillis > 0) {
            options.add("heartbeat.interval.ms=" + heartbeatMillis);
        }
        return options.toArray(String[]::new);
    }

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_COUPON_ISSUE, groupId = CommonConstant.MQ_GROUP_COUPON_ISSUE,
            properties = "#{__listener.issueFetchProperties()}")
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void onIssue(List<CouponClaimMessage> messages) {
        if (messages != null && !messages.isEmpty()) {
            if (fetched != null) {
                try {
                    fetched.record(messages.size());
                } catch (RuntimeException ignored) {
                }
            }
            delivery.consume(legacyTemplates(messages), true);
        }
    }

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_COUPON_CLAIM, groupId = CommonConstant.MQ_GROUP_COUPON_CLAIM)
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void onMessage(List<CouponClaimMessage> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        var valid = new ArrayList<CouponClaimMessage>(messages.size());
        var tracked = new TreeMap<Long, List<CouponClaimMessage>>();
        boolean malformed = false;
        for (var message : legacyTemplates(messages)) {
            if (message == null || message.getTemplateId() == null || message.getId() == null || message.getUserId() == null) {
                malformed = true;
            } else if (message.tracksReservation()) {
                tracked.computeIfAbsent(message.getTemplateId(), id -> new ArrayList<>()).add(message);
            } else if (claimToken(message)) {
                valid.add(message);
            }
        }
        for (var batch : tracked.values()) {
            if (batch.size() > 1) {
                valid.addAll(reservations.claimBatch(batch));
            } else if (reservations.claim(batch.get(0))) {
                valid.add(batch.get(0));
            }
        }
        if (!valid.isEmpty()) {
            delivery.consume(valid, false);
        }
        if (malformed) {
            throw new DataIntegrityViolationException("Missing coupon reservation identity");
        }
    }

    private List<CouponClaimMessage> legacyTemplates(List<CouponClaimMessage> messages) {
        if (redisWallet == null) {
            return messages;
        }
        var selected = new HashMap<Long, Boolean>();
        return messages.stream().filter(message -> message == null || message.getTemplateId() == null
                || !selected.computeIfAbsent(message.getTemplateId(), id -> redisWallet.selected(id) != null)).toList();
    }

    private boolean claimToken(CouponClaimMessage message) {
        var token = RedisKey.couponClaimToken(message.getTemplateId(), message.getId());
        long[] result = luaExecutor.parse(luaExecutor.execute(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM,
                List.of(token), String.valueOf(message.getId()), RedisKey.TOKEN_TTL_SECONDS));
        if (result[0] == 1L) {
            return true;
        }
        if (userCouponMapper.selectById(message.getId()) == null) {
            log.warn("Claim missing legacy evidence templateId={} claimId={}", message.getTemplateId(), message.getId());
        } else {
            log.info("Ignoring a replay of an existing coupon templateId={} claimId={}", message.getTemplateId(), message.getId());
        }
        return false;
    }
}
