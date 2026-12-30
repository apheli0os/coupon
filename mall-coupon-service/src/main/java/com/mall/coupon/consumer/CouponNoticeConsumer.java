package com.mall.coupon.consumer;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.mall.common.constants.CommonConstant;
import com.mall.common.message.CouponCreditedEvent;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.mapper.CouponCreditNoticeMapper;
import com.mall.coupon.mapper.CouponCreditNoticeMapper.Grant;
import com.mall.coupon.mapper.UserCouponMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.TreeSet;

@Component
@ConditionalOnProperty(name = "mall.coupon.issue.credited-events.enabled", havingValue = "true")
public class CouponNoticeConsumer {
    private final ObjectReader reader;
    private final CouponCreditNoticeMapper notices;
    private final UserCouponMapper wallets;
    private final Counter invalid;
    private final Counter unconfirmed;
    private final Counter mismatch;
    private final Counter verified;

    public CouponNoticeConsumer(ObjectMapper json, CouponCreditNoticeMapper notices, UserCouponMapper wallets, MeterRegistry registry) {
        reader = json.readerFor(CouponCreditedEvent.class)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT);
        this.notices = notices;
        this.wallets = wallets;
        invalid = counter(registry, "invalid");
        unconfirmed = counter(registry, "unconfirmed");
        mismatch = counter(registry, "wallet_mismatch");
        verified = counter(registry, "verified");
    }

    private static Counter counter(MeterRegistry registry, String result) {
        return registry.counter("mall.coupon.credit.audit", "result", result);
    }

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_COUPON_CREDITED, groupId = "coupon-credit-inbox-v1",
            containerFactory = "couponNoticeKafkaListenerFactory")
    public void consume(List<ConsumerRecord<byte[], byte[]>> records) {
        var ids = new TreeSet<Long>();
        for (var record : records) {
            long id = decode(record);
            if (id > 0) {
                ids.add(id);
            } else {
                invalid.increment();
            }
        }
        if (ids.isEmpty()) {
            return;
        }
        var grants = notices.confirmed(List.copyOf(ids));
        if (grants.size() < ids.size()) {
            unconfirmed.increment(ids.size() - grants.size());
        }
        if (!grants.isEmpty()) {
            audit(grants);
        }
    }

    private long decode(ConsumerRecord<byte[], byte[]> record) {
        if (record.value() == null || record.value().length > 512 || record.key() == null) {
            return 0;
        }
        try {
            CouponCreditedEvent event = reader.readValue(record.value());
            if (event != null && Arrays.equals(record.key(), Long.toString(event.claimId()).getBytes(StandardCharsets.US_ASCII))) {
                return event.claimId();
            }
        } catch (IOException invalidEvent) {
            return 0;
        }
        return 0;
    }

    private void audit(List<Grant> grants) {
        var users = grants.stream().map(Grant::userId).distinct().toList();
        var ids = grants.stream().map(Grant::claimId).toList();
        var remaining = new HashMap<Long, UserCoupon>();
        for (var coupon : wallets.issuedCoupons(users, ids)) {
            remaining.merge(coupon.getId(), coupon, (prior, duplicate) -> new UserCoupon());
        }
        var valid = new ArrayList<Grant>();
        for (var grant : grants) {
            var coupon = remaining.get(grant.claimId());
            if (coupon != null && Long.valueOf(grant.userId()).equals(coupon.getUserId())
                    && Long.valueOf(grant.templateId()).equals(coupon.getTemplateId())) {
                valid.add(grant);
            } else {
                mismatch.increment();
            }
        }
        if (!valid.isEmpty()) {
            valid.sort(Comparator.comparingLong(Grant::claimId));
            notices.recordGrants(valid);
            verified.increment(valid.size());
        }
    }
}
