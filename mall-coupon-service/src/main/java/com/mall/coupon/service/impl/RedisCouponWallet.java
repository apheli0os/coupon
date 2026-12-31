package com.mall.coupon.service.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.message.RedisWalletTask;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import com.mall.coupon.service.impl.CouponIssueLedger.Outcome;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import com.mall.coupon.service.impl.RedisCouponGrants.Grant;
import com.mall.coupon.service.impl.RedisCouponWalletRows.WalletCheck;
import com.mall.coupon.service.impl.RedisCouponWalletRows.WalletRow;
import io.micrometer.core.instrument.MeterRegistry;
import jdk.jfr.AnnotationElement;
import jdk.jfr.Enabled;
import jdk.jfr.EventFactory;
import jdk.jfr.FlightRecorder;
import jdk.jfr.Name;
import jdk.jfr.StackTrace;
import jdk.jfr.ValueDescriptor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

@Slf4j
@Component
@Profile("redis-wallet-trial")
public final class RedisCouponWallet {
    static final int MAX_BATCH = 256;

    private final CouponTemplateMapper templates;
    private final RedisCouponGrants grants;
    private final RedisCouponWalletRows rows;
    private final ObjectProvider<CouponDeliverySignals> signals;
    private final MeterRegistry metrics;
    private final Cache<Long, CouponTemplate> active = Caffeine.newBuilder().maximumSize(1024)
            .expireAfterWrite(Duration.ofSeconds(30)).build();
    private RedisWalletKafka kafka;

    RedisCouponWallet(CouponTemplateMapper templates, RedisCouponGrants grants, RedisCouponWalletRows rows,
                      ObjectProvider<CouponDeliverySignals> signals, MeterRegistry metrics) {
        this.templates = templates;
        this.grants = grants;
        this.rows = rows;
        this.signals = signals;
        this.metrics = metrics;
    }

    @Autowired(required = false)
    void configureKafka(RedisWalletKafka publisher) {
        kafka = publisher;
    }

    CouponTemplate forClaim(long template) {
        var known = active.getIfPresent(template);
        if (known != null) {
            return known;
        }
        var current = selected(template);
        if (current != null && Integer.valueOf(CouponEnums.TEMPLATE_ACTIVE).equals(current.getStatus())) {
            active.put(template, current);
        }
        return current;
    }

    public CouponTemplate selected(long template) {
        long start = System.nanoTime();
        var current = templates.findReadOnly(template);
        duration("redis_template", start);
        return current != null && current.usesRedisInventory() ? current : null;
    }

    void pinSeedEpoch(String epoch) {
        grants.pinSeedEpoch(epoch);
    }

    void seed(CouponTemplate template) {
        template.setRedisIssueEpoch(grants.seed(template));
    }

    void open(CouponTemplate template) {
        grants.open(template);
    }

    public void close(CouponTemplate template) {
        grants.close(template);
        active.invalidate(template.getId());
    }

    public boolean published(CouponTemplate template) {
        return grants.published(template);
    }

    List<Outcome> accept(CouponTemplate template, List<Request> requests) {
        if (requests.stream().anyMatch(request -> request.key().startsWith("!"))) {
            var valid = requests.stream().filter(request -> !request.key().startsWith("!")).toList();
            var admitted = (valid.isEmpty() ? List.<Outcome>of() : acceptKeyed(template, valid)).iterator();
            return requests.stream().map(request -> request.key().startsWith("!")
                    ? new Outcome(null, new BizException(ResultCode.PARAM_ERROR, "此活动须使用带原请求键的领取接口"))
                    : admitted.next()).toList();
        }
        return acceptKeyed(template, requests);
    }

    private List<Outcome> acceptKeyed(CouponTemplate template, List<Request> requests) {
        List<Decision> decisions;
        try {
            long start = System.nanoTime();
            var values = grants.allocate(template, requests);
            duration("redis_allocate", start);
            decisions = new ArrayList<>(requests.size());
            for (int index = 0; index < requests.size(); index++) {
                var request = requests.get(index);
                decisions.add(decision(request, values.get(index)));
            }
        } catch (RuntimeException failure) {
            log.debug("Redis coupon allocation unconfirmed template={}", template.getId(), failure);
            decisions = Collections.nCopies(requests.size(), Decision.UNKNOWN);
        }
        var candidates = new LinkedHashMap<RequestKey, Decision>();
        for (int index = 0; index < requests.size(); index++) {
            var decision = decisions.get(index);
            if (decision.refusal() == null) {
                var request = requests.get(index);
                candidates.putIfAbsent(new RequestKey(request.buyer(), request.key()), decision);
            }
        }
        var resolved = resolve(template, candidates, kafka);
        long unknown = candidates.values().stream().filter(candidate -> candidate.grant() == null).count();
        if (unknown > 0) {
            record("allocation_unknown", (int) unknown);
        }
        var outcomes = new ArrayList<Outcome>(requests.size());
        for (int index = 0; index < requests.size(); index++) {
            var request = requests.get(index);
            var decision = decisions.get(index);
            if (decision.refusal() == ResultCode.COUPON_NOT_STARTED) {
                outcomes.add(new Outcome(null, new BizException(decision.refusal())));
            } else if (decision.refusal() != null) {
                outcomes.add(outcome(template, request, CouponClaimReceipt.rejected(decision.refusal().getCode())));
            } else {
                var resolution = resolved.get(new RequestKey(request.buyer(), request.key()));
                outcomes.add(resolution.conflict() ? new Outcome(null, walletConflict())
                        : outcome(template, request, resolution.receipt()));
            }
        }
        return List.copyOf(outcomes);
    }

    private Decision decision(Request request, String value) {
        if (value.startsWith(RedisCouponGrants.NEW)) {
            var grant = grants.grant(request.buyer(), request.key(), value.substring(RedisCouponGrants.NEW.length()));
            return new Decision(grant, null, WalletAction.INSERT);
        }
        return switch (value) {
            case RedisCouponGrants.UNKNOWN -> Decision.UNKNOWN;
            case "NOT_STARTED" -> new Decision(ResultCode.COUPON_NOT_STARTED);
            case "ENDED" -> new Decision(ResultCode.COUPON_ENDED);
            case "SOLD_OUT" -> new Decision(ResultCode.COUPON_SOLD_OUT);
            case "LIMIT" -> new Decision(ResultCode.COUPON_LIMIT_EXCEEDED);
            default -> new Decision(grants.grant(request.buyer(), request.key(), value), null,
                    value.startsWith(RedisCouponGrants.EXPIRED) ? WalletAction.EXPIRED : WalletAction.LOOKUP);
        };
    }

    private static Outcome outcome(CouponTemplate template, Request request, CouponClaimReceipt receipt) {
        long id = receipt.claimId() == null ? 0 : Long.parseLong(receipt.claimId());
        var issue = new CouponIssue(id, template.getId(), request.buyer(), template.getMerchantId(), request.key(), 0,
                null, request.traceId(), 0, receipt.state() == CouponClaimReceipt.State.DELIVERED);
        return new Outcome(new Acceptance(issue, false, null, receipt), null);
    }

    CouponClaimReceipt lookup(CouponTemplate template, long buyer, String key) {
        try {
            String value = readGrant(template, buyer, key);
            var original = decodeGrant(buyer, key, value);
            if (original != null) {
                var receipts = signals.getIfAvailable();
                if (receipts != null && receipts.confirmed(template.getId(), buyer, original.id(), key)) {
                    return CouponClaimReceipt.of(original.id(), true);
                }
            }
            var committed = rows.lookup(template, buyer, key);
            if (committed != null) {
                return checkCommittedGrant(original, committed);
            }
            if (RedisCouponGrants.ABSENT.equals(value)) {
                return null;
            }
            if (original == null) {
                return CouponClaimReceipt.unknown();
            }
            if (value.startsWith(RedisCouponGrants.EXPIRED)) {
                return CouponClaimReceipt.expiredUndelivered(original.id());
            }
            return expired(template, original) ? rows.confirmExpiry(template, original) : CouponClaimReceipt.of(original.id(), false);
        } catch (DataIntegrityViolationException conflict) {
            throw walletConflict();
        } catch (RuntimeException failure) {
            log.debug("Redis coupon lookup unconfirmed template={}", template.getId(), failure);
            return CouponClaimReceipt.unknown();
        }
    }

    private String readGrant(CouponTemplate template, long buyer, String key) {
        try {
            return grants.lookup(template, buyer, key);
        } catch (RuntimeException unavailable) {
            return RedisCouponGrants.UNKNOWN;
        }
    }

    private Grant decodeGrant(long buyer, String key, String value) {
        return value == null || RedisCouponGrants.UNKNOWN.equals(value) || RedisCouponGrants.ABSENT.equals(value)
                ? null : grants.grant(buyer, key, value);
    }

    private static CouponClaimReceipt checkCommittedGrant(Grant grant, CouponClaimReceipt committed) {
        if (grant != null && !Long.toString(grant.id()).equals(committed.claimId())) {
            throw new DataIntegrityViolationException("Redis coupon wallet ID differs from original allocation");
        }
        return committed;
    }

    private Map<RequestKey, Resolution> resolve(CouponTemplate template, Map<RequestKey, Decision> candidates,
                                                RedisWalletKafka publisher) {
        if (candidates.isEmpty()) {
            return Map.of();
        }
        var resolutions = new LinkedHashMap<RequestKey, Resolution>();
        var unresolved = new ArrayList<Grant>();
        var lookups = candidates.entrySet().stream()
                .filter(entry -> entry.getValue().action() != WalletAction.INSERT)
                .map(Map.Entry::getKey).toList();
        Map<RequestKey, WalletRow> existing;
        try {
            existing = lookups.isEmpty() ? Map.of() : rows.lookup(template, lookups);
        } catch (RuntimeException failure) {
            record("lookup_unconfirmed", lookups.size());
            candidates.forEach((key, decision) -> resolutions.put(key, Resolution.waiting(decision.grant())));
            return resolutions;
        }
        var elapsed = new ArrayList<Grant>();
        var delivered = new ArrayList<Grant>();
        for (var candidate : candidates.entrySet()) {
            var key = candidate.getKey();
            var decision = candidate.getValue();
            var grant = decision.grant();
            var row = existing.get(key);
            if (row != null) {
                try {
                    resolutions.put(key, Resolution.of(row.receipt(template, grant)));
                    if (grant != null) {
                        delivered.add(grant);
                    }
                } catch (DataIntegrityViolationException conflict) {
                    resolutions.put(key, conflict(template));
                }
            } else if (grant == null) {
                resolutions.put(key, Resolution.of(CouponClaimReceipt.unknown()));
            } else if (decision.action() == WalletAction.EXPIRED) {
                resolutions.put(key, Resolution.of(CouponClaimReceipt.expiredUndelivered(grant.id())));
            } else if (expired(template, grant)) {
                elapsed.add(grant);
            } else {
                unresolved.add(grant);
            }
        }
        acknowledge(template, delivered);
        if (!elapsed.isEmpty()) {
            verifyBatch(template, elapsed, resolutions, false);
        }
        if (publisher != null) {
            var fresh = new ArrayList<Grant>();
            for (var grant : unresolved) {
                resolutions.put(grant.identity(), Resolution.waiting(grant));
                if (candidates.get(grant.identity()).action() == WalletAction.INSERT) {
                    fresh.add(grant);
                }
            }
            if (!fresh.isEmpty()) {
                long start = System.nanoTime();
                publisher.publish(template, fresh);
                duration("redis_enqueue", start);
            }
        } else if (!unresolved.isEmpty()) {
            persist(template, unresolved, resolutions, true);
        }
        return resolutions;
    }

    void consume(CouponTemplate template, List<RedisWalletTask> tasks) {
        var candidates = new LinkedHashMap<RequestKey, Decision>();
        long start = System.nanoTime();
        for (var grant : grants.outstanding(template, tasks)) {
            candidates.putIfAbsent(grant.identity(), new Decision(grant, null, WalletAction.INSERT));
        }
        duration("redis_authorize_delivery", start);
        var results = resolve(template, candidates, null);
        record("kafka_replayed_or_stale", tasks.size() - candidates.size());
        for (var resolution : results.values()) {
            if (resolution.conflict() || resolution.receipt().state() == CouponClaimReceipt.State.PENDING) {
                record("kafka_unresolved", 1);
            }
        }
    }

    private void markExpired(CouponTemplate template, Grant grant) {
        try {
            grants.expire(template, grant);
        } catch (RuntimeException failure) {
            record("expire_unconfirmed", 1);
        }
    }

    private static boolean expired(CouponTemplate template, Grant grant) {
        return !CouponIssueSnapshot.expiry(template, grant.allocatedAt()).isAfter(LocalDateTime.now());
    }

    CouponClaimReceipt expedite(CouponTemplate template, long buyer, String key, boolean enabled,
                                Consumer<CouponClaimMessage> validate) {
        if (!enabled) {
            return lookup(template, buyer, key);
        }
        Grant grant;
        try {
            var committed = rows.lookup(template, buyer, key);
            if (committed != null) {
                return checkCommittedGrant(decodeGrant(buyer, key, readGrant(template, buyer, key)), committed);
            }
            String value = grants.lookup(template, buyer, key);
            if (RedisCouponGrants.ABSENT.equals(value)) {
                return null;
            }
            if (RedisCouponGrants.UNKNOWN.equals(value)) {
                return CouponClaimReceipt.unknown();
            }
            grant = grants.grant(buyer, key, value);
            if (value.startsWith(RedisCouponGrants.EXPIRED)) {
                return CouponClaimReceipt.expiredUndelivered(grant.id());
            }
        } catch (DataIntegrityViolationException conflict) {
            throw walletConflict();
        } catch (RuntimeException failure) {
            log.debug("Redis coupon expedite lookup unconfirmed template={}", template.getId(), failure);
            return CouponClaimReceipt.unknown();
        }
        var resolved = new LinkedHashMap<RequestKey, Resolution>();
        if (expired(template, grant)) {
            verifyBatch(template, List.of(grant), resolved, false);
        } else {
            validate.accept(CouponIssueSnapshot.create(template, buyer, grant.id(), grant.allocatedAt()));
            persist(template, List.of(grant), resolved, false);
        }
        return resolved.get(grant.identity()).checkedReceipt();
    }

    @Scheduled(fixedDelayString = "${mall.coupon.redis-wallet.recovery-ms:250}", initialDelay = 1000)
    public void recover() {
        try {
            if (kafka != null && !kafka.canRecover()) {
                return;
            }
            for (long id : grants.dueTemplates()) {
                recoverTemplate(id);
            }
        } catch (RuntimeException failure) {
            record("scan_unconfirmed", 1);
            log.debug("Redis coupon recovery schedule unconfirmed", failure);
        }
    }

    private void recoverTemplate(long id) {
        try {
            var template = selected(id);
            if (template != null) {
                var due = grants.pending(template);
                if (kafka != null) {
                    if (!due.isEmpty()) {
                        record("kafka_redrive", due.size());
                        kafka.publish(template, due);
                    }
                } else {
                    var candidates = new LinkedHashMap<RequestKey, Decision>();
                    due.forEach(grant -> candidates.put(grant.identity(), new Decision(grant, null, WalletAction.LOOKUP)));
                    resolve(template, candidates, null);
                }
            }
        } catch (RuntimeException failure) {
            record("scan_unconfirmed", 1);
            log.debug("Redis coupon recovery scan unconfirmed template={}", id, failure);
        }
    }

    private void persist(CouponTemplate template, List<Grant> batch, Map<RequestKey, Resolution> resolutions, boolean retryMissing) {
        long start = System.nanoTime();
        try {
            rows.persist(template, batch);
        } catch (DuplicateKeyException | RedisCouponWalletRows.DeadlineReached failure) {
            verifyBatch(template, batch, resolutions, retryMissing);
            return;
        } catch (RuntimeException failure) {
            record("commit_unconfirmed", 1);
            log.debug("Redis coupon wallet commit unconfirmed template={}", template.getId(), failure);
            verifyBatch(template, batch, resolutions, false);
            return;
        }
        long observed = System.currentTimeMillis();
        duration("redis_wallet_commit", start);
        try {
            if (FlightRecorder.isInitialized()) {
                CommitMark.observe(template.getId(), batch, observed);
            }
        } catch (RuntimeException | LinkageError ignored) {
            record("commit_trace_failure", batch.size());
        }
        record("wallet_inserted_rows", batch.size());
        record("wallet_commits", 1);
        batch.forEach(grant -> resolutions.put(grant.identity(), Resolution.of(CouponClaimReceipt.of(grant.id(), true))));
        acknowledge(template, batch);
    }

    private void verifyBatch(CouponTemplate template, List<Grant> batch, Map<RequestKey, Resolution> resolutions, boolean retryMissing) {
        WalletCheck check;
        try {
            check = rows.inspect(template, batch);
        } catch (RuntimeException failure) {
            record("lookup_unconfirmed", batch.size());
            batch.forEach(grant -> resolutions.put(grant.identity(), Resolution.waiting(grant)));
            return;
        }
        var delivered = new ArrayList<Grant>();
        var missing = new ArrayList<Grant>();
        for (var grant : batch) {
            try {
                var receipt = check.receipt(template, grant);
                resolutions.put(grant.identity(), Resolution.of(receipt));
                if (receipt.state() == CouponClaimReceipt.State.DELIVERED) {
                    delivered.add(grant);
                } else if (receipt.state() == CouponClaimReceipt.State.EXPIRED_UNDELIVERED) {
                    markExpired(template, grant);
                } else if (retryMissing && receipt.state() == CouponClaimReceipt.State.PENDING) {
                    missing.add(grant);
                }
            } catch (DataIntegrityViolationException conflict) {
                resolutions.put(grant.identity(), conflict(template));
            }
        }
        acknowledge(template, delivered);
        if (!missing.isEmpty() && missing.size() < batch.size()) {
            persist(template, missing, resolutions, false);
        }
    }

    private void acknowledge(CouponTemplate template, List<Grant> batch) {
        if (batch.isEmpty()) {
            return;
        }
        try {
            long start = System.nanoTime();
            grants.acknowledge(template, batch);
            duration("redis_remove_pending", start);
        } catch (RuntimeException failure) {
            record("ack_unconfirmed", 1);
        }
        try {
            var notifier = signals.getIfAvailable();
            if (notifier != null) {
                var delivered = batch.stream().map(grant -> new CouponIssue(grant.id(), template.getId(), grant.buyer(),
                        template.getMerchantId(), grant.key(), 0, null, null, 0, true)).toList();
                notifier.afterConfirmation(delivered, delivered.size());
            }
        } catch (RuntimeException failure) {
            record("notification_unconfirmed", 1);
        }
    }

    private void duration(String phase, long start) {
        long elapsed = System.nanoTime() - start;
        try {
            metrics.timer("mall.coupon.redis.wallet.stage", "phase", phase).record(elapsed, TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
            return;
        }
    }

    private void record(String operation, int count) {
        try {
            metrics.counter("mall.coupon.redis.wallet", "operation", operation).increment(count);
        } catch (RuntimeException ignored) {
            return;
        }
    }

    private Resolution conflict(CouponTemplate template) {
        record("wallet_conflict", 1);
        log.warn("Redis coupon wallet identity or snapshot conflict template={}", template.getId());
        return new Resolution(CouponClaimReceipt.unknown(), true);
    }

    private static BizException walletConflict() {
        return new BizException(409, "原请求与用户券记录不一致");
    }

    private static final class CommitMark {
        private static final EventFactory FACTORY = EventFactory.create(
                List.of(new AnnotationElement(Name.class, "mall.WalletCommitted"),
                        new AnnotationElement(Enabled.class, false), new AnnotationElement(StackTrace.class, false)),
                List.of(new ValueDescriptor(long.class, "template"), new ValueDescriptor(long.class, "claim"),
                        new ValueDescriptor(long.class, "epochMillis")));

        static void observe(long template, List<Grant> committed, long observed) {
            if (!FACTORY.getEventType().isEnabled()) {
                return;
            }
            for (var grant : committed) {
                var event = FACTORY.newEvent();
                event.set(0, template);
                event.set(1, grant.id());
                event.set(2, observed);
                event.commit();
            }
        }
    }

    private enum WalletAction { INSERT, LOOKUP, EXPIRED }

    private record Decision(Grant grant, ResultCode refusal, WalletAction action) {
        private static final Decision UNKNOWN = new Decision(null, null, WalletAction.LOOKUP);

        private Decision(ResultCode refusal) {
            this(null, refusal, WalletAction.LOOKUP);
        }
    }

    private record Resolution(CouponClaimReceipt receipt, boolean conflict) {
        static Resolution waiting(Grant grant) {
            return of(grant == null ? CouponClaimReceipt.unknown() : CouponClaimReceipt.of(grant.id(), false));
        }

        static Resolution of(CouponClaimReceipt receipt) {
            return new Resolution(receipt, false);
        }

        CouponClaimReceipt checkedReceipt() {
            if (conflict) {
                throw walletConflict();
            }
            return receipt;
        }
    }
}
