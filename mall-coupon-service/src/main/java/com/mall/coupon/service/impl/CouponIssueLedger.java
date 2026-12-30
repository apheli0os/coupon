package com.mall.coupon.service.impl;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.trace.TraceIdSupport;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.mall.coupon.mapper.CouponTemplateBucketMapper.BucketRow;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.CouponClaimReservations;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

@Component
@Slf4j
public class CouponIssueLedger {
    private final CouponTemplateMapper templates;
    private final CouponIssueMapper issues;
    private final CouponIssueWallet wallet;
    private final CouponIssueHolds holds;
    private final CouponIssueSnapshot snapshots;
    private final CouponIssueTransactions transactions;
    private final IdGenerator ids;
    private final CouponIssueMetrics metrics;
    private final CouponClaimReservations reservations;
    private final boolean optimisticConfirm;
    private volatile Counter optimisticConfirmHits;
    private boolean batchQuotaRead;
    private volatile boolean combinedBucketView;
    private volatile boolean fusedBucketPreflight;
    private volatile boolean reuseCreated;
    private volatile boolean combinedPreflight;
    private volatile boolean singlePreflight;
    private Counter singlePreflightHits;
    private Counter preflightFresh;
    private Counter preflightHistory;
    private Counter preflightFailed;
    private Counter fusedFresh;
    private Counter fusedHistory;
    private Counter fusedFallback;
    private Counter batchQuotaHits;
    private CouponIssueShardExecutor admissionReads;
    private volatile CouponTemplateBuckets templateBuckets;
    private volatile CouponIssueBatchStore batchStore;
    private volatile boolean preparedDeliveryRead;
    private final CouponTemplateGate templateGate = new CouponTemplateGate();
    private final Map<Long, ArrayDeque<ConfirmTicket>> confirmLanes = new HashMap<>();

    public CouponIssueLedger(CouponTemplateMapper templates,
                             CouponIssueMapper issues,
                             CouponIssueWallet wallet,
                             CouponIssueHolds holds,
                             CouponIssueSnapshot snapshots,
                             CouponIssueTransactions transactions,
                             IdGenerator ids,
                             CouponIssueMetrics metrics,
                             CouponClaimReservations reservations) {
        this(templates, issues, wallet, holds, snapshots, transactions, ids, metrics, reservations, false);
    }

    @Autowired
    public CouponIssueLedger(CouponTemplateMapper templates,
                             CouponIssueMapper issues,
                             CouponIssueWallet wallet,
                             CouponIssueHolds holds,
                             CouponIssueSnapshot snapshots,
                             CouponIssueTransactions transactions,
                             IdGenerator ids,
                             CouponIssueMetrics metrics,
                             CouponClaimReservations reservations,
                             @Value("${mall.coupon.issue.optimistic-confirm:false}") boolean optimisticConfirm) {
        this.templates = templates;
        this.issues = issues;
        this.wallet = wallet;
        this.holds = holds;
        this.snapshots = snapshots;
        this.transactions = transactions;
        this.ids = ids;
        this.metrics = metrics;
        this.reservations = reservations;
        this.optimisticConfirm = optimisticConfirm;
    }

    @Autowired(required = false)
    void bindOptimisticConfirmGauge(ObjectProvider<MeterRegistry> registryProvider) {
        try {
            registerOptimisticConfirmGauge(registryProvider == null ? null : registryProvider.getIfUnique());
        } catch (RuntimeException failure) {
            log.warn("Failed to resolve MeterRegistry for mall.coupon.issue.optimistic_confirm", failure);
        }
    }

    @Autowired
    void configureBatchQuota(Environment environment, MeterRegistry registry) {
        boolean sharded = environment.acceptsProfiles(Profiles.of("sharding"));
        reuseCreated = environment.getProperty("mall.coupon.issue.reuse-created-dispatch", Boolean.class, false);
        registry.gauge("mall.coupon.issue.reuse.created", this, ledger -> ledger.reuseCreated ? 1.0 : 0.0);
        preparedDeliveryRead = !sharded && environment.getProperty("mall.coupon.issue.prepared-delivery-read", Boolean.class, false);
        boolean shardingAllowed = environment.getProperty("mall.coupon.issue.sharding-batch-quota-read", Boolean.class, false);
        batchQuotaRead = (!sharded || shardingAllowed)
                && environment.getProperty("mall.coupon.issue.batch-quota-read", Boolean.class, false);
        registry.gauge("mall.coupon.issue.batch_quota_read", this, ledger -> ledger.batchQuotaRead ? 1.0 : 0.0);
        preflightFresh = registry.counter("mall.coupon.issue.preflight.requests", "outcome", "fresh");
        preflightHistory = registry.counter("mall.coupon.issue.preflight.requests", "outcome", "history");
        preflightFailed = registry.counter("mall.coupon.issue.preflight.requests", "outcome", "failed");
        batchQuotaHits = registry.counter("mall.checkout.optimization.hits", "path", "batch_quota_read");
        combinedPreflight = !sharded && batchQuotaRead
                && environment.getProperty("mall.coupon.issue.combined-preflight", Boolean.class, false);
        singlePreflightHits = registry.counter("mall.coupon.issue.single.preflight.hits");
        singlePreflight = combinedPreflight
                && environment.getProperty("mall.coupon.issue.single-preflight", Boolean.class, false);
        registry.gauge("mall.coupon.issue.single.preflight.enabled", this, ledger -> ledger.singlePreflightAvailable() ? 1 : 0);
        combinedBucketView = combinedPreflight
                && environment.getProperty("mall.coupon.issue.combined-bucket-view", Boolean.class, false);
        fusedFresh = registry.counter("mall.coupon.issue.fused.bucket.requests", "outcome", "fresh");
        fusedHistory = registry.counter("mall.coupon.issue.fused.bucket.requests", "outcome", "history");
        fusedFallback = registry.counter("mall.coupon.issue.fused.bucket.requests", "outcome", "fallback");
        fusedBucketPreflight = combinedBucketView
                && environment.getProperty("mall.coupon.issue.fused-bucket-preflight", Boolean.class, false);
        registry.gauge("mall.coupon.issue.fused.bucket.enabled", this, ledger -> ledger.fusedBucketAvailable() ? 1 : 0);
        registry.gauge("mall.coupon.issue.ledger.bucket.view.enabled", this,
                ledger -> ledger.combinedBucketView && ledger.hasStripedBuckets() && ledger.preflightAvailable() ? 1 : 0);
        registry.gauge("mall.coupon.issue.ledger.delivery.prepared", this,
                ledger -> ledger.preparedDeliveryRead && ledger.batchStore != null ? 1 : 0);
        registry.gauge("mall.coupon.issue.preflight.enabled", this, ledger -> ledger.preflightAvailable() ? 1 : 0);
    }

    @Autowired(required = false)
    void attachBatchStore(CouponIssueBatchStore store) {
        batchStore = store.enabled() ? store : null;
    }

    @Autowired(required = false)
    void attachTemplateBuckets(CouponTemplateBuckets buckets) {
        templateBuckets = buckets;
    }

    @Autowired
    void configureAdmissionReads(@Value("${mall.coupon.issue.admission-read-parallelism:2}") int parallelism) {
        admissionReads = new CouponIssueShardExecutor(parallelism);
    }

    @PreDestroy
    void closeAdmissionReads() {
        if (admissionReads != null) {
            admissionReads.close();
        }
    }

    void registerOptimisticConfirmGauge(MeterRegistry registry) {
        if (registry == null) {
            return;
        }
        try {
            registry.gauge("mall.coupon.issue.optimistic_confirm", this,
                    ledger -> ledger.optimisticConfirm ? 1.0 : 0.0);
        } catch (RuntimeException failure) {
            log.warn("Failed to register gauge mall.coupon.issue.optimistic_confirm", failure);
        }
        try {
            optimisticConfirmHits = registry.counter("mall.checkout.optimization.hits", "path", "optimistic_confirm");
        } catch (RuntimeException failure) {
            optimisticConfirmHits = null;
            log.warn("Failed to register counter mall.checkout.optimization.hits", failure);
        }
    }

    private void recordOptimisticConfirmHit(int confirmedRows) {
        var counter = optimisticConfirmHits;
        if (counter == null || confirmedRows <= 0) {
            return;
        }
        try {
            counter.increment(confirmedRows);
        } catch (RuntimeException failure) {
            log.warn("Failed to increment counter mall.checkout.optimization.hits", failure);
        }
    }

    private static final int CONFIRM_BATCH_LIMIT = 256;

    private enum BucketAdmission { RESERVE, FUSED, LOCK }

    private static final class RetryLockedAdmission extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final boolean history;

        private RetryLockedAdmission() {
            this(false);
        }

        private RetryLockedAdmission(boolean history) {
            this.history = history;
        }
    }

    private static final class ConfirmTicket {
        private final List<Long> ids;
        private final Map<Long, Long> userById;
        private final Semaphore ready = new Semaphore(0);
        private boolean leader;
        private int credited;
        private boolean fallback;
        private Throwable failure;

        private ConfirmTicket(List<Long> ids, Map<Long, Long> userById) {
            this.ids = ids;
            this.userById = userById;
        }

        private void promote() {
            leader = true;
            ready.release();
        }
    }

    static final class FirstDispatch {
        private final CouponIssue source;
        private CouponClaimMessage message;

        private FirstDispatch(CouponIssue source, CouponClaimMessage message) {
            this.source = source;
            this.message = message;
        }

        private synchronized CouponClaimMessage take() {
            var original = message;
            message = null;
            return original;
        }
    }

    public record Acceptance(CouponIssue issue, boolean created, @JsonIgnore FirstDispatch first) {
        public Acceptance(CouponIssue issue, boolean created) {
            this(issue, created, null);
        }

        public Acceptance {
            if (first != null && (!created || first.source != issue || issue.delivered())) {
                throw new DataIntegrityViolationException("Unrelated initial coupon message");
            }
        }

        CouponClaimMessage takeCreated() {
            return first == null ? null : first.take();
        }
    }

    public record Request(long buyer, String key, String traceId) {
        private RequestKey identity() {
            return new RequestKey(buyer, key);
        }
    }

    public record Outcome(Acceptance acceptance, RuntimeException failure) {
        public Outcome {
            if ((acceptance == null) == (failure == null)) {
                throw new IllegalArgumentException("Expected exactly one coupon admission result");
            }
        }

        Acceptance result() {
            if (failure != null) {
                throw failure;
            }
            return acceptance;
        }
    }

    private static final class HoldRefused extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final RequestKey request;

        private HoldRefused(RequestKey request, BizException refusal) {
            super(refusal);
            this.request = request;
        }
    }

    public Acceptance acceptBucket(long template, int bucket, Request request) {
        CouponTemplateBuckets buckets = templateBuckets;
        if (buckets == null || !buckets.enabled()) {
            return acceptOne(template, request);
        }
        return acceptBucketBatch(template, bucket, List.of(request)).get(0).result();
    }

    public List<Outcome> acceptBucketBatch(long template, int bucket, List<Request> requests) {
        CouponTemplateBuckets buckets = templateBuckets;
        if (buckets == null || !buckets.enabled()) {
            return acceptBatch(template, requests);
        }
        if (requests.isEmpty()) {
            return List.of();
        }
        for (var request : requests) {
            if (buckets.bucketOf(request.buyer()) != bucket) {
                throw new IllegalArgumentException("Coupon bucket batch contains buyer from another bucket");
            }
        }
        var missing = new LinkedHashMap<RequestKey, Request>();
        requests.forEach(request -> missing.putIfAbsent(request.identity(), request));
        var outcomes = new HashMap<RequestKey, Outcome>();
        var started = System.nanoTime();
        boolean fused = fusedBucketAvailable() && buckets.isProvisioned(template)
                && missing.size() == requests.size() && !TransactionSynchronizationManager.isActualTransactionActive()
                && missing.keySet().stream().allMatch(key -> externalKey(key.key()));
        var preflight = fused ? Optional.<Map<Long, Long>>empty() : initialWallet(template, missing, true);
        if (!fused && preflight.isEmpty()) {
            loadExisting(template, missing, outcomes);
        }
        if (!missing.isEmpty()) {
            if (!buckets.ensureProvisioned(template)) {
                throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
            }
            try {
                admitBucketWithBoundedRetry(template, bucket, buckets, missing, outcomes, preflight, started, fused);
            } catch (RuntimeException failure) {
                if (outcomes.isEmpty()) {
                    throw failure;
                }
                missing.keySet().forEach(key -> outcomes.putIfAbsent(key, new Outcome(null, failure)));
            }
        }
        var ordered = new ArrayList<Outcome>(requests.size());
        for (var request : requests) {
            var key = request.identity();
            var outcome = outcomes.get(key);
            ordered.add(outcome);
            if (outcome.acceptance() != null && outcome.acceptance().created()) {
                outcomes.put(key, reused(outcome.acceptance().issue()));
            }
        }
        return List.copyOf(ordered);
    }

    private void admitBucketWithBoundedRetry(long template, int bucket, CouponTemplateBuckets buckets,
                                             Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes,
                                             Optional<Map<Long, Long>> preflight, long startedNanos, boolean fused) {
        int holdRetries = 0;
        int rebalanceBudget = buckets.autoRebalanceEnabled() ? buckets.bucketCount() : 0;
        boolean first = true;
        BucketAdmission next = fused ? BucketAdmission.FUSED : BucketAdmission.RESERVE;
        while (!missing.isEmpty()) {
            var attempt = next;
            next = BucketAdmission.RESERVE;
            Map<Long, Long> baseline = attempt == BucketAdmission.FUSED ? Map.of()
                    : first && preflight.isPresent() ? preflight.get() : walletBaseline(template, missing, outcomes);
            if (first) {
                metrics.observeWait("admission_prelock", startedNanos);
                first = false;
            }
            if (missing.isEmpty()) {
                return;
            }
            try {
                long started = System.nanoTime();
                var decisions = new HashMap<RequestKey, Outcome>();
                try {
                    int created = commitBucketAdmission(template, bucket, buckets, missing, decisions, baseline, started, attempt);
                    if (attempt == BucketAdmission.FUSED) {
                        recordPreflight(fusedFresh, created);
                    }
                    metrics.record("accepted", created);
                } finally {
                    metrics.duration("admission", started);
                }
                var soldOutKeys = new ArrayList<RequestKey>();
                for (var entry : decisions.entrySet()) {
                    Outcome decision = entry.getValue();
                    if (isSoldOutFailure(decision)) {
                        soldOutKeys.add(entry.getKey());
                    } else {
                        outcomes.put(entry.getKey(), decision);
                        missing.remove(entry.getKey());
                    }
                }
                if (soldOutKeys.isEmpty()) {
                    return;
                }
                if (rebalanceBudget > 0 && buckets.borrowForBucket(template, bucket, soldOutKeys.size()) > 0) {
                    rebalanceBudget--;
                    continue;
                }
                for (var key : soldOutKeys) {
                    outcomes.put(key, decisions.get(key));
                    missing.remove(key);
                }
                return;
            } catch (RetryLockedAdmission retry) {
                if (attempt != BucketAdmission.FUSED) {
                    throw retry;
                }
                recordPreflight(retry.history ? fusedHistory : fusedFallback, missing.size());
                loadExisting(template, missing, outcomes);
                next = BucketAdmission.LOCK;
            } catch (HoldRefused refused) {
                metrics.record("admission_split", 1);
                outcomes.put(refused.request, new Outcome(null, (BizException) refused.getCause()));
                missing.remove(refused.request);
                holdRetries++;
                if (missing.isEmpty()) {
                    return;
                }
                if (holdRetries >= 2) {
                    admitBucketSeparately(template, bucket, buckets, missing, outcomes);
                    return;
                }
            }
        }
    }

    private int commitBucketAdmission(long template, int bucket, CouponTemplateBuckets buckets,
                                      Map<RequestKey, Request> missing, Map<RequestKey, Outcome> decisions,
                                      Map<Long, Long> baseline, long startedNanos, BucketAdmission attempt) {
        return templateGate.callBucket(template, bucket, () -> {
            if (startedNanos > 0) {
                metrics.observeWait("admission_gate", startedNanos);
            }
            try {
                return transactions.commit(() -> admitBucketLocked(
                        template, bucket, buckets, new LinkedHashMap<>(missing), decisions, baseline, attempt));
            } catch (RetryLockedAdmission retry) {
                if (attempt != BucketAdmission.RESERVE) {
                    throw retry;
                }
                decisions.clear();
                return transactions.commit(() -> admitBucketLocked(
                        template, bucket, buckets, new LinkedHashMap<>(missing), decisions, baseline, BucketAdmission.LOCK));
            }
        });
    }

    private static boolean isSoldOutFailure(Outcome outcome) {
        return outcome != null
                && outcome.failure() instanceof BizException biz
                && biz.getCode() == ResultCode.COUPON_SOLD_OUT.getCode();
    }

    private void admitBucketSeparately(long template, int bucket, CouponTemplateBuckets buckets,
                                       Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes) {
        for (var request : missing.values()) {
            if (outcomes.containsKey(request.identity())) {
                continue;
            }
            int rebalanceBudget = buckets.autoRebalanceEnabled() ? buckets.bucketCount() : 0;
            while (true) {
                try {
                    var single = new LinkedHashMap<RequestKey, Request>();
                    single.put(request.identity(), request);
                    var baseline = admissionCounts(template, List.of(request.buyer()));
                    var decisions = new HashMap<RequestKey, Outcome>();
                    int created = commitBucketAdmission(template, bucket, buckets, single, decisions, baseline, 0L, BucketAdmission.RESERVE);
                    Outcome decision = decisions.get(request.identity());
                    if (isSoldOutFailure(decision) && rebalanceBudget > 0
                            && buckets.borrowForBucket(template, bucket, 1) > 0) {
                        rebalanceBudget--;
                        continue;
                    }
                    outcomes.putAll(decisions);
                    metrics.record("accepted", created);
                    break;
                } catch (HoldRefused refused) {
                    outcomes.put(refused.request, new Outcome(null, (BizException) refused.getCause()));
                    break;
                } catch (RuntimeException failure) {
                    if (failure instanceof BizException business && business.getCode() != ResultCode.SYSTEM_ERROR.getCode()) {
                        outcomes.put(request.identity(), new Outcome(null, business));
                        break;
                    }
                    missing.keySet().forEach(key -> outcomes.putIfAbsent(key, new Outcome(null, failure)));
                    return;
                }
            }
        }
    }

    private static RequestKey keyOf(CouponIssue issue) {
        return new RequestKey(issue.userId(), issue.requestKey());
    }

    private static Map<Long, Long> mergePositions(Map<Long, Long> baseline, List<CouponIssueMapper.Position> rows) {
        var positions = new HashMap<>(baseline);
        for (var row : rows) {
            positions.merge(row.userId(), row.total(), Math::max);
        }
        return positions;
    }

    private int admitBucketLocked(long template, int bucket, CouponTemplateBuckets buckets,
                                  Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes,
                                  Map<Long, Long> baseline, BucketAdmission attempt) {
        int requested = missing.size();
        boolean lockBucketFirst = attempt == BucketAdmission.LOCK;
        BucketRow bucketRow = null;
        if (lockBucketFirst) {
            bucketRow = buckets.lockBucket(template, bucket);
            if (bucketRow == null) {
                throw new IllegalStateException("Missing coupon template bucket " + bucket);
            }
        } else if (buckets.reserveQuota(template, bucket, requested) != 1) {
            throw new RetryLockedAdmission();
        }
        metrics.observeTransactionTail("admission_locked");
        var buyers = missing.keySet().stream().map(RequestKey::buyer).distinct().toList();
        boolean direct = preflightAvailable() && missing.keySet().stream().allMatch(key -> externalKey(key.key()));
        CouponIssueBatchStore.BucketView view = null;
        if (attempt == BucketAdmission.FUSED) {
            view = batchStore.fusedBucketView(template, buyers);
            if (view.history() || view.walletHistory()) {
                recordPreflight(preflightHistory, requested);
                throw new RetryLockedAdmission(true);
            }
            if (view.template() != null) {
                recordPreflight(preflightFresh, requested);
            }
        } else if (direct && combinedBucketView && !lockBucketFirst) {
            view = batchStore.bucketView(template, buyers);
        }
        var current = view == null ? templates.findReadOnly(template) : view.template();
        var now = LocalDateTime.now();
        var unavailable = current == null ? ResultCode.COUPON_TEMPLATE_NOT_FOUND : unavailableReason(current, now);
        if (unavailable != null) {
            if (!lockBucketFirst) {
                throw new RetryLockedAdmission();
            }
            if (current != null) {
                loadExisting(template, missing, outcomes);
            }
            missing.keySet().forEach(key -> outcomes.put(key, new Outcome(null, new BizException(unavailable))));
            return 0;
        }
        List<CouponIssueMapper.Position> issueRows;
        if (view != null && !view.history()) {
            issueRows = List.of();
        } else {
            issueRows = direct ? batchStore.bucketPositions(template, buyers) : issues.positions(template, buyers);
        }
        if (direct) {
            recordQuotaRead();
        }
        if (!issueRows.isEmpty()) {
            loadExisting(template, missing, outcomes);
            if (!lockBucketFirst && missing.size() != requested) {
                throw new RetryLockedAdmission();
            }
            if (missing.isEmpty()) {
                return 0;
            }
        }
        var positions = mergePositions(baseline, issueRows);
        var eligible = new ArrayList<Acceptance>(missing.size());
        for (var request : missing.values()) {
            var key = request.identity();
            long position = positions.getOrDefault(request.buyer(), 0L);
            if (position >= current.getPerUserLimit()) {
                if (!lockBucketFirst) {
                    throw new RetryLockedAdmission();
                }
                outcomes.put(key, new Outcome(null, new BizException(ResultCode.COUPON_LIMIT_EXCEEDED)));
                continue;
            }
            var decision = prepareAcceptance(current, request, now, Math.addExact(position, 1L));
            eligible.add(decision);
            positions.put(request.buyer(), decision.issue().userOrdinal());
        }
        if (eligible.isEmpty()) {
            if (!lockBucketFirst) {
                throw new RetryLockedAdmission();
            }
            return 0;
        }
        List<Acceptance> admitted;
        long availableFloor;
        if (!lockBucketFirst) {
            if (eligible.size() != requested) {
                throw new RetryLockedAdmission();
            }
            admitted = eligible;
            availableFloor = admitted.size();
        } else {
            int remaining = Math.max(bucketRow.remaining(), 0);
            int admitCount = Math.min(remaining, eligible.size());
            admitted = eligible.subList(0, admitCount);
            for (int i = admitCount; i < eligible.size(); i++) {
                outcomes.put(keyOf(eligible.get(i).issue()), new Outcome(null, new BizException(ResultCode.COUPON_SOLD_OUT)));
            }
            if (admitted.isEmpty()) {
                return 0;
            }
            if (buckets.reserveQuota(template, bucket, admitted.size()) != 1) {
                throw new IllegalStateException("Bucket quota exceeded during coupon admission");
            }
            availableFloor = remaining;
        }
        var candidates = new ArrayList<CouponIssue>(admitted.size());
        for (var decision : admitted) {
            candidates.add(decision.issue());
            outcomes.put(keyOf(decision.issue()), new Outcome(decision, null));
        }
        persist(candidates);
        long templateAvailable = Math.max(availableFloor, (long) current.getTotal() - current.getReceived());
        reserveCandidates(candidates, current.getPerUserLimit(), templateAvailable);
        return candidates.size();
    }

    public List<Outcome> acceptBatch(long template, List<Request> requests) {
        return acceptBatch(template, requests, null);
    }

    List<Outcome> acceptBatch(long template, List<Request> requests, CouponAdmissionReadAhead.Pending ahead) {
        if (requests.isEmpty()) {
            return List.of();
        }
        var missing = new LinkedHashMap<RequestKey, Request>();
        requests.forEach(request -> missing.putIfAbsent(request.identity(), request));
        var outcomes = new HashMap<RequestKey, Outcome>();
        long started = System.nanoTime();
        var preflight = ahead != null && missing.size() == requests.size() && preflightAvailable()
                && !TransactionSynchronizationManager.isActualTransactionActive()
                ? ahead.take(template, requests) : Optional.<Map<Long, Long>>empty();
        if (preflight.isPresent()) {
            recordPreflight(preflightFresh, missing.size());
        } else {
            preflight = initialWallet(template, missing, false);
        }
        if (preflight.isEmpty()) {
            loadExisting(template, missing, outcomes);
        }
        if (!missing.isEmpty()) {
            try {
                admitWithBoundedRetry(template, missing, outcomes, preflight, started);
            } catch (RuntimeException failure) {
                if (outcomes.isEmpty()) {
                    throw failure;
                }
                missing.keySet().forEach(key -> outcomes.putIfAbsent(key, new Outcome(null, failure)));
            }
        }
        var ordered = new ArrayList<Outcome>(requests.size());
        for (var request : requests) {
            var key = request.identity();
            var outcome = outcomes.get(key);
            ordered.add(outcome);
            if (outcome.acceptance() != null && outcome.acceptance().created()) {
                outcomes.put(key, reused(outcome.acceptance().issue()));
            }
        }
        return List.copyOf(ordered);
    }

    Optional<Map<Long, Long>> readUpcomingWallet(long template, List<Request> requests) {
        if (!preflightAvailable() || requests.size() < 2 || TransactionSynchronizationManager.isActualTransactionActive()
                || !requests.stream().allMatch(request -> externalKey(request.key()))) {
            return Optional.empty();
        }
        var buyers = requests.stream().map(Request::buyer).distinct().toList();
        return batchStore.freshWallet(template, buyers);
    }

    boolean preflightAvailable() {
        return combinedPreflight && batchStore != null && batchStore.sharesWallet(wallet);
    }

    private boolean fusedBucketAvailable() {
        return fusedBucketPreflight && hasStripedBuckets() && preflightAvailable() && batchStore.singleMysql();
    }

    private boolean singlePreflightAvailable() {
        return singlePreflight && !hasStripedBuckets() && preflightAvailable() && batchStore.singleMysql();
    }

    private Optional<Map<Long, Long>> initialWallet(long template, Map<RequestKey, Request> missing, boolean bucket) {
        if (!preflightAvailable() || missing.size() < (bucket ? 1 : 2) || TransactionSynchronizationManager.isActualTransactionActive()
                || !missing.keySet().stream().allMatch(key -> externalKey(key.key()))) {
            return Optional.empty();
        }
        var buyers = missing.keySet().stream().map(RequestKey::buyer).distinct().toList();
        return readPreflight(template, buyers, missing.size());
    }

    private Optional<Map<Long, Long>> readPreflight(long template, List<Long> buyers, int requests) {
        long started = System.nanoTime();
        try {
            var result = batchStore.freshWallet(template, buyers);
            recordPreflight(result.isPresent() ? preflightFresh : preflightHistory, requests);
            return result;
        } catch (DataIntegrityViolationException invalid) {
            throw invalid;
        } catch (DataAccessException unavailable) {
            recordPreflight(preflightFailed, requests);
            return Optional.empty();
        } finally {
            metrics.observeWait("admission_wallet", started);
        }
    }

    private static void recordPreflight(Counter counter, int count) {
        try {
            counter.increment(count);
        } catch (RuntimeException unavailable) {
            return;
        }
    }

    private void admitWithBoundedRetry(long template, Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes,
                                       Optional<Map<Long, Long>> preflight, long started) {
        for (int attempt = 0; attempt < 2; attempt++) {
            var baseline = attempt == 0 && preflight.isPresent()
                    ? preflight.get() : walletBaseline(template, missing, outcomes);
            if (attempt == 0) {
                metrics.observeWait("admission_prelock", started);
            }
            if (missing.isEmpty()) {
                return;
            }
            try {
                admitBatch(template, missing, outcomes, baseline);
                return;
            } catch (HoldRefused refused) {
                metrics.record("admission_split", 1);
                outcomes.put(refused.request, new Outcome(null, (BizException) refused.getCause()));
                missing.remove(refused.request);
                if (missing.size() < 2) {
                    break;
                }
            }
        }
        admitSeparately(template, missing, outcomes);
    }

    private Map<Long, Long> admissionCounts(long template, List<Long> buyers) {
        long started = System.nanoTime();
        try {
            return wallet.counts(template, buyers);
        } finally {
            metrics.observeWait("admission_wallet", started);
        }
    }

    private Map<Long, Long> walletBaseline(long template, Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes) {
        var buyers = missing.keySet().stream().map(RequestKey::buyer).distinct().toList();
        if (buyers.size() == 1) {
            return admissionCounts(template, buyers);
        }
        var database = wallet.databases();
        var groups = new LinkedHashMap<Object, List<Long>>();
        buyers.forEach(user -> groups.computeIfAbsent(database.apply(user), key -> new ArrayList<>()).add(user));
        if (groups.size() == 1) {
            return admissionCounts(template, buyers);
        }
        var baseline = new ConcurrentHashMap<Long, Long>();
        var unavailable = new ConcurrentHashMap<Long, Outcome>();
        Consumer<List<Long>> readGroup = group -> {
            try {
                baseline.putAll(admissionCounts(template, group));
            } catch (DataAccessException failure) {
                metrics.record("admission_wallet_failed", 1);
                group.forEach(user -> unavailable.put(user, new Outcome(null, failure)));
            }
        };
        if (admissionReads == null || TransactionSynchronizationManager.isActualTransactionActive()) {
            groups.values().forEach(readGroup);
        } else {
            admissionReads.execute(groups.values(), readGroup);
        }
        if (!unavailable.isEmpty()) {
            missing.keySet().removeIf(key -> {
                var failure = unavailable.get(key.buyer());
                if (failure == null) {
                    return false;
                }
                outcomes.put(key, failure);
                return true;
            });
        }
        return baseline;
    }

    private <T> T commitAdmission(long template, Supplier<T> changes) {
        long started = System.nanoTime();
        return templateGate.call(template, () -> {
            metrics.observeWait("admission_gate", started);
            return transactions.commit(changes);
        });
    }

    private void admitBatch(long template, Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes,
                            Map<Long, Long> baseline) {
        long started = System.nanoTime();
        try {
            var decisions = new HashMap<RequestKey, Outcome>();
            int created = commitAdmission(template, () -> admitLocked(template, new LinkedHashMap<>(missing), decisions, baseline));
            outcomes.putAll(decisions);
            metrics.record("accepted", created);
        } finally {
            metrics.duration("admission", started);
        }
    }

    private void admitSeparately(long template, Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes) {
        for (var request : missing.values()) {
            if (outcomes.containsKey(request.identity())) {
                continue;
            }
            try {
                outcomes.put(request.identity(), new Outcome(acceptOne(template, request), null));
            } catch (RuntimeException failure) {
                if (failure instanceof BizException business && business.getCode() != ResultCode.SYSTEM_ERROR.getCode()) {
                    outcomes.put(request.identity(), new Outcome(null, business));
                } else {
                    missing.keySet().forEach(key -> outcomes.putIfAbsent(key, new Outcome(null, failure)));
                    return;
                }
            }
        }
    }

    private static Outcome reused(CouponIssue issue) {
        return new Outcome(new Acceptance(issue, false), null);
    }

    private void loadExisting(long template, Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes) {
        loadExisting(template, missing, outcomes, null);
    }

    private void loadExisting(long template, Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes,
                              AdmissionQuota quota) {
        var keys = quota == null ? List.copyOf(missing.keySet())
                : missing.keySet().stream().filter(key -> quota.ordinals().containsKey(key.buyer())).toList();
        if (keys.isEmpty()) {
            return;
        }
        boolean direct = batchStore != null && missing.keySet().stream().allMatch(key -> externalKey(key.key()));
        var existing = direct ? batchStore.find(template, keys) : issues.requests(template, keys);
        for (var issue : existing) {
            var key = new RequestKey(issue.userId(), issue.requestKey());
            boolean unexpectedBuyer = quota != null && !quota.ordinals().containsKey(key.buyer());
            if (issue.templateId() != template || unexpectedBuyer || missing.remove(key) == null) {
                throw new DataIntegrityViolationException("Unexpected coupon request identity");
            }
            outcomes.put(key, reused(issue));
        }
    }

    private record AdmissionQuota(long pending, Map<Long, Long> ordinals) { }

    private AdmissionQuota readQuota(long template, List<Long> buyers, boolean bound) {
        var unresolved = new HashSet<>(buyers);
        var ordinals = new HashMap<Long, Long>();
        Long pending = null;
        var rows = bound ? batchStore.quota(template, buyers) : issues.batchQuota(template, buyers);
        for (var row : rows) {
            if (row == null) {
                throw new DataIntegrityViolationException("Missing quota row");
            }
            if (row.userId() == null) {
                if (pending != null || row.lastOrdinal() != null || row.pending() == null || row.pending() < 0) {
                    throw new DataIntegrityViolationException("Invalid pending total");
                }
                pending = row.pending();
            } else {
                if (!unresolved.remove(row.userId()) || row.pending() != null
                        || row.lastOrdinal() == null || row.lastOrdinal() <= 0) {
                    throw new DataIntegrityViolationException("Invalid buyer quota");
                }
                ordinals.put(row.userId(), row.lastOrdinal());
            }
        }
        if (pending == null) {
            throw new DataIntegrityViolationException("Missing pending total");
        }
        recordQuotaRead();
        return new AdmissionQuota(pending, ordinals);
    }

    private void recordQuotaRead() {
        try {
            batchQuotaHits.increment();
        } catch (RuntimeException ignored) {
        }
    }

    private int admitLocked(long template, Map<RequestKey, Request> missing, Map<RequestKey, Outcome> outcomes,
                            Map<Long, Long> baseline) {
        var current = templates.findForPublish(template);
        AdmissionQuota quota = null;
        if (current != null) {
            metrics.observeTransactionTail("admission_locked");
            if (batchQuotaRead) {
                var buyers = missing.keySet().stream().map(RequestKey::buyer).distinct().toList();
                boolean bound = batchStore != null && missing.keySet().stream().allMatch(key -> externalKey(key.key()));
                quota = readQuota(template, buyers, bound);
            }
        }
        if (quota == null || !quota.ordinals().isEmpty()) {
            loadExisting(template, missing, outcomes, quota);
        }
        if (missing.isEmpty()) {
            return 0;
        }
        var now = LocalDateTime.now();
        var unavailable = current == null ? ResultCode.COUPON_TEMPLATE_NOT_FOUND : unavailableReason(current, now);
        if (unavailable != null) {
            missing.keySet().forEach(key -> outcomes.put(key, new Outcome(null, new BizException(unavailable))));
            return 0;
        }
        long available = quota == null ? remaining(current) : (long) current.getTotal() - current.getReceived() - quota.pending();
        Map<Long, Long> positions;
        if (available <= 0) {
            positions = Map.of();
        } else if (quota != null) {
            positions = new HashMap<>(baseline);
            quota.ordinals().forEach((buyer, ordinal) -> positions.merge(buyer, ordinal, Math::max));
        } else {
            positions = positions(template, missing.keySet().stream().map(RequestKey::buyer).distinct().toList(), baseline);
        }
        var candidates = new ArrayList<CouponIssue>();
        for (var request : missing.values()) {
            var key = request.identity();
            long position = positions.getOrDefault(request.buyer(), 0L);
            if (available <= 0 || position >= current.getPerUserLimit()) {
                var reason = available <= 0 ? ResultCode.COUPON_SOLD_OUT : ResultCode.COUPON_LIMIT_EXCEEDED;
                outcomes.put(key, new Outcome(null, new BizException(reason)));
                continue;
            }
            var decision = prepareAcceptance(current, request, now, Math.addExact(position, 1L));
            candidates.add(decision.issue());
            outcomes.put(key, new Outcome(decision, null));
            positions.put(request.buyer(), decision.issue().userOrdinal());
            available--;
        }
        if (candidates.isEmpty()) {
            return 0;
        }
        persist(candidates);
        long beforeReserve = available + candidates.size();
        reserveCandidates(candidates, current.getPerUserLimit(), beforeReserve);
        return candidates.size();
    }

    private CouponClaimMessage createSnapshot(CouponTemplate current, Request request, LocalDateTime now) {
        return CouponIssueSnapshot.create(current, request.buyer(), ids.nextId(), now.withNano(0), request.traceId());
    }

    private Acceptance prepareAcceptance(CouponTemplate current, Request request, LocalDateTime now, long ordinal) {
        var message = createSnapshot(current, request, now);
        var issue = makeIssue(message, request.key(), ordinal);
        var first = reuseCreated && externalKey(request.key()) ? new FirstDispatch(issue, message) : null;
        return new Acceptance(issue, true, first);
    }

    private void reserveCandidates(List<CouponIssue> candidates, int limit, long initialAvailable) {
        if (candidates.size() == 1) {
            reserveCandidate(candidates.get(0), limit, initialAvailable);
            return;
        }
        try {
            holds.reserveBatch(candidates, limit, initialAvailable);
        } catch (CouponIssueHolds.BatchRefusal refused) {
            var issue = refused.issue();
            throw new HoldRefused(new RequestKey(issue.userId(), issue.requestKey()), refused.refusal());
        }
    }

    private void reserveCandidate(CouponIssue issue, int limit, long available) {
        try {
            holds.reserve(issue, limit, available);
        } catch (BizException rejection) {
            int code = rejection.getCode();
            if (code == ResultCode.COUPON_NOT_STARTED.getCode() || code == ResultCode.COUPON_LIMIT_EXCEEDED.getCode()
                    || code == ResultCode.COUPON_SOLD_OUT.getCode()) {
                throw new HoldRefused(new RequestKey(issue.userId(), issue.requestKey()), rejection);
            }
            throw rejection;
        }
    }

    public CouponIssue lookup(long template, long buyer, String key) {
        return issues.request(template, buyer, key);
    }

    public CouponClaimReceipt receipt(long template, long buyer, String key) {
        var row = issues.receiptStatus(template, buyer, key);
        return row == null ? null : CouponClaimReceipt.of(row.claimId(), row.delivered());
    }

    public Acceptance accept(long template, long buyer, String key) {
        return acceptOne(template, new Request(buyer, key, TraceIdSupport.currentOrNew()));
    }

    private Acceptance acceptOne(long template, Request request) {
        long buyer = request.buyer();
        String key = request.key();
        var preflight = singlePreflightAvailable() && externalKey(key) && !TransactionSynchronizationManager.isActualTransactionActive()
                ? readPreflight(template, List.of(buyer), 1) : Optional.<Map<Long, Long>>empty();
        long baseline;
        if (preflight.isPresent()) {
            baseline = preflight.get().getOrDefault(buyer, 0L);
            recordPreflight(singlePreflightHits, 1);
        } else {
            CouponIssue previous = lookup(template, buyer, key);
            if (previous != null) {
                return new Acceptance(previous, false);
            }
            baseline = admissionCounts(template, List.of(buyer)).getOrDefault(buyer, 0L);
        }
        long started = System.nanoTime();
        try {
            var result = commitAdmission(template, () -> {
                var current = lock(template);
                metrics.observeTransactionTail("admission_locked");
                var quota = issues.quota(template, buyer, key);
                if (quota.previousClaim() != null) {
                    CouponIssue original = lookup(template, buyer, key);
                    if (original == null || original.claimId() != quota.previousClaim()) {
                        throw new DataIntegrityViolationException("Inconsistent claim at admission");
                    }
                    return new Acceptance(original, false);
                }
                var now = LocalDateTime.now();
                var unavailable = unavailableReason(current, now);
                if (unavailable != null) {
                    throw new BizException(unavailable);
                }
                long available = (long) current.getTotal() - current.getReceived() - quota.pending();
                if (available <= 0) {
                    throw new BizException(ResultCode.COUPON_SOLD_OUT);
                }
                long ordinal = Math.addExact(Math.max(baseline, quota.lastOrdinal()), 1L);
                if (ordinal > current.getPerUserLimit()) {
                    throw new BizException(ResultCode.COUPON_LIMIT_EXCEEDED);
                }
                var decision = prepareAcceptance(current, request, now, ordinal);
                persist(List.of(decision.issue()));
                holds.reserve(decision.issue(), current.getPerUserLimit(), available);
                return decision;
            });
            if (result.created()) {
                metrics.record("accepted", 1);
            }
            return result;
        } finally {
            metrics.duration("admission", started);
        }
    }

    private CouponTemplate lock(long template) {
        var current = templates.findForPublish(template);
        if (current == null) {
            throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
        }
        return current;
    }

    private ResultCode unavailableReason(CouponTemplate template, LocalDateTime now) {
        if (template.getStatus() == CouponEnums.TEMPLATE_ENDED || !now.isBefore(template.getEndTime())) {
            return ResultCode.COUPON_ENDED;
        }
        if (template.getStatus() != CouponEnums.TEMPLATE_ACTIVE || now.isBefore(template.getStartTime())) {
            return ResultCode.COUPON_NOT_STARTED;
        }
        return null;
    }

    private long remaining(CouponTemplate current) {
        return (long) current.getTotal() - current.getReceived() - issues.pending(current.getId());
    }

    private Map<Long, Long> positions(long template, List<Long> users, Map<Long, Long> baseline) {
        return mergePositions(baseline, issues.positions(template, users));
    }

    private CouponIssue makeIssue(CouponClaimMessage message, String key, long ordinal) {
        return new CouponIssue(message.getId(), message.getTemplateId(), message.getUserId(), message.getMerchantId(),
                key, ordinal, snapshots.encode(message),
                TraceIdSupport.normalizeOrCreate(TraceIdSupport.isValid(message.getOriginTraceId())
                        ? message.getOriginTraceId() : MDC.get(CommonConstant.MDC_TRACE_ID)), 0, false);
    }

    public List<CouponIssue> registerLegacy(long template, List<CouponClaimMessage> batch) {
        var requests = distinct(template, batch);
        var tracked = requests.values().stream().filter(CouponClaimMessage::tracksReservation)
                .map(CouponClaimMessage::getId).toList();
        var proof = reservations.snapshots(template, tracked);
        for (var message : proof.entrySet()) {
            CouponIssueSnapshot.verify(requests.get(message.getKey()), message.getValue());
        }
        var users = requests.values().stream().map(CouponClaimMessage::getUserId).distinct().toList();
        var baseline = wallet.counts(template, users);
        var present = wallet.existing(List.copyOf(requests.values()));
        var registered = transactions.commit(() -> registerLocked(template, requests, users, baseline, present, proof));
        metrics.record("accepted", registered.created());
        return registered.rows();
    }

    private record Registration(List<CouponIssue> rows, int created) { }

    private Registration registerLocked(long template, Map<Long, CouponClaimMessage> requests, List<Long> users,
                                        Map<Long, Long> baseline, Map<Long, UserCoupon> present,
                                        Map<Long, CouponClaimMessage> proof) {
        var current = lock(template);
        var previous = byId(List.copyOf(requests.keySet()));
        var positions = positions(template, users, baseline);
        var fresh = new ArrayList<CouponIssue>();
        var result = new ArrayList<CouponIssue>();
        for (var request : requests.values()) {
            CouponIssue entry = previous.get(request.getId());
            if (entry == null) {
                if (request.tracksReservation() && !proof.containsKey(request.getId())) {
                    throw new DataIntegrityViolationException("Missing original coupon reservation");
                }
                if (present.containsKey(request.getId())) {
                    CouponIssueSnapshot.verify(request, present.get(request.getId()));
                    throw new DataIntegrityViolationException("Historical coupon requires reviewed issuance evidence");
                }
                long ordinal = positions.merge(request.getUserId(), 1L, Math::addExact);
                if (ordinal > current.getPerUserLimit() || !Objects.equals(current.getMerchantId(), request.getMerchantId())) {
                    throw new DataIntegrityViolationException("Coupon reservation conflicts with issuer or user limit");
                }
                entry = makeIssue(request, null, ordinal);
                fresh.add(entry);
            } else {
                verifyIdentity(entry, request, false);
            }
            result.add(entry);
        }
        if (!fresh.isEmpty()) {
            if (remaining(current) < fresh.size()) {
                throw new DataIntegrityViolationException("Coupon issuance exceeds capacity");
            }
            persist(fresh);
        }
        return new Registration(result, fresh.size());
    }

    static final class VerifiedSnapshots {
        private final Map<CouponIssue, CouponClaimMessage> committed = new IdentityHashMap<>();

        List<CouponClaimMessage> forWallet(List<CouponIssue> pending) {
            var messages = new ArrayList<CouponClaimMessage>(pending.size());
            for (var row : pending) {
                var message = committed.get(row);
                if (message == null || row.delivered()) {
                    throw new DataIntegrityViolationException("Wallet requires a verified pending snapshot");
                }
                messages.add(message);
            }
            return List.copyOf(messages);
        }
    }

    public List<CouponIssue> registered(long template, List<CouponClaimMessage> messages) {
        return registered(template, messages, null);
    }

    List<CouponIssue> registered(long template, List<CouponClaimMessage> messages, VerifiedSnapshots verified) {
        return registeredEntries(distinct(template, messages), verified);
    }

    Optional<List<CouponIssue>> registeredTogether(Map<Long, List<CouponClaimMessage>> groups, VerifiedSnapshots verified) {
        var store = batchStore;
        if (!preparedDeliveryRead || store == null || !store.sharesWallet(wallet) || groups.size() < 2
                || TransactionSynchronizationManager.isActualTransactionActive()) {
            return Optional.empty();
        }
        var requests = new LinkedHashMap<Long, CouponClaimMessage>();
        for (var group : groups.entrySet()) {
            for (var row : distinct(group.getKey(), group.getValue()).entrySet()) {
                if (requests.putIfAbsent(row.getKey(), row.getValue()) != null) {
                    throw new DataIntegrityViolationException("Ambiguous mixed issuance");
                }
            }
        }
        if (requests.isEmpty() || requests.size() > CouponIssueDelivery.PREFETCH_BATCH_LIMIT) {
            return Optional.empty();
        }
        return Optional.of(registeredEntries(requests, verified));
    }

    private List<CouponIssue> registeredEntries(Map<Long, CouponClaimMessage> requests, VerifiedSnapshots verified) {
        var ids = List.copyOf(requests.keySet());
        var store = batchStore;
        var previous = preparedDeliveryRead && store != null && !ids.isEmpty()
                && !TransactionSynchronizationManager.isActualTransactionActive()
                ? indexById(store.deliveryEntries(ids)) : byId(ids);
        var entries = new ArrayList<CouponIssue>(requests.size());
        var decoded = verified == null ? null : new ArrayList<CouponClaimMessage>(requests.size());
        for (var request : requests.values()) {
            var entry = previous.get(request.getId());
            var saved = verifyIdentity(entry, request, true);
            if (decoded != null) {
                decoded.add(saved);
            }
            entries.add(entry);
        }
        if (verified != null && decoded != null) {
            for (int index = 0; index < entries.size(); index++) {
                var entry = entries.get(index);
                if (!entry.delivered()) {
                    verified.committed.put(entry, decoded.get(index));
                }
            }
        }
        return entries;
    }

    private Map<Long, CouponIssue> byId(List<Long> ids) {
        return indexById(issues.entries(ids));
    }

    private static Map<Long, CouponIssue> indexById(List<CouponIssue> rows) {
        return rows.stream().collect(Collectors.toMap(CouponIssue::claimId, Function.identity()));
    }

    private Map<Long, CouponClaimMessage> distinct(long template, List<CouponClaimMessage> messages) {
        var requests = new LinkedHashMap<Long, CouponClaimMessage>();
        for (var message : messages) {
            if (message == null || message.getId() == null || message.getUserId() == null
                    || !Objects.equals(message.getTemplateId(), template)
                    || !Objects.equals(message.getStatus(), CouponEnums.COUPON_UNUSED)
                    || message.getCreateTime() == null || message.getExpireTime() == null) {
                throw new DataIntegrityViolationException("Missing coupon identity");
            }
            var previous = requests.putIfAbsent(message.getId(), message);
            if (previous != null) {
                CouponIssueSnapshot.verify(message, previous);
            }
        }
        return requests;
    }

    private CouponClaimMessage verifyIdentity(CouponIssue entry, CouponClaimMessage request, boolean keyed) {
        if (entry == null || keyed != (entry.requestKey() != null)) {
            throw new DataIntegrityViolationException("Unknown coupon issuance or incompatible protocol");
        }
        var saved = snapshots.decode(entry);
        CouponIssueSnapshot.verify(request, saved);
        return saved;
    }

    private static boolean externalKey(String key) {
        return key != null && !key.startsWith("!");
    }

    private void persist(List<CouponIssue> rows) {
        boolean direct = batchStore != null && rows.stream().allMatch(row -> externalKey(row.requestKey()));
        int affected = direct ? batchStore.insert(rows) : issues.insert(rows);
        if (affected != rows.size()) {
            throw new DataIntegrityViolationException("Missing coupon issuance inserts");
        }
    }

    public boolean hasStripedBuckets() {
        CouponTemplateBuckets buckets = templateBuckets;
        return buckets != null && buckets.enabled();
    }

    public int confirm(long template, List<Long> ids) {
        return confirmInternal(template, List.copyOf(ids), Map.of());
    }

    public int confirmIssues(long template, List<CouponIssue> pending) {
        if (pending == null || pending.isEmpty()) {
            return 0;
        }
        int size = pending.size();
        var ids = new ArrayList<Long>(size);
        var userById = new HashMap<Long, Long>((int) (size / 0.75f) + 1);
        for (var issue : pending) {
            ids.add(issue.claimId());
            userById.put(issue.claimId(), issue.userId());
        }
        return confirmInternal(template, ids, userById);
    }

    private int confirmInternal(long template, List<Long> ids, Map<Long, Long> userById) {
        if (ids.isEmpty()) {
            return 0;
        }
        if (hasStripedBuckets()) {
            if (!templateBuckets.ensureProvisioned(template)) {
                throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
            }
            if (userById.isEmpty()) {
                var loaded = new HashMap<Long, Long>((int) (ids.size() / 0.75f) + 1);
                for (var row : byId(ids).values()) {
                    loaded.put(row.claimId(), row.userId());
                }
                userById = loaded;
            }
        }
        var ticket = new ConfirmTicket(ids, userById);
        synchronized (confirmLanes) {
            var lane = confirmLanes.get(template);
            if (lane == null) {
                lane = new ArrayDeque<>();
                confirmLanes.put(template, lane);
                ticket.promote();
            }
            lane.addLast(ticket);
        }
        ticket.ready.acquireUninterruptibly();
        if (ticket.leader) {
            long started = System.nanoTime();
            templateGate.run(template, () -> {
                metrics.observeWait("confirmation_gate", started);
                runConfirmBatch(template, takeConfirmBatch(template));
            });
        }
        if (ticket.failure instanceof RuntimeException exception) {
            throw exception;
        }
        if (ticket.failure instanceof Error error) {
            throw error;
        }
        if (ticket.fallback) {
            return confirmSingle(template, ticket.ids, ticket.userById, false);
        }
        return ticket.credited;
    }

    private List<ConfirmTicket> takeConfirmBatch(long template) {
        synchronized (confirmLanes) {
            var lane = confirmLanes.get(template);
            var batch = new ArrayList<ConfirmTicket>();
            int totalIds = 0;
            while (!lane.isEmpty()) {
                var next = lane.peekFirst();
                if (!batch.isEmpty() && totalIds + next.ids.size() > CONFIRM_BATCH_LIMIT) {
                    break;
                }
                batch.add(lane.removeFirst());
                totalIds += next.ids.size();
            }
            return batch;
        }
    }

    private void runConfirmBatch(long template, List<ConfirmTicket> batch) {
        try {
            if (batch.size() == 1) {
                var single = batch.get(0);
                single.credited = confirmSingle(template, single.ids, single.userById, true);
            } else {
                var merged = new LinkedHashSet<Long>();
                var mergedUsers = new HashMap<Long, Long>();
                int rawCount = 0;
                for (var ticket : batch) {
                    rawCount += ticket.ids.size();
                    merged.addAll(ticket.ids);
                    if (!ticket.userById.isEmpty()) {
                        mergedUsers.putAll(ticket.userById);
                    }
                }
                if (merged.size() != rawCount) {
                    markFallback(batch);
                } else {
                    var distinctIds = List.copyOf(merged);
                    if (optimisticConfirm) {
                        var confirmed = tryOptimisticConfirm(template, distinctIds, mergedUsers);
                        if (confirmed.isPresent() && confirmed.getAsInt() == distinctIds.size()) {
                            creditTickets(batch);
                        } else {
                            markFallback(batch);
                        }
                    } else {
                        int changed = confirmMergedOrFallback(template, distinctIds, mergedUsers);
                        if (changed == distinctIds.size()) {
                            creditTickets(batch);
                        } else {
                            markFallback(batch);
                        }
                    }
                }
            }
        } catch (PartialConfirmSplit split) {
            if (batch.size() == 1) {
                batch.get(0).failure = split;
            } else {
                markFallback(batch);
            }
        } catch (RuntimeException failure) {
            if (batch.size() > 1 && (failure instanceof ConfirmationClockDeferred || isDeterministicConfirmConflict(failure))) {
                markFallback(batch);
            } else {
                for (var ticket : batch) {
                    ticket.failure = failure;
                }
            }
        } catch (Error error) {
            for (var ticket : batch) {
                ticket.failure = error;
            }
            throw error;
        } finally {
            synchronized (confirmLanes) {
                var lane = confirmLanes.get(template);
                if (lane.isEmpty()) {
                    confirmLanes.remove(template);
                } else {
                    lane.getFirst().promote();
                }
            }
            for (int index = 1; index < batch.size(); index++) {
                batch.get(index).ready.release();
            }
        }
    }

    private int confirmMergedOrFallback(long template, List<Long> distinctIds, Map<Long, Long> userById) {
        return transactions.commit(() -> {
            if (templates.lockForConfirmation(template) == null) {
                throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
            }
            metrics.observeTransactionTail("confirmation_locked");
            int changed = confirmPendingIssues(template, distinctIds, userById, true);
            if (changed != distinctIds.size()) {
                var proof = byId(distinctIds);
                if (proof.size() == distinctIds.size() && proof.values().stream().allMatch(row -> row.templateId() == template)) {
                    checkConfirmationClock(template, proof);
                }
                throw new PartialConfirmSplit();
            }
            if (changed > 0 && templates.incrReceivedBy(template, changed) != 1) {
                throw new DataIntegrityViolationException("Coupon confirmation exceeds template capacity");
            }
            creditBucketConfirmations(template, distinctIds, changed, userById);
            return changed;
        });
    }

    private static boolean isDeterministicConfirmConflict(RuntimeException failure) {
        if (failure instanceof DataIntegrityViolationException) {
            return true;
        }
        return failure instanceof BizException biz && biz.getCode() != ResultCode.SYSTEM_ERROR.getCode();
    }

    private static final class PartialConfirmSplit extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    static final class ConfirmationClockDeferred extends TransientDataAccessResourceException {
        private static final long serialVersionUID = 1L;

        ConfirmationClockDeferred() {
            super("Issuer clock precedes coupon acceptance");
        }
    }

    private void checkConfirmationClock(long template, Map<Long, CouponIssue> proof) {
        int deferred = 0;
        for (var row : proof.values()) {
            if (row.templateId() == template && !row.delivered()) {
                deferred++;
            }
        }
        if (deferred > 0) {
            metrics.record("confirmation_clock_deferred", deferred);
            throw new ConfirmationClockDeferred();
        }
    }

    private static void creditTickets(List<ConfirmTicket> batch) {
        for (var ticket : batch) {
            ticket.credited = ticket.ids.size();
        }
    }

    private static void markFallback(List<ConfirmTicket> batch) {
        for (var ticket : batch) {
            ticket.fallback = true;
        }
    }

    private static boolean isDistinctBatch(List<Long> ids) {
        if (ids.isEmpty()) {
            return false;
        }
        var seen = new HashSet<Long>(Math.max(16, ids.size() * 2));
        for (var id : ids) {
            if (id == null || !seen.add(id)) {
                return false;
            }
        }
        return true;
    }

    private OptionalInt tryOptimisticConfirm(long template, List<Long> ids, Map<Long, Long> userById) {
        if (!isDistinctBatch(ids)) {
            return OptionalInt.empty();
        }
        try {
            int changed = transactions.commit(() -> {
                if (templates.incrReceivedBy(template, ids.size()) != 1) {
                    throw new OptimisticConfirmFallback();
                }
                metrics.observeTransactionTail("confirmation_locked");
                int updated = batchStore != null && !hasStripedBuckets() ? batchStore.confirm(template, ids)
                        : confirmPendingIssues(template, ids, userById, false);
                if (updated != ids.size()) {
                    throw new OptimisticConfirmFallback();
                }
                if (!tryCreditBucketConfirmations(template, ids, ids.size(), userById)) {
                    throw new OptimisticConfirmFallback();
                }
                return updated;
            });
            recordOptimisticConfirmHit(changed);
            return OptionalInt.of(changed);
        } catch (OptimisticConfirmFallback fallback) {
            return OptionalInt.empty();
        }
    }

    private static final class OptimisticConfirmFallback extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    private int confirmSingle(long template, List<Long> ids, Map<Long, Long> userById, boolean allowOptimistic) {
        return templateGate.call(template, () -> {
            if (allowOptimistic && optimisticConfirm) {
                var confirmed = tryOptimisticConfirm(template, ids, userById);
                if (confirmed.isPresent()) {
                    return confirmed.getAsInt();
                }
            }
            try {
                return confirmSingleLegacy(template, ids, userById);
            } catch (PartialConfirmSplit split) {
                int total = 0;
                for (Long id : ids) {
                    total += confirmSingleLegacy(template, List.of(id), userById);
                }
                return total;
            }
        });
    }

    private int confirmSingleLegacy(long template, List<Long> ids, Map<Long, Long> userById) {
        return transactions.commit(() -> {
            if (templates.lockForConfirmation(template) == null) {
                throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
            }
            metrics.observeTransactionTail("confirmation_locked");
            int changed = confirmPendingIssues(template, ids, userById, true);
            if (changed != ids.size()) {
                var proof = byId(ids);
                if (proof.size() != ids.size() || proof.values().stream().anyMatch(row -> row.templateId() != template)) {
                    throw new DataIntegrityViolationException("Incomplete issuance confirmation");
                }
                checkConfirmationClock(template, proof);
                if (changed > 0 && ids.size() > 1 && hasStripedBuckets() && !userById.isEmpty()) {
                    throw new PartialConfirmSplit();
                }
            }
            if (changed > 0 && templates.incrReceivedBy(template, changed) != 1) {
                throw new DataIntegrityViolationException("Coupon confirmation exceeds template capacity");
            }
            creditBucketConfirmations(template, ids, changed, userById);
            return changed;
        });
    }

    private int confirmPendingIssues(long template, List<Long> ids, Map<Long, Long> userById, boolean lockBuckets) {
        if (hasStripedBuckets()) {
            var users = confirmationUsers(ids, userById, ids.size());
            if (lockBuckets) {
                templateBuckets.lockForConfirmation(template, users);
            } else if (preflightAvailable()) {
                return batchStore.confirm(template, ids);
            }
        }
        return issues.confirm(template, ids);
    }

    private List<Long> confirmationUsers(List<Long> ids, Map<Long, Long> userById, int expected) {
        if (userById == null || userById.isEmpty()) {
            throw new DataIntegrityViolationException("Missing coupon confirmation identity");
        }
        var users = new ArrayList<Long>(ids.size());
        for (Long id : ids) {
            Long userId = userById.get(id);
            if (userId == null) {
                throw new DataIntegrityViolationException("Missing coupon confirmation identity");
            }
            users.add(userId);
        }
        if (users.size() != expected) {
            throw new DataIntegrityViolationException("Missing coupon confirmation identity");
        }
        return users;
    }

    private boolean tryCreditBucketConfirmations(long template, List<Long> ids, int changed, Map<Long, Long> userById) {
        if (changed <= 0) {
            return true;
        }
        CouponTemplateBuckets buckets = templateBuckets;
        if (buckets == null || !buckets.enabled()) {
            return true;
        }
        return buckets.tryConfirmByUsers(template, confirmationUsers(ids, userById, changed));
    }

    private void creditBucketConfirmations(long template, List<Long> ids, int changed, Map<Long, Long> userById) {
        if (changed <= 0) {
            return;
        }
        CouponTemplateBuckets buckets = templateBuckets;
        if (buckets == null || !buckets.enabled()) {
            return;
        }
        buckets.confirmByUsers(template, confirmationUsers(ids, userById, changed));
    }

    public List<CouponIssue> lease(int size) {
        return transactions.commit(() -> {
            var rows = issues.due(size);
            if (!rows.isEmpty() && issues.lease(rows.stream().map(CouponIssue::claimId).toList()) != rows.size()) {
                throw new DataIntegrityViolationException("Incomplete coupon issuance lease");
            }
            return rows;
        });
    }

    int queuedConfirmations(long template) {
        synchronized (confirmLanes) {
            var lane = confirmLanes.get(template);
            return lane == null ? 0 : lane.size();
        }
    }
}
