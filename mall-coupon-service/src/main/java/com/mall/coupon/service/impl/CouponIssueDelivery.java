package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.impl.CouponIssueLedger.VerifiedSnapshots;
import com.mall.coupon.service.impl.CouponIssueShardExecutor.Failures;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.shardingsphere.infra.datanode.DataNode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongFunction;

@Service
@Slf4j
public class CouponIssueDelivery {
    static final int PREFETCH_BATCH_LIMIT = 256;
    static final String PREFETCH_GAUGE = "mall.coupon.issue.prefetch_keyed";
    static final String PREFETCH_HIT_COUNTER = "mall.checkout.optimization.hits";
    static final String PREFETCH_HIT_PATH = "prefetch_keyed";

    private final CouponIssueLedger ledger;
    private final CouponIssueWallet wallet;
    private final CouponIssueSnapshot snapshots;
    private final CouponIssueHolds holds;
    private final CouponClaimReservations reservations;
    private final UserCouponCacheService cache;
    private final StringRedisTemplate redis;
    private final CouponIssueMapper issues;
    private final CouponIssueMetrics metrics;
    private final CouponIssueShardExecutor executor;
    private final boolean prefetchEnabled;
    private volatile Counter prefetchHits;
    private CouponDeliverySignals deliverySignals;
    private boolean reuseVerified;
    private Counter reusedSnapshots;
    private Counter decodedSnapshots;
    private volatile boolean combineWallets;
    private Counter combinedTransactions;
    private Counter combinedRows;
    private Counter combinedFallbacks;
    private Counter combinedLookups;
    private Counter combinedEvictions;

    @Autowired
    void configureWalletGrouping(@Value("${mall.coupon.issue.combine-wallets:false}") boolean enabled,
                                 MeterRegistry registry) {
        combinedTransactions = registry.counter("mall.coupon.issue.wallet.combined.transactions");
        combinedRows = registry.counter("mall.coupon.issue.wallet.combined.rows");
        combinedFallbacks = registry.counter("mall.coupon.issue.wallet.combined.fallbacks");
        combinedLookups = registry.counter("mall.coupon.issue.wallet.combined.lookups");
        combinedEvictions = registry.counter("mall.coupon.issue.wallet.combined.evictions");
        combineWallets = enabled && wallet.supportsGrouping();
        registry.gauge("mall.coupon.issue.wallet.grouping", this, delivery -> delivery.combineWallets ? 1 : 0);
    }

    @Autowired
    void configureSnapshotReuse(@Value("${mall.coupon.issue.reuse-verified-snapshots:false}") boolean enabled,
                                MeterRegistry registry) {
        reuseVerified = enabled;
        reusedSnapshots = registry.counter("mall.coupon.issue.wallet.snapshot", "source", "verified");
        decodedSnapshots = registry.counter("mall.coupon.issue.wallet.snapshot", "source", "decoded");
        registry.gauge("mall.coupon.issue.reuse.verified", this, delivery -> delivery.reuseVerified ? 1 : 0);
    }

    @Autowired(required = false)
    void bindDeliverySignals(CouponDeliverySignals signals) {
        this.deliverySignals = signals;
    }

    @Autowired
    public CouponIssueDelivery(CouponIssueLedger ledger, CouponIssueWallet wallet, CouponIssueSnapshot snapshots,
                               CouponIssueHolds holds, CouponClaimReservations reservations,
                               UserCouponCacheService cache, StringRedisTemplate redis, CouponIssueMapper issues,
                               CouponIssueMetrics metrics, CouponIssueShardExecutor executor,
                               @Value("${mall.coupon.issue.prefetch-keyed-enabled:false}") boolean prefetchEnabled) {
        this.ledger = ledger;
        this.wallet = wallet;
        this.snapshots = snapshots;
        this.holds = holds;
        this.reservations = reservations;
        this.cache = cache;
        this.redis = redis;
        this.issues = issues;
        this.metrics = metrics;
        this.executor = executor;
        this.prefetchEnabled = prefetchEnabled;
    }

    public CouponIssueDelivery(CouponIssueLedger ledger, CouponIssueWallet wallet, CouponIssueSnapshot snapshots,
                               CouponIssueHolds holds, CouponClaimReservations reservations,
                               UserCouponCacheService cache, StringRedisTemplate redis, CouponIssueMapper issues,
                               CouponIssueMetrics metrics, CouponIssueShardExecutor executor) {
        this(ledger, wallet, snapshots, holds, reservations, cache, redis, issues, metrics, executor, false);
    }

    @Autowired(required = false)
    void bindPrefetchGauge(MeterRegistry registry) {
        registerPrefetchGauge(registry);
    }

    void registerPrefetchGauge(MeterRegistry registry) {
        if (registry == null) {
            return;
        }
        try {
            registry.gauge(PREFETCH_GAUGE, this, delivery -> delivery.prefetchEnabled ? 1.0 : 0.0);
        } catch (RuntimeException failure) {
            log.warn("Coupon prefetch gauge registration failed", failure);
        }
        try {
            prefetchHits = registry.counter(PREFETCH_HIT_COUNTER, "path", PREFETCH_HIT_PATH);
        } catch (RuntimeException failure) {
            prefetchHits = null;
            log.warn("Coupon prefetch hit counter registration failed", failure);
        }
    }

    public void consume(List<CouponClaimMessage> messages, boolean keyed) {
        var batches = new TreeMap<Long, List<CouponClaimMessage>>();
        var failures = new Failures();
        for (var message : messages) {
            if (message == null || message.getTemplateId() == null || message.getUserId() == null || message.getId() == null) {
                metrics.record("conflict", 1);
                failures.add(new DataIntegrityViolationException("Missing coupon identity"));
                continue;
            }
            batches.computeIfAbsent(message.getTemplateId(), id -> new ArrayList<>()).add(message);
        }
        if (!batches.isEmpty()) {
            var routes = wallet.routes();
            if (combineWallets && keyed && batches.size() > 1 && messages.size() <= PREFETCH_BATCH_LIMIT) {
                batches = writeMixedWallets(batches, routes, failures);
            }
            batches.forEach((template, batch) -> failures.attempt(() -> consumeTemplate(template, batch, keyed, routes)));
        }
        failures.propagate();
    }

    private TreeMap<Long, List<CouponClaimMessage>> writeMixedWallets(
            TreeMap<Long, List<CouponClaimMessage>> batches, LongFunction<?> routes, Failures failures) {
        var databases = new LinkedHashMap<String, Map<Long, List<CouponClaimMessage>>>();
        var identities = new HashSet<Long>();
        for (var part : batches.entrySet()) {
            for (var message : part.getValue()) {
                if (!identities.add(message.getId()) || !(routes.apply(message.getUserId()) instanceof DataNode node)) {
                    return batches;
                }
                databases.computeIfAbsent(node.getDataSourceName(), key -> new TreeMap<>())
                        .computeIfAbsent(part.getKey(), key -> new ArrayList<>()).add(message);
            }
        }
        var retry = new ConcurrentLinkedQueue<List<CouponClaimMessage>>();
        failures.attempt(() -> executor.execute(databases.entrySet(), shard -> {
            if (shard.getValue().size() == 1) {
                retry.addAll(shard.getValue().values());
                return;
            }
            try {
                deliverDatabase(shard.getKey(), shard.getValue(), retry);
            } catch (RuntimeException failure) {
                if (!(failure instanceof DataIntegrityViolationException)) {
                    metrics.record("shard_failed", 1);
                }
                throw failure;
            }
        }));
        var fallback = new TreeMap<Long, List<CouponClaimMessage>>();
        for (var part : retry) {
            fallback.computeIfAbsent(part.get(0).getTemplateId(), key -> new ArrayList<>()).addAll(part);
        }
        return fallback;
    }

    private void deliverDatabase(String database, Map<Long, List<CouponClaimMessage>> groups,
                                 Collection<List<CouponClaimMessage>> retry) {
        var all = new ArrayList<CouponClaimMessage>();
        var byTemplate = new TreeMap<Long, List<CouponIssue>>();
        var verified = reuseVerified ? new VerifiedSnapshots() : null;
        try {
            var together = ledger.registeredTogether(groups, verified);
            if (together.isPresent()) {
                for (var row : together.orElseThrow()) {
                    byTemplate.computeIfAbsent(row.templateId(), key -> new ArrayList<>()).add(row);
                }
                combinedLookups.increment(groups.size() - 1);
            } else {
                groups.forEach((key, requests) -> byTemplate.put(key, registered(key, requests, verified)));
            }
            for (var rows : byTemplate.values()) {
                var pending = rows.stream().filter(row -> !row.delivered()).toList();
                if (!pending.isEmpty()) {
                    all.addAll(verified == null ? pending.stream().map(snapshots::decode).toList() : verified.forWallet(pending));
                }
            }
            if (!all.isEmpty()) {
                all.sort(Comparator.comparing(CouponClaimMessage::getId));
                long started = System.nanoTime();
                wallet.materializeTogether(database, all);
                metrics.duration("wallet", started);
                recordSnapshotSource(verified == null ? decodedSnapshots : reusedSnapshots, all.size());
                metrics.deliveryBatch(all.size());
                if (all.stream().anyMatch(m -> !m.getTemplateId().equals(all.get(0).getTemplateId()))) {
                    combinedTransactions.increment();
                    combinedRows.increment(all.size());
                }
            }
        } catch (RuntimeException failure) {
            isolate(failure);
            combinedFallbacks.increment();
            retry.addAll(groups.values());
            return;
        }
        boolean evicted = evictTogether(byTemplate);
        var failures = new Failures();
        byTemplate.forEach((template, rows) -> failures.attempt(() -> {
            try {
                finishDelivery(template, rows, rows.stream().filter(row -> !row.delivered()).toList(), evicted);
            } catch (CouponIssueLedger.ConfirmationClockDeferred deferred) {
                deferClock(template, rows);
            } catch (RuntimeException failure) {
                isolate(failure);
                retry.add(groups.get(template));
            }
        }));
        failures.propagate();
    }

    private void consumeTemplate(long template, List<CouponClaimMessage> batch, boolean keyed, LongFunction<?> routes) {
        var owners = new LinkedHashMap<Long, Long>();
        var groups = new LinkedHashMap<Object, List<CouponClaimMessage>>();
        var deferred = new ArrayList<CouponClaimMessage>();
        boolean duplicateIds = false;
        for (var message : batch) {
            var owner = owners.putIfAbsent(message.getId(), message.getUserId());
            if (owner != null) {
                duplicateIds = true;
                if (!owner.equals(message.getUserId())) {
                    deferred.add(message);
                    continue;
                }
            }
            groups.computeIfAbsent(routes.apply(message.getUserId()), key -> new ArrayList<>()).add(message);
        }
        Consumer<List<CouponClaimMessage>> action = messages -> {
            var verified = keyed && reuseVerified ? new VerifiedSnapshots() : null;
            var entries = keyed ? registered(template, messages, verified) : ledger.registerLegacy(template, messages);
            deliverOrDefer(template, entries, verified);
        };
        boolean prefetch = keyed && prefetchEnabled && !duplicateIds && groups.size() > 1;
        var proof = prefetch && reuseVerified ? new VerifiedSnapshots() : null;
        Map<Long, CouponIssue> prefetched = prefetch
                ? prefetchKeyed(template, flatten(groups.values()), proof) : Map.of();
        var failures = new Failures();
        failures.attempt(() -> executor.execute(groups.values(),
                group -> process(group, prefetchedAction(template, group, prefetched, proof, action), this::failed)));
        for (var duplicate : deferred) {
            failures.attempt(() -> executor.execute(List.of(List.of(duplicate)), group -> process(group, action, this::failed)));
        }
        failures.propagate();
    }

    private List<CouponIssue> registered(long template, List<CouponClaimMessage> messages, VerifiedSnapshots verified) {
        return verified == null ? ledger.registered(template, messages) : ledger.registered(template, messages, verified);
    }

    private Consumer<List<CouponClaimMessage>> prefetchedAction(long template, List<CouponClaimMessage> group,
                                                                Map<Long, CouponIssue> prefetched,
                                                                VerifiedSnapshots verified,
                                                                Consumer<List<CouponClaimMessage>> fallback) {
        var entries = slicePrefetched(group, prefetched);
        if (entries == null) {
            return fallback;
        }
        return messages -> {
            if (messages == group) {
                recordPrefetchHit(entries.size());
                deliverOrDefer(template, entries, verified);
            } else {
                fallback.accept(messages);
            }
        };
    }

    private void recordPrefetchHit(int rows) {
        var counter = prefetchHits;
        if (counter == null || rows <= 0) {
            return;
        }
        try {
            counter.increment(rows);
        } catch (RuntimeException failure) {
            log.warn("Coupon prefetch hit counter update failed", failure);
        }
    }

    private void deliverOrDefer(long template, List<CouponIssue> entries, VerifiedSnapshots verified) {
        try {
            deliver(template, entries, verified);
        } catch (CouponIssueLedger.ConfirmationClockDeferred clockDeferred) {
            deferClock(template, entries);
        }
    }

    private void deferClock(long template, List<CouponIssue> entries) {
        var pending = entries.stream().filter(row -> !row.delivered()).map(CouponIssue::claimId).toList();
        int scheduled = issues.expediteClockRetry(template, pending);
        metrics.record("confirmation_clock_rescheduled", scheduled);
        cleanup(entries.stream().filter(CouponIssue::delivered).toList());
    }

    private static List<CouponClaimMessage> flatten(Collection<List<CouponClaimMessage>> groups) {
        var ordered = new ArrayList<CouponClaimMessage>();
        for (var group : groups) {
            ordered.addAll(group);
        }
        return ordered;
    }

    private Map<Long, CouponIssue> prefetchKeyed(long template, List<CouponClaimMessage> ordered,
                                                 VerifiedSnapshots verified) {
        var prefetched = new LinkedHashMap<Long, CouponIssue>(ordered.size());
        executor.execute(List.of(ordered), batch -> {
            for (int start = 0; start < batch.size(); start += PREFETCH_BATCH_LIMIT) {
                var chunk = batch.subList(start, Math.min(batch.size(), start + PREFETCH_BATCH_LIMIT));
                List<CouponIssue> entries;
                try {
                    entries = registered(template, chunk, verified);
                } catch (RuntimeException failure) {
                    try {
                        isolate(failure);
                    } catch (RuntimeException fatal) {
                        metrics.record("shard_failed", 1);
                        throw fatal;
                    }
                    break;
                }
                if (!validateAndCollect(template, chunk, entries, prefetched)) {
                    break;
                }
            }
        });
        return prefetched;
    }

    private static boolean validateAndCollect(long template, List<CouponClaimMessage> chunk,
                                              List<CouponIssue> entries, Map<Long, CouponIssue> target) {
        if (entries == null || entries.size() != chunk.size()) {
            return false;
        }
        var expectedOwners = new HashMap<Long, Long>(chunk.size());
        chunk.forEach(message -> expectedOwners.put(message.getId(), message.getUserId()));
        var validated = new LinkedHashMap<Long, CouponIssue>(chunk.size());
        for (var entry : entries) {
            if (entry == null || entry.templateId() != template || entry.requestKey() == null) {
                return false;
            }
            var owner = expectedOwners.remove(entry.claimId());
            if (owner == null || entry.userId() != owner) {
                return false;
            }
            validated.put(entry.claimId(), entry);
        }
        target.putAll(validated);
        return true;
    }

    private static List<CouponIssue> slicePrefetched(List<CouponClaimMessage> group, Map<Long, CouponIssue> prefetched) {
        if (prefetched.isEmpty()) {
            return null;
        }
        var entries = new ArrayList<CouponIssue>(group.size());
        for (var message : group) {
            var entry = prefetched.get(message.getId());
            if (entry == null) {
                return null;
            }
            entries.add(entry);
        }
        return entries;
    }

    public void recover(List<CouponIssue> entries) {
        recover(entries, this::deliver);
    }

    public void recoverLeased(List<CouponIssue> preLeaseSnapshots) {
        recover(preLeaseSnapshots, this::deliverLeased);
    }

    private void deliverLeased(long template, List<CouponIssue> rows) {
        try {
            deliver(template, rows);
        } catch (CouponIssueLedger.ConfirmationClockDeferred clockDeferred) {
            int scheduled = issues.rescheduleLeasedClockRetry(template, rows);
            metrics.record("recovery_clock_rescheduled", scheduled);
        }
    }

    public boolean expediteLeased(CouponIssue preLeaseSnapshot) {
        if (preLeaseSnapshot == null) {
            return false;
        }
        if (preLeaseSnapshot.delivered()) {
            return true;
        }
        long template = preLeaseSnapshot.templateId();
        var group = List.of(preLeaseSnapshot);
        try {
            int credited = deliver(template, group);
            metrics.expediteConfirmation(credited);
            return true;
        } catch (CouponIssueLedger.ConfirmationClockDeferred clockDeferred) {
            int scheduled = issues.rescheduleLeasedClockRetry(template, group);
            metrics.record("recovery_clock_rescheduled", scheduled);
            return false;
        } catch (RuntimeException failure) {
            DataIntegrityViolationException conflict;
            try {
                conflict = isolate(failure);
            } catch (RuntimeException transientFailure) {
                metrics.record("shard_failed", 1);
                throw transientFailure;
            }
            recordConflict(preLeaseSnapshot);
            throw conflict;
        }
    }

    private void recover(List<CouponIssue> entries, BiConsumer<Long, List<CouponIssue>> action) {
        if (entries.isEmpty()) {
            return;
        }
        var routes = wallet.routes();
        var batches = new TreeMap<Long, LinkedHashMap<Object, List<CouponIssue>>>();
        for (var entry : entries) {
            batches.computeIfAbsent(entry.templateId(), key -> new LinkedHashMap<>())
                    .computeIfAbsent(routes.apply(entry.userId()), key -> new ArrayList<>()).add(entry);
        }
        var failures = new Failures();
        batches.forEach((template, groups) -> failures.attempt(() -> executor.execute(groups.values(),
                group -> process(group, rows -> action.accept(template, rows), (entry, reason) -> recordConflict(entry)))));
        failures.propagate();
    }

    private <T> void process(List<T> group, Consumer<List<T>> action, BiConsumer<T, DataIntegrityViolationException> reject) {
        try {
            isolateConflicts(group, action, reject);
        } catch (RuntimeException failure) {
            if (!(failure instanceof DataIntegrityViolationException)) {
                metrics.record("shard_failed", 1);
            }
            throw failure;
        }
    }

    private <T> void isolateConflicts(List<T> group, Consumer<List<T>> action,
                                      BiConsumer<T, DataIntegrityViolationException> reject) {
        try {
            action.accept(group);
            return;
        } catch (RuntimeException failure) {
            var conflict = isolate(failure);
            if (group.size() == 1) {
                reject.accept(group.get(0), conflict);
                return;
            }
        }
        var failures = new Failures();
        for (var row : group) {
            try {
                isolateConflicts(List.of(row), action, reject);
            } catch (DataIntegrityViolationException conflict) {
                failures.add(conflict);
            }
        }
        failures.propagate();
    }

    static DataIntegrityViolationException isolate(RuntimeException error) {
        if (error instanceof DataIntegrityViolationException row) {
            return row;
        }
        if (error instanceof BizException failure && failure.getCode() == ResultCode.COUPON_TEMPLATE_NOT_FOUND.getCode()) {
            return new DataIntegrityViolationException("Missing template for coupon issuance", error);
        }
        for (Throwable source = error; source != null; source = source.getCause()) {
            if (source instanceof SQLException sql) {
                if ("45000".equals(sql.getSQLState()) || "HY000".equals(sql.getSQLState())
                        && (sql.getErrorCode() == 1366 || sql.getErrorCode() == 3819)) {
                    return new DataIntegrityViolationException("Coupon row rejected", error);
                }
                break;
            }
        }
        throw error;
    }

    private void failed(CouponClaimMessage message, RuntimeException failure) {
        metrics.record("conflict", 1);
        log.error("Coupon issue could not be verified templateId={} claimId={} failure={}",
                message.getTemplateId(), message.getId(), failure.getClass().getSimpleName());
        throw failure;
    }

    private void recordConflict(CouponIssue entry) {
        metrics.record("conflict", 1);
        issues.recordFailure(entry.claimId(), "DATA_CONFLICT");
        log.error("Issuance requires review claimId={} origin={} attempt={}",
                entry.claimId(), entry.traceId(), entry.attempts() + 1);
    }

    private int deliver(long template, List<CouponIssue> entries) {
        return deliver(template, entries, null);
    }

    private int deliver(long template, List<CouponIssue> entries, VerifiedSnapshots verified) {
        var pending = entries.stream().filter(entry -> !entry.delivered()).toList();
        if (!pending.isEmpty()) {
            var messages = verified == null ? pending.stream().map(snapshots::decode).toList() : verified.forWallet(pending);
            recordSnapshotSource(verified == null ? decodedSnapshots : reusedSnapshots, messages.size());
            metrics.deliveryBatch(messages.size());
            long started = System.nanoTime();
            wallet.materialize(messages);
            metrics.duration("wallet", started);
        }
        return finishDelivery(template, entries, pending);
    }

    private boolean evictTogether(Map<Long, List<CouponIssue>> groups) {
        int templates = 0;
        var users = new LinkedHashSet<Long>();
        for (var rows : groups.values()) {
            var pending = rows.stream().filter(row -> !row.delivered()).toList();
            if (!pending.isEmpty()) {
                templates++;
                pending.forEach(row -> users.add(row.userId()));
            }
        }
        if (templates < 2) {
            return false;
        }
        try {
            evictUsers(List.copyOf(users));
            combinedEvictions.increment(templates - 1);
            return true;
        } catch (RuntimeException failure) {
            metrics.record("cleanup_failed", 1);
            return false;
        }
    }

    private void evictUsers(List<Long> users) {
        long started = System.nanoTime();
        if (users.size() == 1) {
            cache.evictIssuedWallet(users.get(0));
        } else {
            cache.evictIssuedWallets(users);
        }
        metrics.duration("eviction", started);
    }

    private int finishDelivery(long template, List<CouponIssue> entries, List<CouponIssue> pending) {
        return finishDelivery(template, entries, pending, false);
    }

    private int finishDelivery(long template, List<CouponIssue> entries, List<CouponIssue> pending, boolean evicted) {
        int credited = 0;
        if (!pending.isEmpty()) {
            if (!evicted) {
                try {
                    evictUsers(pending.stream().map(CouponIssue::userId).distinct().toList());
                } catch (RuntimeException failure) {
                    metrics.record("cleanup_failed", 1);
                    throw failure;
                }
            }
            long started = System.nanoTime();
            credited = ledger.hasStripedBuckets()
                    ? ledger.confirmIssues(template, pending)
                    : ledger.confirm(template, pending.stream().map(CouponIssue::claimId).toList());
            if (deliverySignals != null) {
                deliverySignals.afterConfirmation(pending, credited);
            }
            metrics.duration("confirm", started);
            metrics.record("delivered", credited);
            metrics.record("replayed", entries.size() - credited);
            log.debug("Confirmed coupon batch templateId={} claims={} newCredits={}", template, entries.size(), credited);
            if (log.isDebugEnabled()) {
                pending.forEach(row -> log.debug("Coupon issue confirmed claimId={} origin={} attempts={}",
                        row.claimId(), row.traceId(), row.attempts()));
            }
        } else {
            metrics.record("replayed", entries.size());
        }
        cleanup(entries);
        return credited;
    }

    private static void recordSnapshotSource(Counter counter, int size) {
        if (counter != null) {
            try {
                counter.increment(size);
            } catch (RuntimeException unavailable) {
                return;
            }
        }
    }

    private void cleanup(List<CouponIssue> entries) {
        var keyed = new ArrayList<CouponIssue>();
        var tracked = new ArrayList<CouponClaimMessage>();
        for (var issue : entries) {
            if (issue.requestKey() != null) {
                keyed.add(issue);
                continue;
            }
            try {
                var message = snapshots.decode(issue);
                if (message.tracksReservation()) {
                    tracked.add(message);
                } else {
                    redis.opsForValue().set(RedisKey.couponClaimToken(issue.templateId(), issue.claimId()),
                            "CONSUMED:" + issue.claimId(), Duration.ofSeconds(RedisKey.CONSUMED_TOKEN_TTL_SECONDS));
                }
            } catch (RuntimeException error) {
                metrics.record("cleanup_failed", 1);
                log.warn("Coupon cleanup pending claimId={} origin={}", issue.claimId(), issue.traceId(), error);
            }
        }
        if (keyed.size() == 1) {
            finishSingle(keyed.get(0));
        } else if (keyed.size() > 1) {
            try {
                holds.finishBatch(keyed.get(0).templateId(), keyed);
            } catch (RuntimeException error) {
                for (var issue : keyed) {
                    finishSingle(issue);
                }
            }
        }
        try {
            if (tracked.size() == 1) {
                reservations.complete(tracked.get(0));
            } else if (!tracked.isEmpty()) {
                reservations.completeBatch(tracked);
            }
        } catch (RuntimeException error) {
            metrics.record("cleanup_failed", tracked.size());
            log.warn("Coupon reservation cleanup pending count={}", tracked.size(), error);
        }
    }

    private void finishSingle(CouponIssue issue) {
        try {
            holds.finish(issue);
        } catch (RuntimeException error) {
            metrics.record("cleanup_failed", 1);
            log.warn("Coupon cleanup pending claimId={} origin={}", issue.claimId(), issue.traceId(), error);
        }
    }
}
