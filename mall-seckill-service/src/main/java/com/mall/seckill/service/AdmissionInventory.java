package com.mall.seckill.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.AdmissionBackpressureException;
import com.mall.common.exception.BizException;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.LegacyStockReturn;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.SeckillReservationStore.RequestIdentity;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.AdmissionMapper.RequestKey;
import com.mall.seckill.mapper.SeckillActivityMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicReference;

import static com.mall.seckill.domain.vo.SeckillReceipt.State.DURABLY_ACCEPTED;
import static com.mall.seckill.domain.vo.SeckillReceipt.State.PROVISIONAL;

@Service
@Slf4j
@RequiredArgsConstructor
public final class AdmissionInventory {
    private final AdmissionMapper admissions;
    private final SeckillActivityMapper activities;
    private final LuaScriptExecutor lua;
    private final ObjectMapper json;
    private final TransactionTemplate transactions;
    private final SkuSales skus;
    private final AdmissionBacklog backlog;
    private final AdmissionPathMetrics metrics;
    private final SeckillAdmissionProperties admissionMode;
    private final SeckillSoldOutGate soldOutGate;

    private final DurableOrderPublisher publisher;
    private final SeckillReservationStore reservations;
    private final ActivityBatchCoalescer<AcceptRequest, Outcome> coalescer = new ActivityBatchCoalescer<>();
    private final ActivityBatchCoalescer<RequestKey, SeckillReceipt> replays = new ActivityBatchCoalescer<>();

    int activeBatcherCount() {
        return coalescer.activeCount();
    }

    int queuedCount(long activityId) {
        return coalescer.queuedCount(activityId);
    }

    public String receipt(long id, long user, String key) {
        return key == null ? null : admissions.receipt(id, user, key);
    }

    public String archivedReceipt(long id, long user, String key) {
        return key == null ? null : admissions.archivedReceipt(id, user, key);
    }

    public List<AdmissionOwner> owners(List<String> orders) {
        if (orders == null || orders.isEmpty() || orders.size() > 256
                || orders.stream().anyMatch(order -> order == null || order.isBlank() || order.length() > 64)) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        return admissions.owners(orders);
    }

    public record AdmissionResult(SeckillReceipt receipt, boolean newlyAccepted) { }

    public AdmissionResult accept(SeckillOrderMessage message, String key) {
        long started = System.nanoTime();
        long id = message.getActivityId();
        var request = new AcceptRequest(message, key == null ? null : new RequestKey(message.getUserId(), key), started);
        BizException failure = backlog.capacityRejection(id);
        if (failure != null) {
            return replayOrReject(id, request.key(), failure, true);
        }
        Outcome outcome;
        try {
            outcome = coalescer.submit(id, request, admissionMode.batchSize(), admissionMode.queueCapacity(),
                    admissionMode.queueTimeout(), batch -> acceptBatch(id, batch));
        } catch (ActivityBatchCoalescer.QueueRejected full) {
            metrics.overflow(full.timedOut());
            return replayOrReject(id, request.key(), busy(), false);
        } catch (CancellationException interrupted) {
            throw busy();
        }
        return outcome.result();
    }

    private AdmissionResult replayOrReject(long id, RequestKey key, BizException failure, boolean backpressure) {
        if (key != null) {
            try {
                var receipt = replays.submit(id, key, admissionMode.batchSize(), admissionMode.queueCapacity(),
                        admissionMode.queueTimeout(), keys -> replayOnly(id, keys));
                if (receipt != null) {
                    return new AdmissionResult(receipt, false);
                }
            } catch (ActivityBatchCoalescer.QueueRejected full) {
                metrics.replayOverflow(full.timedOut());
                throw AdmissionBackpressureException.replayUnavailable();
            } catch (CancellationException interrupted) {
                throw busy();
            }
        }
        if (backpressure) {
            backlog.recordRejection();
        }
        throw failure;
    }

    private List<SeckillReceipt> replayOnly(long id, List<RequestKey> keys) {
        metrics.replayed(keys.size());
        var distinct = keys.stream().distinct().toList();
        var found = new HashMap<RequestKey, SeckillReceipt>();
        for (var row : admissions.keyedReceipts(id, distinct)) {
            var key = new RequestKey(row.userId(), row.requestKey());
            if (row.provisional()) {
                found.putIfAbsent(key, new SeckillReceipt(row.orderId(), PROVISIONAL));
            } else {
                found.put(key, new SeckillReceipt(row.orderId(), DURABLY_ACCEPTED));
            }
        }
        var missing = distinct.stream().filter(key -> !found.containsKey(key))
                .map(key -> new RequestIdentity(key.userId(), key.key())).toList();
        if (!missing.isEmpty()) {
            try {
                reservations.findRequestReceipts(id, missing).forEach((key, order) ->
                        found.put(new RequestKey(key.userId(), key.requestId()), new SeckillReceipt(order, PROVISIONAL)));
            } catch (DataAccessException | IllegalStateException unavailable) {
                log.debug("Legacy receipts unavailable for activity {}", id, unavailable);
            }
        }
        return keys.stream().map(found::get).toList();
    }

    private List<Outcome> acceptBatch(long id, List<AcceptRequest> batch) {
        var timing = metrics.start();
        LegacyLookup legacy = lookupLegacyReceipts(id, batch);
        timing.legacyRead();
        var attempted = new AtomicReference<BatchDecision>();
        BatchDecision committed;
        try {
            committed = Objects.requireNonNull(transactions.execute(tx -> acceptBatchLocked(id, batch, legacy, timing, attempted)),
                    "Admission transaction did not return its decision");
        } catch (RuntimeException | Error failure) {
            Throwable rejection = failure instanceof ProjectionRejected ? busy() : failure;
            BatchDecision decision = attempted.get();
            return decision == null ? Collections.nCopies(batch.size(), new Rejected(rejection, false))
                    : decision.afterRollback(rejection);
        }

        if (!committed.winners().isEmpty()) {
            timing.recordBatchCommit(committed.winners().stream().map(winner -> winner.request().started()).toList());
            committed.winners().forEach(winner -> winner.request().message().setMerchantId(winner.snapshot().getMerchantId()));
            publisher.publishCommitted(committed.winners().stream().map(Winner::snapshot).toList());
        }
        return committed.outcomes();
    }

    private LegacyLookup lookupLegacyReceipts(long id, List<AcceptRequest> batch) {
        var identities = batch.stream().filter(request -> request.key() != null).map(AcceptRequest::identity).distinct().toList();
        if (identities.isEmpty()) {
            return new LegacyLookup(Map.of(), LegacyPhase.FENCED);
        }
        try {
            var snapshot = reservations.findRequestReceiptsWithStatus(id, identities);
            return new LegacyLookup(snapshot.receipts(), LegacyPhase.fromStatus(snapshot.activityStatus()));
        } catch (RuntimeException failure) {
            return new LegacyLookup(Map.of(), LegacyPhase.UNAVAILABLE);
        }
    }

    private BatchDecision acceptBatchLocked(long id, List<AcceptRequest> batch, LegacyLookup legacy,
            AdmissionPathMetrics.Sample timing,
            AtomicReference<BatchDecision> attempted) {
        timing.transactionBegun();
        AdmissionMapper.Inventory inventory = admissions.lock(id);
        timing.inventoryLocked();
        AdmissionMapper.ActivityInfo activity = admissions.activityInfo(id);
        BatchState state = readBatchState(id, batch, legacy, timing);
        BatchAvailability availability = batchAvailability(inventory, activity);
        List<Outcome> outcomes = batch.stream().map(request -> state.decide(request, availability)).toList();
        var decision = new BatchDecision(outcomes, List.copyOf(state.winners));
        attempted.set(decision);
        if (availability instanceof OpenBatch open) {
            if (!decision.winners().isEmpty()) {
                writeBatch(id, open, decision, timing);
            } else if (state.repairProjection) {
                var current = open.inventory();
                project(open.activity().endTime(), current, "change", current.revision(), current.remaining());
            }
        }
        return decision;
    }

    private BatchState readBatchState(long id, List<AcceptRequest> batch, LegacyLookup legacy,
            AdmissionPathMetrics.Sample timing) {
        var users = new HashSet<Long>();
        var keys = new HashSet<RequestKey>();
        for (var request : batch) {
            users.add(request.message().getUserId());
            if (request.key() != null) {
                keys.add(request.key());
            }
        }
        var state = new BatchState(legacy);
        for (var existing : admissions.existingReceipts(id, users, keys)) {
            if (existing.activeOwner()) {
                state.dbActiveUsers.add(existing.userId());
            } else if (existing.provisional()) {
                state.archivedReceipts.put(new RequestKey(existing.userId(), existing.requestKey()), existing.orderId());
            } else {
                state.priorReceipts.put(new RequestKey(existing.userId(), existing.requestKey()), existing.orderId());
            }
        }
        timing.contextRead();
        return state;
    }

    private BatchAvailability batchAvailability(AdmissionMapper.Inventory inventory, AdmissionMapper.ActivityInfo activity) {
        if (inventory == null || inventory.frozen()) {
            return new ClosedBatch(busy());
        }
        LocalDateTime now = LocalDateTime.now();
        if (activity == null || activity.status() != 1
                || now.isBefore(activity.startTime()) || !now.isBefore(activity.endTime())) {
            return new ClosedBatch(new BizException(ResultCode.SECKILL_NOT_STARTED));
        }
        return new OpenBatch(inventory, activity, activity.verified() ? activity.productCode() : null);
    }

    private final class BatchState {
        private final LegacyLookup legacy;
        private final Map<RequestKey, String> priorReceipts = new HashMap<>();
        private final Map<RequestKey, String> archivedReceipts = new HashMap<>();
        private final Map<RequestKey, String> stagedReceipts = new HashMap<>();
        private final HashSet<Long> dbActiveUsers = new HashSet<>();
        private final HashSet<Long> stagedUsers = new HashSet<>();
        private final List<Winner> winners = new ArrayList<>();
        private boolean repairProjection;

        private BatchState(LegacyLookup legacy) {
            this.legacy = legacy;
        }

        private Outcome decide(AcceptRequest request, BatchAvailability availability) {
            if (request.key() != null) {
                Outcome replay = replayOrReject(request);
                if (replay != null) {
                    return replay;
                }
            }
            BizException capacity = backlog.capacityRejection(request.message().getActivityId());
            if (capacity != null) {
                backlog.recordRejection();
                return new Rejected(capacity, false);
            }
            if (availability instanceof ClosedBatch closed) {
                return new Rejected(closed.failure(), false);
            }
            if (request.key() != null && legacy.phase() != LegacyPhase.FENCED) {
                repairProjection = legacy.phase() == LegacyPhase.MISSING_PROJECTION;
                return new Rejected(busy(), false);
            }
            return admit(request, (OpenBatch) availability);
        }

        private Outcome replayOrReject(AcceptRequest request) {
            String prior = priorReceipts.get(request.key());
            if (prior != null) {
                return new Accepted(new SeckillReceipt(prior, DURABLY_ACCEPTED), false, false);
            }
            String staged = stagedReceipts.get(request.key());
            if (staged != null) {
                return new Accepted(new SeckillReceipt(staged, DURABLY_ACCEPTED), false, true);
            }
            String archived = archivedReceipts.get(request.key());
            if (archived != null) {
                return new Accepted(new SeckillReceipt(archived, PROVISIONAL), false, false);
            }
            if (legacy.phase() == LegacyPhase.UNAVAILABLE) {
                return new Rejected(busy(), false);
            }
            String original = legacy.receipts().get(request.identity());
            return original == null ? null : new Accepted(new SeckillReceipt(original, PROVISIONAL), false, false);
        }

        private Outcome admit(AcceptRequest request, OpenBatch open) {
            var message = request.message();
            long user = message.getUserId();
            boolean stagedOwner = stagedUsers.contains(user);
            if (dbActiveUsers.contains(user) || stagedOwner) {
                return new Rejected(new BizException(ResultCode.SECKILL_DUPLICATE), stagedOwner);
            }
            int initialStock = open.inventory().remaining();
            if (initialStock <= winners.size()) {
                return new Rejected(new BizException(ResultCode.SECKILL_SOLD_OUT), initialStock > 0);
            }
            if (open.verifiedProductCode() == null || !open.verifiedProductCode().equals(message.getProductCode())) {
                return new Rejected(busy(), false);
            }
            var snapshot = DurableOrderPublisher.snapshot(message, open.activity().merchantId());
            winners.add(new Winner(request, snapshot));
            stagedUsers.add(user);
            if (request.key() != null) {
                stagedReceipts.put(request.key(), snapshot.getOrderId());
            }
            return new Accepted(new SeckillReceipt(snapshot.getOrderId(), DURABLY_ACCEPTED), true, true);
        }
    }

    private void writeBatch(long id, OpenBatch open, BatchDecision decision, AdmissionPathMetrics.Sample timing) {
        var rows = decision.winners().stream().map(winner -> {
            var message = winner.snapshot();
            var key = winner.request().key();
            return new AdmissionMapper.Winner(message.getOrderId(), id, message.getUserId(), key == null ? null : key.key(),
                    encode(message));
        }).toList();
        AdmissionMapper.Inventory inventory = open.inventory();
        int remaining = inventory.remaining() - rows.size();
        timing.writing();
        admissions.acceptBatch(rows, admissionMode.initialRetryDelay().toMillis());
        admissions.advance(id, remaining, false);
        timing.projecting();
        if (!project(open.activity().endTime(), inventory, "change", inventory.revision() + 1, remaining)) {
            throw new ProjectionRejected();
        }
        timing.readyToCommit();
    }

    private sealed interface BatchAvailability permits OpenBatch, ClosedBatch { }

    private record OpenBatch(AdmissionMapper.Inventory inventory, AdmissionMapper.ActivityInfo activity,
                             String verifiedProductCode) implements BatchAvailability {
        private OpenBatch {
            Objects.requireNonNull(inventory);
            Objects.requireNonNull(activity);
        }
    }

    private record ClosedBatch(BizException failure) implements BatchAvailability { }

    private record LegacyLookup(Map<RequestIdentity, String> receipts, LegacyPhase phase) { }

    private enum LegacyPhase {
        FENCED, UNFENCED, MISSING_PROJECTION, UNAVAILABLE;

        static LegacyPhase fromStatus(String status) {
            if (status == null) {
                return MISSING_PROJECTION;
            }
            return status.startsWith("D:") ? FENCED : UNFENCED;
        }
    }

    private record AcceptRequest(SeckillOrderMessage message, RequestKey key, long started) {
        RequestIdentity identity() {
            return new RequestIdentity(key.userId(), key.key());
        }
    }

    private record Winner(AcceptRequest request, SeckillOrderMessage snapshot) { }

    private record BatchDecision(List<Outcome> outcomes, List<Winner> winners) {
        List<Outcome> afterRollback(Throwable failure) {
            return outcomes.stream().map(outcome -> outcome.requiresCommit() ? new Rejected(failure, false) : outcome).toList();
        }
    }

    private sealed interface Outcome permits Accepted, Rejected {
        boolean requiresCommit();

        AdmissionResult result();
    }

    private record Accepted(SeckillReceipt receipt, boolean newlyAccepted, boolean requiresCommit) implements Outcome {
        @Override
        public AdmissionResult result() {
            return new AdmissionResult(receipt, newlyAccepted);
        }
    }

    private record Rejected(Throwable failure, boolean requiresCommit) implements Outcome {
        private Rejected {
            Objects.requireNonNull(failure);
        }

        @Override
        public AdmissionResult result() {
            if (failure instanceof RuntimeException error) {
                throw error;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException(failure);
        }
    }

    private static final class ProjectionRejected extends RuntimeException { }

    public boolean release(long id, long user, String order) {
        if (id == 0) {
            return skus.releasePurchase(user, order);
        }
        return Boolean.TRUE.equals(transactions.execute(tx -> releaseLocked(admissions.lock(id), id, user, order)));
    }

    public List<String> releaseBatch(long id, List<AdmissionOwner> requests) {
        if (id <= 0 || requests == null || requests.isEmpty() || requests.size() > 500) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        var owners = new HashMap<String, Long>();
        for (var owner : requests) {
            if (owner == null || owner.activityId() != id || owner.orderId() == null || owner.orderId().isBlank()) {
                throw new BizException(ResultCode.PARAM_ERROR);
            }
            var prior = owners.putIfAbsent(owner.orderId(), owner.userId());
            if (prior != null && prior != owner.userId()) {
                throw new BizException(ResultCode.PARAM_ERROR);
            }
        }
        return Objects.requireNonNull(transactions.execute(tx -> releaseBatchLocked(id, owners)));
    }

    private List<String> releaseBatchLocked(long id, Map<String, Long> owners) {
        return releaseBatchLocked(id, owners, admissions.lock(id));
    }

    private List<String> releaseBatchLocked(long id, Map<String, Long> owners, AdmissionMapper.Inventory inventory) {
        if (inventory == null) {
            return List.of();
        }
        var confirmed = new ArrayList<String>();
        var active = new ArrayList<String>();
        for (var row : admissions.lockReceipts(id, owners.keySet())) {
            if (Long.valueOf(row.userId()).equals(owners.get(row.orderId()))) {
                confirmed.add(row.orderId());
                if (row.active()) {
                    active.add(row.orderId());
                }
            }
        }
        if (!active.isEmpty()) {
            if (admissions.releaseBatch(id, active) != active.size()) {
                throw new IllegalStateException("Receipt release count changed under lock");
            }
            int next = Math.addExact(inventory.remaining(), active.size());
            admissions.advance(id, next, inventory.frozen());
            boolean closed = skus.returnAfterClose(id, active.size());
            if (!closed && !inventory.frozen()) {
                project(activities.selectById(id).getEndTime(), inventory, "change", inventory.revision() + 1, next);
            }
        }
        return List.copyOf(confirmed);
    }

    public boolean releaseLegacy(long id, long user, String order, int bucket) {
        if (id <= 0 || bucket < 0 || bucket >= RedisKey.SECKILL_STOCK_BUCKETS) {
            return false;
        }
        return !releaseLegacyBatch(id, List.of(new LegacyStockReturn(order, user, id, bucket))).isEmpty();
    }

    public List<String> releaseLegacyBatch(long id, List<LegacyStockReturn> requests) {
        if (requests == null || requests.isEmpty() || requests.size() > 500) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        var unique = new LinkedHashMap<String, LegacyStockReturn>();
        for (var request : requests) {
            if (request == null || !request.validFor(id)) {
                throw new BizException(ResultCode.PARAM_ERROR);
            }
            var previous = unique.putIfAbsent(request.orderId(), request);
            if (previous != null && !previous.equals(request)) {
                throw new BizException(ResultCode.PARAM_ERROR);
            }
        }
        return Objects.requireNonNull(transactions.execute(tx -> {
            var activity = activities.findForPublish(id);
            if (activity == null) {
                return List.of();
            }
            AdmissionMapper.Inventory inventory = admissions.lock(id);
            if (inventory != null) {
                if (unique.size() == 1) {
                    var item = unique.values().iterator().next();
                    return releaseLocked(inventory, id, item.userId(), item.orderId()) ? List.of(item.orderId()) : List.of();
                }
                var owners = new HashMap<String, Long>();
                unique.forEach((order, request) -> owners.put(order, request.userId()));
                return releaseBatchLocked(id, owners, inventory);
            }
            boolean afterClose = admissionMode.redisSharded() && Integer.valueOf(2).equals(activity.getStatus());
            var items = List.copyOf(unique.values());
            var confirmed = new ArrayList<String>();
            for (int start = 0; start < items.size(); start += 100) {
                restoreRedisPage(id, items.subList(start, Math.min(start + 100, items.size())), afterClose, confirmed);
            }
            return List.copyOf(confirmed);
        }));
    }

    private void restoreRedisPage(long id, List<LegacyStockReturn> items, boolean afterClose, List<String> confirmed) {
        var keys = new ArrayList<String>(items.size() * 8);
        var arguments = new ArrayList<Object>(items.size() * 4);
        for (var item : items) {
            String order = item.orderId();
            Collections.addAll(keys, RedisKey.seckillStockBucket(id, item.bucket()), RedisKey.seckillUsers(id),
                    RedisKey.seckillOrderRollbackGuard(id, order), RedisKey.seckillOrderToken(id, order),
                    RedisKey.seckillReservationOwners(id), RedisKey.seckillReservationsDue(id),
                    RedisKey.seckillReservation(id, order), RedisKey.seckillStatus(id));
            Collections.addAll(arguments, Long.toString(item.userId()), order, RedisKey.ROLLBACK_GUARD_TTL_SECONDS,
                    afterClose ? "closed" : "open");
        }
        var results = lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK, keys, arguments.toArray());
        if (results.size() != (items.size() == 1 ? 2 : items.size())) {
            throw new IllegalStateException("Incomplete Redis stock release results");
        }
        boolean returned = false;
        for (int i = 0; i < items.size(); i++) {
            var item = items.get(i);
            long code = results.get(i);
            if (code == 2 && admissions.owns(id, item.userId(), item.orderId()) == null && skus.returnAfterClose(id)) {
                admissions.recordClosedStockReturn(id, item.userId(), item.orderId());
            }
            if (code == 0 || code == 1 || code == 2) {
                confirmed.add(item.orderId());
                returned |= code != 1;
            }
        }
        if (returned) {
            soldOutGate.clear(id);
        }
    }

    private boolean releaseLocked(AdmissionMapper.Inventory inventory, long id, long user, String order) {
        if (inventory == null) {
            return false;
        }
        Boolean active = admissions.owns(id, user, order);
        if (active == null) {
            return false;
        }
        if (active) {
            int next = inventory.remaining() + 1;
            admissions.release(order);
            admissions.advance(id, next, inventory.frozen());
            boolean closed = skus.returnAfterClose(id);
            if (!closed && !inventory.frozen()) {
                project(activities.selectById(id).getEndTime(), inventory, "change", inventory.revision() + 1, next);
            }
        }
        return true;
    }

    public void recover(long id) {
        transactions.executeWithoutResult(tx -> {
            SeckillActivity activity = activities.findForPublish(id);
            if (activity == null) {
                throw new BizException(ResultCode.SECKILL_ACTIVITY_NOT_FOUND);
            }
            AdmissionMapper.Inventory inventory = admissions.lock(id);
            if (inventory == null || !Integer.valueOf(1).equals(activity.getStatus())
                    || !LocalDateTime.now().isBefore(activity.getEndTime())
                    || inventory.remaining() + (long) admissions.activeCount(id) != activity.getTotalStock()) {
                throw busy();
            }
            admissions.reopen(id);
            if (!project(activity.getEndTime(), inventory, "restore", inventory.revision() + 1, inventory.remaining())) {
                throw busy();
            }
        });
    }

    public void open(SeckillActivity activity, AdmissionMapper.Inventory inventory) {
        if (inventory.frozen() || !project(activity.getEndTime(), inventory, "open", inventory.revision(), inventory.remaining())) {
            throw busy();
        }
    }

    public void activatePreheated(SeckillActivity activity, AdmissionMapper.Inventory current) {
        if (!project(activity.getEndTime(), current, "activate", current.revision(), current.remaining())) {
            throw busy();
        }
    }

    private boolean project(LocalDateTime end, AdmissionMapper.Inventory current, String op, long revision, int remaining) {
        long ttl = RedisKey.activityKeyTtl(LocalDateTime.now(), end).toSeconds();
        List<String> keys = new ArrayList<>(RedisKey.SECKILL_STOCK_BUCKETS + 1);
        for (int i = 0; i < RedisKey.SECKILL_STOCK_BUCKETS; i++) {
            keys.add(RedisKey.seckillStockBucket(current.activityId(), i));
        }
        keys.add(RedisKey.seckillStatus(current.activityId()));
        if ("activate".equals(op)) {
            keys.add(RedisKey.seckillUsers(current.activityId()));
            keys.add(RedisKey.seckillReservationOwners(current.activityId()));
            keys.add(RedisKey.seckillReservationsDue(current.activityId()));
        }
        try {
            long[] reply = lua.parse(lua.execute("lua/seckill_admission_projection.lua", keys, op, current.revision(),
                    current.remaining(), revision, remaining, ttl));
            if (reply[0] != 1) {
                log.warn("Admission projection mismatch activity={} revision={} remaining={} operation={} bucketOrStatus={}",
                        current.activityId(), current.revision(), current.remaining(), op, reply[1]);
            }
            return reply[0] == 1;
        } catch (RuntimeException error) {
            log.warn("Admission projection unavailable for activity {}", current.activityId(), error);
            return false;
        }
    }

    private String encode(SeckillOrderMessage message) {
        try {
            return json.writeValueAsString(message);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot encode admission " + message.getOrderId(), error);
        }
    }

    static BizException busy() {
        return new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "暂停新增受理，请使用相同的请求标识重试");
    }
}
