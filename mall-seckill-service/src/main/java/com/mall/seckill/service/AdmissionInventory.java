package com.mall.seckill.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.AdmissionMapper.RequestKey;
import com.mall.seckill.mapper.SeckillActivityMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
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

    int activeBatcherCount() {
        return coalescer.activeCount();
    }

    int queuedCount(long activityId) {
        return coalescer.queuedCount(activityId);
    }

    public String receipt(long id, long user, String key) {
        return key == null ? null : admissions.receipt(id, user, key);
    }

    public String accept(SeckillOrderMessage message, String key) {
        return acceptReceipt(message, key).orderId();
    }

    public SeckillReceipt acceptReceipt(SeckillOrderMessage message, String key) {
        long started = System.nanoTime();
        long id = message.getActivityId();
        try {
            backlog.requireCapacity();
        } catch (BizException failure) {
            String existing = receipt(id, message.getUserId(), key);
            if (existing != null) {
                return new SeckillReceipt(existing, DURABLY_ACCEPTED);
            }
            throw failure;
        }

        var request = new AcceptRequest(message, key == null ? null : new RequestKey(message.getUserId(), key), started);
        Outcome outcome;
        try {
            outcome = coalescer.submit(id, request, admissionMode.batchSize(), batch -> acceptBatch(id, batch));
        } catch (CancellationException interrupted) {
            throw busy();
        }
        return outcome.result();
    }

    private List<Outcome> acceptBatch(long id, List<AcceptRequest> batch) {
        var timing = metrics.start();
        var attempted = new AtomicReference<BatchDecision>();
        BatchDecision committed;
        try {
            committed = Objects.requireNonNull(transactions.execute(tx -> acceptBatchLocked(id, batch, timing, attempted)),
                    "Admission transaction did not return its decision");
        } catch (RuntimeException | Error failure) {
            Throwable rejection = failure instanceof ProjectionRejected ? busy() : failure;
            BatchDecision decision = attempted.get();
            return decision == null ? Collections.nCopies(batch.size(), Outcome.rejected(rejection, false))
                    : decision.afterRollback(rejection);
        }

        if (!committed.winners().isEmpty()) {
            timing.recordBatchCommit(committed.winners().stream().map(winner -> winner.request().started()).toList());
            committed.winners().forEach(winner -> winner.request().message().setMerchantId(winner.snapshot().getMerchantId()));
            publisher.publishCommitted(committed.winners().stream().map(Winner::snapshot).toList());
        }
        return committed.outcomes();
    }

    private BatchDecision acceptBatchLocked(long id, List<AcceptRequest> batch, AdmissionPathMetrics.Sample timing,
            AtomicReference<BatchDecision> attempted) {
        timing.transactionBegun();
        AdmissionMapper.Inventory inventory = admissions.lock(id);
        timing.inventoryLocked();
        String hintedCode = batch.get(0).message().getProductCode();
        AdmissionMapper.ActivityInfo activity = admissions.activityInfo(id, hintedCode);
        BatchDecision decision = decide(id, inventory, activity, batch, timing);
        attempted.set(decision);
        if (!decision.winners().isEmpty()) {
            writeBatch(id, inventory, activity, decision, timing);
        }
        return decision;
    }

    private BatchDecision decide(long id, AdmissionMapper.Inventory inventory, AdmissionMapper.ActivityInfo activity,
            List<AcceptRequest> batch, AdmissionPathMetrics.Sample timing) {
        var users = new HashSet<Long>();
        var keys = new HashSet<RequestKey>();
        for (var request : batch) {
            users.add(request.message().getUserId());
            if (request.key() != null) {
                keys.add(request.key());
            }
        }
        var priorReceipts = new HashMap<RequestKey, String>();
        var dbActiveUsers = new HashSet<Long>();
        if (!users.isEmpty()) {
            for (var existing : admissions.existingReceipts(id, users, keys)) {
                if (existing.activeOwner()) {
                    dbActiveUsers.add(existing.userId());
                } else {
                    priorReceipts.put(new RequestKey(existing.userId(), existing.requestKey()), existing.orderId());
                }
            }
        }
        timing.contextRead();

        BizException unavailable = batchRejection(inventory, activity);
        String verifiedProductCode = activity != null && activity.verified() ? activity.productCode() : null;
        int initialStock = inventory == null ? 0 : inventory.remaining();
        var stagedReceipts = new HashMap<RequestKey, String>();
        var stagedUsers = new HashSet<Long>();
        var outcomes = new ArrayList<Outcome>(batch.size());
        var winners = new ArrayList<Winner>(batch.size());
        boolean legacyQuota = activity != null && activity.legacyQuota();
        for (var request : batch) {
            String prior = priorReceipts.get(request.key());
            String staged = stagedReceipts.get(request.key());
            if (prior != null) {
                outcomes.add(Outcome.accepted(prior, false));
            } else if (staged != null) {
                outcomes.add(Outcome.accepted(staged, true));
            } else {
                var message = request.message();
                long user = message.getUserId();
                if (legacyQuota && request.key() != null) {
                    String legacy = reservations.findRequestReceipt(id, user, request.key().key());
                    if (legacy != null) {
                        outcomes.add(Outcome.provisional(legacy));
                        continue;
                    }
                }
                var rejection = rejectionFor(message, unavailable, verifiedProductCode,
                        dbActiveUsers.contains(user), stagedUsers.contains(user), initialStock, winners.size());
                if (rejection != null) {
                    outcomes.add(rejection);
                    continue;
                }
                var snapshot = DurableOrderPublisher.snapshot(message, activity.merchantId());
                winners.add(new Winner(request, snapshot));
                stagedUsers.add(user);
                if (request.key() != null) {
                    stagedReceipts.put(request.key(), snapshot.getOrderId());
                }
                outcomes.add(Outcome.accepted(snapshot.getOrderId(), true));
            }
        }
        return new BatchDecision(List.copyOf(outcomes), List.copyOf(winners));
    }

    private BizException batchRejection(AdmissionMapper.Inventory inventory, AdmissionMapper.ActivityInfo activity) {
        if (inventory == null || inventory.frozen()) {
            return busy();
        }
        LocalDateTime now = LocalDateTime.now();
        if (activity == null || activity.status() != 1
                || now.isBefore(activity.startTime()) || !now.isBefore(activity.endTime())) {
            return new BizException(ResultCode.SECKILL_NOT_STARTED);
        }
        return null;
    }

    private Outcome rejectionFor(SeckillOrderMessage message, BizException unavailable, String verifiedProductCode,
            boolean dbOwner, boolean stagedOwner, int initialStock, int winners) {
        BizException capacity = backlog.capacityRejection();
        if (capacity != null) {
            return Outcome.rejected(capacity, false);
        }
        if (unavailable != null) {
            return Outcome.rejected(unavailable, false);
        }
        if (dbOwner || stagedOwner) {
            return Outcome.rejected(new BizException(ResultCode.SECKILL_DUPLICATE), stagedOwner);
        }
        if (initialStock <= winners) {
            return Outcome.rejected(new BizException(ResultCode.SECKILL_SOLD_OUT), initialStock > 0);
        }
        if (verifiedProductCode == null || !Objects.equals(verifiedProductCode, message.getProductCode())) {
            return Outcome.rejected(busy(), false);
        }
        return null;
    }

    private void writeBatch(long id, AdmissionMapper.Inventory inventory, AdmissionMapper.ActivityInfo activity,
            BatchDecision decision, AdmissionPathMetrics.Sample timing) {
        var rows = decision.winners().stream().map(winner -> {
            var message = winner.snapshot();
            var key = winner.request().key();
            return new AdmissionMapper.Winner(message.getOrderId(), id, message.getUserId(), key == null ? null : key.key(),
                    encode(message));
        }).toList();
        int remaining = inventory.remaining() - rows.size();
        timing.writing();
        admissions.acceptBatch(rows, admissionMode.initialRetryDelay().toMillis());
        admissions.advance(id, remaining, false);
        timing.projecting();
        if (!project(activity.endTime(), inventory, "change", inventory.revision() + 1, remaining)) {
            throw new ProjectionRejected();
        }
        timing.readyToCommit();
    }

    private record AcceptRequest(SeckillOrderMessage message, RequestKey key, long started) { }

    private record Winner(AcceptRequest request, SeckillOrderMessage snapshot) { }

    private record BatchDecision(List<Outcome> outcomes, List<Winner> winners) {
        List<Outcome> afterRollback(Throwable failure) {
            return outcomes.stream().map(outcome -> outcome.requiresCommit() ? Outcome.rejected(failure, false) : outcome).toList();
        }
    }

    private record Outcome(SeckillReceipt receipt, Throwable failure, boolean requiresCommit) {
        static Outcome accepted(String orderId, boolean requiresCommit) {
            return new Outcome(new SeckillReceipt(orderId, DURABLY_ACCEPTED), null, requiresCommit);
        }

        static Outcome provisional(String orderId) {
            return new Outcome(new SeckillReceipt(orderId, PROVISIONAL), null, false);
        }

        static Outcome rejected(Throwable failure, boolean requiresCommit) {
            return new Outcome(null, failure, requiresCommit);
        }

        SeckillReceipt result() {
            if (failure instanceof RuntimeException error) {
                throw error;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            return receipt;
        }
    }

    private static final class ProjectionRejected extends RuntimeException { }

    public boolean release(long id, long user, String order) {
        if (id == 0) {
            return skus.releasePurchase(user, order);
        }
        return Boolean.TRUE.equals(transactions.execute(tx -> releaseLocked(admissions.lock(id), id, user, order)));
    }

    public boolean releaseLegacy(long id, long user, String order, int bucket) {
        if (id <= 0 || bucket < 0 || bucket >= RedisKey.SECKILL_STOCK_BUCKETS) {
            return false;
        }
        return Boolean.TRUE.equals(transactions.execute(tx -> {
            var activity = activities.findForPublish(id);
            if (activity == null) {
                return false;
            }
            AdmissionMapper.Inventory inventory = admissions.lock(id);
            if (inventory != null) {
                return releaseLocked(inventory, id, user, order);
            }
            List<String> keys = List.of(RedisKey.seckillStockBucket(id, bucket), RedisKey.seckillUsers(id),
                    RedisKey.seckillOrderRollbackGuard(id, order), RedisKey.seckillOrderToken(id, order),
                    RedisKey.seckillReservationOwners(id), RedisKey.seckillReservationsDue(id),
                    RedisKey.seckillReservation(id, order), RedisKey.seckillStatus(id));
            boolean afterClose = admissionMode.redisSharded() && Integer.valueOf(2).equals(activity.getStatus());
            long code = lua.parse(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK, keys,
                    Long.toString(user), order, RedisKey.ROLLBACK_GUARD_TTL_SECONDS, afterClose ? "closed" : "open"))[0];
            if (code == 0 || code == 2) {
                soldOutGate.clear(id);
            }
            if (code == 2 && admissions.owns(id, user, order) == null && skus.returnAfterClose(id)) {
                admissions.recordClosedStockReturn(id, user, order);
            }
            return code == 0 || code == 1 || code == 2;
        }));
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
            SeckillActivity activity = activities.selectById(id);
            admissions.release(order);
            admissions.advance(id, next, inventory.frozen());
            skus.returnAfterClose(id);
            if (!inventory.frozen()) {
                project(activity.getEndTime(), inventory, "change", inventory.revision() + 1, next);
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
