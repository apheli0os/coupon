package com.mall.common.seckill;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.util.LuaScriptExecutor;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;

@Component
@RequiredArgsConstructor
public class KafkaDurableReservationStore {

    public static final int MAX_BATCH_SIZE = 32;

    public enum ReserveOutcome {
        RESERVED,
        REPLAY,
        SOLD_OUT,
        DUPLICATE,
        NOT_ACTIVE,
        PAUSED,
        FENCE_MISMATCH,
        CONFLICT
    }

    public enum ReservationState {
        RESERVED_PENDING,
        KAFKA_ACKED,
        ORDER_CREATED,
        RELEASED,
        QUARANTINED
    }

    public record ReserveResult(
            ReserveOutcome outcome,
            String orderId,
            ReservationState state,
            long epoch,
            int slot,
            int version,
            long seq,
            int bucket,
            int partition,
            long offset) { }

    public record RequestRecord(
            String orderId,
            ReservationState state,
            long epoch,
            int slot,
            int version,
            long seq,
            int partition,
            long offset) { }

    public record ReservationSnapshot(
            String orderId,
            ReservationState state,
            long userId,
            String requestKey,
            int bucket,
            long epoch,
            int slot,
            int version,
            long seq,
            int partition,
            long offset,
            SeckillOrderMessage message) { }

    public record ActivityMeta(String mode, long epoch, int totalStock, String runId) { }

    public record ReservationBatch(ActivityMeta meta, List<ReservationSnapshot> snapshots) { }

    public record CloseResult(String status, int remaining, long sequence) { }

    private static final long DEFAULT_PENDING_MILLIS = Duration.ofSeconds(15).toMillis();

    private final LuaScriptExecutor lua;
    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;

    public String currentServerRunId() {
        String runId = redis.execute((RedisCallback<String>) connection -> {
            Properties info = connection.serverCommands().info("server");
            if (info == null) {
                return null;
            }
            return info.getProperty("run_id");
        });
        if (runId == null || runId.isBlank()) {
            throw new IllegalStateException("Unable to read authoritative Redis server run_id");
        }
        return runId.trim();
    }

    public long publish(long activityId, int totalStock, long epoch, Duration ttl, boolean openNow, String runId) {
        return publish(activityId, totalStock, epoch, ttl, openNow, runId,
                KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS);
    }

    public long publish(long activityId, int totalStock, long epoch, Duration ttl, boolean openNow, String runId, int lanes) {
        KafkaDurablePartitioning.requireValidActivityPartitions(lanes, KafkaDurablePartitioning.DEFAULT_TOPIC_PARTITIONS);
        List<String> keys = stockKeys(activityId);
        keys.add(RedisKey.seckillStatus(activityId));
        keys.add(RedisKey.seckillKafkaDurableMeta(activityId));
        keys.add(RedisKey.seckillKafkaDurableSlot(activityId));
        keys.add(RedisKey.seckillKafkaDurableReclaimedSlots(activityId));
        keys.add(RedisKey.seckillKafkaDurableSlotVersions(activityId));
        keys.add(RedisKey.seckillKafkaDurableSlotOwners(activityId));
        keys.add(RedisKey.seckillKafkaDurableSeq(activityId));
        keys.add(RedisKey.seckillKafkaDurableUsers(activityId));
        keys.add(RedisKey.seckillKafkaDurableOwners(activityId));
        keys.add(RedisKey.seckillKafkaDurableDue(activityId));
        List<String> res = lanes == 1
                ? lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys,
                "publish", RedisKey.SECKILL_STOCK_BUCKETS, totalStock, epoch,
                Math.max(1L, ttl.toSeconds()), openNow ? "1" : "0", runId)
                : lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys,
                "publish", RedisKey.SECKILL_STOCK_BUCKETS, totalStock, epoch,
                Math.max(1L, ttl.toSeconds()), openNow ? "1" : "0", runId, lanes);
        if (res.size() < 2 || !"OK".equals(res.get(0))) {
            throw new IllegalStateException("Kafka durable publish failed: " + res);
        }
        redis.opsForSet().add(RedisKey.seckillKafkaDurableCatalog(), Long.toString(activityId));
        return Long.parseLong(res.get(1));
    }

    public boolean activate(long activityId, Duration ttl, String expectedRunId) {
        return activate(activityId, ttl, expectedRunId, KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS);
    }

    public boolean activate(long activityId, Duration ttl, String expectedRunId, int lanes) {
        KafkaDurablePartitioning.requireValidActivityPartitions(lanes, KafkaDurablePartitioning.DEFAULT_TOPIC_PARTITIONS);
        List<String> keys = List.of(
                RedisKey.seckillStatus(activityId),
                RedisKey.seckillKafkaDurableMeta(activityId),
                RedisKey.seckillKafkaDurableSlot(activityId),
                RedisKey.seckillKafkaDurableSeq(activityId));
        List<String> res = lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys,
                "activate", Math.max(1L, ttl.toSeconds()), expectedRunId, lanes);
        return !res.isEmpty() && "OK".equals(res.get(0));
    }

    public boolean pause(long activityId) {
        List<String> res = lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE,
                List.of(RedisKey.seckillStatus(activityId)), "pause");
        return !res.isEmpty() && "PAUSED".equals(res.get(0));
    }

    public CloseResult close(long activityId, Duration ttl) {
        List<String> keys = stockKeys(activityId);
        keys.add(RedisKey.seckillStatus(activityId));
        keys.add(RedisKey.seckillKafkaDurableDue(activityId));
        keys.add(RedisKey.seckillKafkaDurableQuarantine(activityId));
        keys.add(RedisKey.seckillKafkaDurableMeta(activityId));
        keys.add(RedisKey.seckillKafkaDurableSeq(activityId));
        keys.add(RedisKey.seckillKafkaDurableSlotOwners(activityId));
        List<String> res = lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys,
                "close", RedisKey.SECKILL_STOCK_BUCKETS, Math.max(1L, ttl.toSeconds()));
        if (res.size() < 2) {
            return new CloseResult("ERR", 0, -1);
        }
        return new CloseResult(res.get(0), Integer.parseInt(res.get(1)),
                res.size() == 3 ? Long.parseLong(res.get(2)) : -1);
    }

    public ReserveResult reserve(
            SeckillOrderMessage message,
            String requestKey,
            Duration receiptTtl,
            String expectedRunId,
            long minExpectedSeq) {
        return reserve(message, requestKey, receiptTtl, expectedRunId, minExpectedSeq,
                KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS);
    }

    public ReserveResult reserve(
            SeckillOrderMessage message,
            String requestKey,
            Duration receiptTtl,
            String expectedRunId,
            long minExpectedSeq,
            int lanes) {
        return executeReservation(message, requestKey, receiptTtl, expectedRunId, minExpectedSeq, lanes, "reserve");
    }

    public ReserveResult reserveOnServingNode(
            SeckillOrderMessage message,
            String requestKey,
            Duration receiptTtl,
            long minExpectedSeq,
            int lanes) {
        return executeReservation(message, requestKey, receiptTtl, "server", minExpectedSeq, lanes, "reserve_current");
    }

    private ReserveResult executeReservation(
            SeckillOrderMessage message,
            String requestKey,
            Duration receiptTtl,
            String expectedRunId,
            long minExpectedSeq,
            int lanes,
            String action) {
        Objects.requireNonNull(message, "message is required");
        Objects.requireNonNull(requestKey, "requestKey is required");
        Objects.requireNonNull(expectedRunId, "expectedRunId is required");
        KafkaDurablePartitioning.requireValidActivityPartitions(lanes, KafkaDurablePartitioning.DEFAULT_TOPIC_PARTITIONS);
        long activityId = message.getActivityId();
        long userId = message.getUserId();
        String orderId = message.getOrderId();
        String payload = encode(message);
        int lane = KafkaDurablePartitioning.buyerLane(userId, lanes);
        List<String> keys = stockKeys(activityId);
        keys.add(RedisKey.seckillStatus(activityId));
        keys.add(RedisKey.seckillKafkaDurableMeta(activityId));
        keys.add(RedisKey.seckillKafkaDurableSlot(activityId));
        keys.add(RedisKey.seckillKafkaDurableReclaimedSlots(activityId, lane));
        keys.add(RedisKey.seckillKafkaDurableSlotVersions(activityId));
        keys.add(RedisKey.seckillKafkaDurableSlotOwners(activityId));
        keys.add(RedisKey.seckillKafkaDurableSeq(activityId));
        keys.add(RedisKey.seckillKafkaDurableUsers(activityId));
        keys.add(RedisKey.seckillKafkaDurableOwners(activityId));
        keys.add(RedisKey.seckillKafkaDurableRequest(activityId, userId, requestKey));
        keys.add(RedisKey.seckillKafkaDurableReservation(activityId, orderId));
        keys.add(RedisKey.seckillKafkaDurableDue(activityId));
        List<String> res = lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys,
                action, RedisKey.SECKILL_STOCK_BUCKETS, RedisKey.bucketOf(userId),
                userId, orderId, requestKey, DEFAULT_PENDING_MILLIS,
                Math.max(1_000L, receiptTtl.toMillis()), payload, expectedRunId, Math.max(0L, minExpectedSeq), lanes);
        if (res.isEmpty()) {
            throw new IllegalStateException("Empty kafka durable reserve response");
        }
        String code = res.get(0);
        return switch (code) {
            case "IDENTITY_UNAVAILABLE" -> throw new IllegalStateException("Unavailable Redis server identity");
            case "RESERVED" -> {
                redis.opsForSet().add(RedisKey.seckillKafkaDurableCatalog(), Long.toString(activityId));
                yield new ReserveResult(ReserveOutcome.RESERVED, res.get(1), ReservationState.RESERVED_PENDING,
                        Long.parseLong(res.get(2)), Integer.parseInt(res.get(3)), Integer.parseInt(res.get(4)),
                        Long.parseLong(res.get(5)), Integer.parseInt(res.get(6)), -1, -1L);
            }
            case "REPLAY" -> new ReserveResult(ReserveOutcome.REPLAY, res.get(1),
                    parseState(res.get(2)), Long.parseLong(res.get(3)), Integer.parseInt(res.get(4)),
                    Integer.parseInt(res.get(5)), Long.parseLong(res.get(6)), -1,
                    Integer.parseInt(res.get(7)), Long.parseLong(res.get(8)));
            case "SOLD_OUT" -> new ReserveResult(ReserveOutcome.SOLD_OUT, null, null, 0L, 0, 0, 0L, -1, -1, -1L);
            case "DUPLICATE" -> new ReserveResult(ReserveOutcome.DUPLICATE,
                    res.size() > 1 ? res.get(1) : null, null, 0L, 0, 0, 0L, -1, -1, -1L);
            case "NOT_ACTIVE" -> new ReserveResult(ReserveOutcome.NOT_ACTIVE, null, null, 0L, 0, 0, 0L, -1, -1, -1L);
            case "PAUSED" -> new ReserveResult(ReserveOutcome.PAUSED, null, null, 0L, 0, 0, 0L, -1, -1, -1L);
            case "FENCE_MISMATCH" -> new ReserveResult(ReserveOutcome.FENCE_MISMATCH, null, null, 0L, 0, 0, 0L, -1, -1, -1L);
            default -> new ReserveResult(ReserveOutcome.CONFLICT, null, null, 0L, 0, 0, 0L, -1, -1, -1L);
        };
    }

    public String markAcked(
            long activityId,
            long userId,
            String requestKey,
            String orderId,
            long epoch,
            int slot,
            int version,
            int partition,
            long offset,
            SeckillOrderMessage signedMessage) {
        List<String> keys = List.of(
                RedisKey.seckillKafkaDurableReservation(activityId, orderId),
                RedisKey.seckillKafkaDurableRequest(activityId, userId, requestKey),
                RedisKey.seckillKafkaDurableDue(activityId));
        String encoded = signedMessage == null ? "" : encode(signedMessage);
        List<String> res = lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys,
                "mark_acked", orderId, userId, requestKey, epoch, slot, version, partition, offset, encoded);
        return res.isEmpty() ? "ERR" : res.get(0);
    }

    public void updateSignedPayload(long activityId, String orderId, SeckillOrderMessage signedMessage) {
        redis.opsForHash().put(RedisKey.seckillKafkaDurableReservation(activityId, orderId),
                "payload", encode(signedMessage));
    }

    public String complete(
            long activityId,
            long userId,
            String requestKey,
            String orderId,
            long epoch,
            int slot,
            int version) {
        List<String> keys = List.of(
                RedisKey.seckillKafkaDurableReservation(activityId, orderId),
                RedisKey.seckillKafkaDurableRequest(activityId, userId, requestKey),
                RedisKey.seckillKafkaDurableDue(activityId));
        List<String> res = lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys,
                "complete", orderId, userId, requestKey, epoch, slot, version);
        return res.isEmpty() ? "ERR" : res.get(0);
    }

    public boolean completeBatch(long activityId, List<SeckillOrderMessage> messages) {
        if (messages.size() < 2 || messages.size() > MAX_BATCH_SIZE) {
            throw new IllegalArgumentException("Expected 2 to " + MAX_BATCH_SIZE + " same-activity reservations");
        }
        List<String> keys = new ArrayList<>(1 + 2 * messages.size());
        List<Object> arguments = new ArrayList<>(1 + 6 * messages.size());
        keys.add(RedisKey.seckillKafkaDurableDue(activityId));
        arguments.add("complete_batch");
        for (var message : messages) {
            if (!Objects.equals(activityId, message.getActivityId())) {
                throw new IllegalArgumentException("Mixed activity reservations");
            }
            keys.add(RedisKey.seckillKafkaDurableReservation(activityId, message.getOrderId()));
            keys.add(RedisKey.seckillKafkaDurableRequest(activityId, message.getUserId(), message.getRequestKey()));
            arguments.addAll(List.of(message.getOrderId(), message.getUserId(), message.getRequestKey(),
                    message.getAdmissionEpoch(), message.getAllocationSlot(), message.getAllocationVersion()));
        }
        List<String> result = lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys, arguments.toArray());
        return result.equals(List.of("OK", Integer.toString(messages.size())));
    }

    public String release(
            long activityId,
            int bucket,
            long userId,
            String requestKey,
            String orderId,
            long epoch,
            int slot,
            int version,
            String reason) {
        return release(activityId, bucket, userId, requestKey, orderId, epoch, slot, version, reason,
                KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS);
    }

    public String release(
            long activityId,
            int bucket,
            long userId,
            String requestKey,
            String orderId,
            long epoch,
            int slot,
            int version,
            String reason,
            int lanes) {
        if (bucket < 0 || bucket >= RedisKey.SECKILL_STOCK_BUCKETS) {
            return "MISMATCH";
        }
        KafkaDurablePartitioning.requireValidActivityPartitions(lanes, KafkaDurablePartitioning.DEFAULT_TOPIC_PARTITIONS);
        if (slot < 1 || bucket % lanes != KafkaDurablePartitioning.slotLane(slot, lanes)
                || bucket % lanes != KafkaDurablePartitioning.buyerLane(userId, lanes)) {
            return "MISMATCH";
        }
        int lane = KafkaDurablePartitioning.slotLane(slot, lanes);
        List<String> keys = List.of(
                RedisKey.seckillStockBucket(activityId, bucket),
                RedisKey.seckillKafkaDurableUsers(activityId),
                RedisKey.seckillKafkaDurableOwners(activityId),
                RedisKey.seckillKafkaDurableSlotOwners(activityId),
                RedisKey.seckillKafkaDurableReclaimedSlots(activityId, lane),
                RedisKey.seckillKafkaDurableReservation(activityId, orderId),
                RedisKey.seckillKafkaDurableRequest(activityId, userId, requestKey),
                RedisKey.seckillKafkaDurableDue(activityId),
                RedisKey.seckillStatus(activityId),
                RedisKey.seckillKafkaDurableMeta(activityId));
        List<String> res = lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys,
                "release", orderId, userId, requestKey, epoch, slot, version,
                reason == null ? "CANCELLED" : reason, bucket, lanes);
        return res.isEmpty() ? "ERR" : res.get(0);
    }

    public boolean hasAllocationConflict(long activityId, String orderId) {
        Object marker = redis.opsForHash().get(RedisKey.seckillKafkaDurableQuarantine(activityId), orderId);
        return "SLOT_VERSION_CONFLICT".equals(marker) || "REQUEST_KEY_CONFLICT".equals(marker)
                || "ACTIVE_SLOT_CONFLICT".equals(marker) || "ACTIVE_BUYER_CONFLICT".equals(marker)
                || "ORDER_ID_IDENTITY_CONFLICT".equals(marker) || "RESERVATION_QUARANTINED".equals(marker)
                || "REQUEST_KEY_ORDER_CONFLICT".equals(marker) || "ALLOCATION_CONFLICT".equals(marker)
                || "PARTITION_OWNERSHIP_CONFLICT".equals(marker);
    }

    public void recordQuarantine(long activityId, String orderId, String reason) {
        redis.opsForHash().put(RedisKey.seckillKafkaDurableQuarantine(activityId), orderId, reason);
    }

    public String markQuarantined(
            long activityId,
            long userId,
            String requestKey,
            String orderId,
            long epoch,
            int slot,
            int version,
            String reason) {
        List<String> keys = List.of(
                RedisKey.seckillStatus(activityId),
                RedisKey.seckillKafkaDurableReservation(activityId, orderId),
                RedisKey.seckillKafkaDurableRequest(activityId, userId, requestKey),
                RedisKey.seckillKafkaDurableDue(activityId),
                RedisKey.seckillKafkaDurableQuarantine(activityId));
        List<String> res = lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_KAFKA_DURABLE, keys,
                "quarantine", orderId, userId, requestKey, epoch, slot, version,
                reason == null ? "CONFLICT" : reason);
        return res.isEmpty() ? "ERR" : res.get(0);
    }

    public RequestRecord findRequest(long activityId, long userId, String requestKey) {
        Map<Object, Object> entries = redis.opsForHash()
                .entries(RedisKey.seckillKafkaDurableRequest(activityId, userId, requestKey));
        if (entries == null || entries.isEmpty() || entries.get("orderId") == null) {
            return null;
        }
        return new RequestRecord(
                String.valueOf(entries.get("orderId")),
                parseState(String.valueOf(entries.get("state"))),
                parseLong(entries.get("epoch"), 0L),
                (int) parseLong(entries.get("slot"), 0L),
                (int) parseLong(entries.get("version"), 0L),
                parseLong(entries.get("seq"), 0L),
                (int) parseLong(entries.get("partition"), -1L),
                parseLong(entries.get("offset"), -1L));
    }

    public ReservationSnapshot findReservation(long activityId, String orderId) {
        Map<Object, Object> entries = redis.opsForHash()
                .entries(RedisKey.seckillKafkaDurableReservation(activityId, orderId));
        return decodeSnapshot(orderId, entries);
    }

    public ReservationBatch readBatch(long activityId, List<String> orders) {
        if (orders.isEmpty() || orders.size() > MAX_BATCH_SIZE) {
            throw new IllegalArgumentException("Expected 1 to " + MAX_BATCH_SIZE + " reservations");
        }
        boolean single = orders.size() == 1;
        List<Object> replies = redis.executePipelined((RedisCallback<Object>) connection -> {
            var hashes = connection.hashCommands();
            var metaKey = RedisKey.seckillKafkaDurableMeta(activityId).getBytes(StandardCharsets.UTF_8);
            if (!single) {
                hashes.hGetAll(metaKey);
            }
            for (String order : orders) {
                hashes.hGetAll(RedisKey.seckillKafkaDurableReservation(activityId, order).getBytes(StandardCharsets.UTF_8));
            }
            if (single) {
                hashes.hGetAll(metaKey);
            }
            return null;
        });
        if (replies == null || replies.size() != orders.size() + 1 || !(replies.get(single ? 1 : 0) instanceof Map<?, ?> header)) {
            return null;
        }
        ActivityMeta meta = decodeMeta(header);
        if (meta == null) {
            return null;
        }
        var snapshots = new ArrayList<ReservationSnapshot>(orders.size());
        for (int i = 0; i < orders.size(); i++) {
            if (!(replies.get(single ? 0 : i + 1) instanceof Map<?, ?> row) || !orders.get(i).equals(row.get("orderId"))) {
                return null;
            }
            var snapshot = decodeSnapshot(orders.get(i), row);
            if (snapshot == null) {
                return null;
            }
            snapshots.add(snapshot);
        }
        return new ReservationBatch(meta, List.copyOf(snapshots));
    }

    private ReservationSnapshot decodeSnapshot(String orderId, Map<?, ?> entries) {
        if (entries == null || entries.isEmpty() || entries.get("state") == null) {
            return null;
        }
        String rawPayload = entries.get("payload") == null ? null : String.valueOf(entries.get("payload"));
        SeckillOrderMessage message = decode(rawPayload);
        return new ReservationSnapshot(
                orderId,
                parseState(String.valueOf(entries.get("state"))),
                parseLong(entries.get("userId"), 0L),
                entries.get("requestKey") == null ? null : String.valueOf(entries.get("requestKey")),
                (int) parseLong(entries.get("bucket"), -1L),
                parseLong(entries.get("epoch"), 0L),
                (int) parseLong(entries.get("slot"), 0L),
                (int) parseLong(entries.get("version"), 0L),
                parseLong(entries.get("seq"), 0L),
                (int) parseLong(entries.get("partition"), -1L),
                parseLong(entries.get("offset"), -1L),
                message);
    }

    public ActivityMeta readMeta(long activityId) {
        Map<Object, Object> entries = redis.opsForHash().entries(RedisKey.seckillKafkaDurableMeta(activityId));
        return decodeMeta(entries);
    }

    private static ActivityMeta decodeMeta(Map<?, ?> entries) {
        if (entries == null || entries.isEmpty() || entries.get("epoch") == null) {
            return null;
        }
        return new ActivityMeta(
                String.valueOf(entries.get("mode")),
                parseLong(entries.get("epoch"), 0L),
                (int) parseLong(entries.get("totalStock"), 0L),
                entries.get("runId") == null ? null : String.valueOf(entries.get("runId")));
    }

    public String readStatus(long activityId) {
        return redis.opsForValue().get(RedisKey.seckillStatus(activityId));
    }

    public Set<String> catalogActivities() {
        Set<String> members = redis.opsForSet().members(RedisKey.seckillKafkaDurableCatalog());
        return members == null ? Set.of() : members;
    }

    public Set<String> dueOrderIds(long activityId, long nowMillis, int limit) {
        Set<String> ids = redis.opsForZSet().rangeByScore(
                RedisKey.seckillKafkaDurableDue(activityId), 0, nowMillis, 0, limit);
        return ids == null ? Set.of() : ids;
    }

    public void deferDue(long activityId, String orderId, long nextDeadlineMillis) {
        redis.opsForZSet().add(RedisKey.seckillKafkaDurableDue(activityId), orderId, nextDeadlineMillis);
    }

    private List<String> stockKeys(long activityId) {
        List<String> keys = new ArrayList<>(RedisKey.SECKILL_STOCK_BUCKETS + 12);
        for (int i = 0; i < RedisKey.SECKILL_STOCK_BUCKETS; i++) {
            keys.add(RedisKey.seckillStockBucket(activityId, i));
        }
        return keys;
    }

    private String encode(SeckillOrderMessage message) {
        try {
            return objectMapper.writeValueAsString(message);
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Failed to serialize kafka durable message", failure);
        }
    }

    private SeckillOrderMessage decode(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return objectMapper.readValue(raw, SeckillOrderMessage.class);
        } catch (JsonProcessingException failure) {
            return null;
        }
    }

    private static ReservationState parseState(String raw) {
        if (raw == null) {
            return ReservationState.RESERVED_PENDING;
        }
        try {
            return ReservationState.valueOf(raw);
        } catch (IllegalArgumentException unknown) {
            return ReservationState.QUARANTINED;
        }
    }

    private static long parseLong(Object raw, long fallback) {
        if (raw == null) {
            return fallback;
        }
        try {
            return Long.parseLong(String.valueOf(raw));
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }
}
