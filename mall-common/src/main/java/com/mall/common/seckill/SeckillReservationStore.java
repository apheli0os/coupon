package com.mall.common.seckill;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.util.LuaScriptExecutor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.Limit;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

@Component
@RequiredArgsConstructor
@Slf4j
public class SeckillReservationStore {

    public enum Claim { FIRST, RESUMED, REJECTED }

    public record ReleasedReservation(long activityId, String orderId, long userId, ReleaseReason reason) { }

    public record RequestReceipt(String orderId, String activityStatus) { }

    public record RequestIdentity(long userId, String requestId) { }

    public record BatchRequestReceipts(Map<RequestIdentity, String> receipts, String activityStatus) { }

    public record RecoveryBatch(long activityId, long deadlineMillis, List<String> orderIds) {
        public RecoveryBatch {
            orderIds = List.copyOf(orderIds);
            if (orderIds.size() > RECOVERY_BATCH_SIZE) {
                throw new IllegalArgumentException("Too many leased reservations");
            }
        }
    }

    public record QuarantinedReservation(String orderId, String reason) { }

    public record RecoveryResult(List<ReleasedReservation> released, List<SeckillOrderMessage> resumed,
                                 List<QuarantinedReservation> quarantined) {
        public RecoveryResult {
            released = List.copyOf(released);
            resumed = List.copyOf(resumed);
            quarantined = List.copyOf(quarantined);
        }
    }

    private record CatalogRegistration(long activityId, Instant day) { }

    public static final int RECOVERY_CATALOG_DAYS = 3;
    private static final long PENDING_MILLIS = Duration.ofSeconds(RedisKey.TOKEN_TTL_SECONDS).toMillis();
    private static final long PROCESSING_RETRY_MILLIS = Duration.ofSeconds(30).toMillis();
    private static final int RESERVATION_BATCH_SIZE = 256;
    private static final int RECOVERY_BATCH_SIZE = 64;
    private static final int MAX_RECOVERY_ATTEMPTS = 5;

    private final LuaScriptExecutor luaExecutor;
    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;
    private final Cache<CatalogRegistration, CatalogRegistration> catalogRegistrations = Caffeine.newBuilder()
            .maximumSize(4096)
            .expireAfterWrite(Duration.ofMinutes(5))
            .build();

    public long[] reserve(SeckillOrderMessage message) {
        return reserve(message, null, Duration.ZERO);
    }

    public String findRequestReceipt(Long activityId, long userId, String requestId) {
        return redis.opsForValue().get(RedisKey.seckillRequestReceipt(activityId, userId, requestId));
    }

    public Map<RequestIdentity, String> findRequestReceipts(long activityId, Collection<RequestIdentity> requests) {
        return readRequestReceipts(activityId, requests, false).receipts();
    }

    public BatchRequestReceipts findRequestReceiptsWithStatus(long activityId, Collection<RequestIdentity> requests) {
        return readRequestReceipts(activityId, requests, true);
    }

    private BatchRequestReceipts readRequestReceipts(long activityId, Collection<RequestIdentity> requests, boolean includeStatus) {
        List<RequestIdentity> distinct = requests.stream().filter(Objects::nonNull).distinct().toList();
        if (distinct.isEmpty()) {
            return new BatchRequestReceipts(Map.of(), null);
        }
        var keys = new ArrayList<String>(distinct.size() + 1);
        for (var request : distinct) {
            keys.add(RedisKey.seckillRequestReceipt(activityId, request.userId(), request.requestId()));
        }
        if (includeStatus) {
            keys.add(RedisKey.seckillStatus(activityId));
        }
        List<String> values = redis.opsForValue().multiGet(keys);
        if (values == null || values.size() != keys.size()) {
            throw new IllegalStateException("Missing Redis batch receipt response");
        }
        var receipts = new HashMap<RequestIdentity, String>();
        for (int index = 0; index < distinct.size(); index++) {
            String receipt = values.get(index);
            if (receipt != null) {
                receipts.put(distinct.get(index), receipt);
            }
        }
        return new BatchRequestReceipts(receipts, includeStatus ? values.get(distinct.size()) : null);
    }

    public RequestReceipt findRequestReceiptWithStatus(long activityId, long userId, String requestId) {
        List<String> values = redis.opsForValue().multiGet(List.of(
                RedisKey.seckillRequestReceipt(activityId, userId, requestId), RedisKey.seckillStatus(activityId)));
        if (values == null || values.size() != 2) {
            throw new IllegalStateException("Missing Redis receipt and admission status response");
        }
        return new RequestReceipt(values.get(0), values.get(1));
    }

    public long[] reserve(SeckillOrderMessage message, String requestId, Duration receiptTtl) {
        Long activityId = message.getActivityId();
        String orderId = message.getOrderId();
        String payload;
        try {
            payload = objectMapper.writeValueAsString(message);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("无法序列化秒杀预占消息", e);
        }
        List<String> keys = stockKeys(activityId);
        keys.add(RedisKey.seckillUsers(activityId));
        keys.add(RedisKey.seckillStatus(activityId));
        keys.add(RedisKey.seckillReservationOwners(activityId));
        keys.add(RedisKey.seckillReservation(activityId, orderId));
        keys.add(RedisKey.seckillReservationsDue(activityId));
        if (requestId != null) {
            keys.add(RedisKey.seckillRequestReceipt(activityId, message.getUserId(), requestId));
        }
        long[] result = luaExecutor.parse(luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL, keys,
                message.getUserId(), RedisKey.bucketOf(message.getUserId()), RedisKey.SECKILL_STOCK_BUCKETS,
                orderId, PENDING_MILLIS, payload, receiptTtl.toMillis()));
        if (result[0] == 0) {
            registerRecoveryActivity(activityId);
        }
        return result;
    }

    private void registerRecoveryActivity(long activityId) {
        Instant day = Instant.now().truncatedTo(ChronoUnit.DAYS);
        catalogRegistrations.get(new CatalogRegistration(activityId, day), registration -> {
            try {
                String key = RedisKey.seckillRecoveryCatalog(registration.day().toEpochMilli(),
                        RedisKey.recoveryCatalogShardOf(registration.activityId()));
                long expiry = registration.day().plus(RECOVERY_CATALOG_DAYS, ChronoUnit.DAYS).toEpochMilli();
                luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RECOVERY_REGISTER, List.of(key), activityId, expiry);
                return registration;
            } catch (RuntimeException e) {
                log.warn("Seckill recovery activity registration failed activityId={}", activityId, e);
                return null;
            }
        });
    }

    public Set<String> recoveryActivityIds(Instant day, int shard, String after, int limit) {
        Range<String> range = after == null ? Range.unbounded()
                : Range.of(Range.Bound.exclusive(after), Range.Bound.unbounded());
        Set<String> activities = redis.opsForZSet().rangeByLex(RedisKey.seckillRecoveryCatalog(day.toEpochMilli(), shard),
                range, Limit.limit().count(limit));
        return activities == null ? Set.of() : activities;
    }

    public boolean claim(SeckillOrderMessage message) {
        return claimForCreation(message) != Claim.REJECTED;
    }

    public Claim claimForCreation(SeckillOrderMessage message) {
        List<String> keys = reservationKeys(message.getActivityId(), message.getOrderId());
        long[] result = luaExecutor.parse(luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM,
                keys, message.getOrderId(), message.getUserId(), message.getStockBucket(), PROCESSING_RETRY_MILLIS));
        if (result[0] != 1) {
            return Claim.REJECTED;
        }
        return result[1] == 1 ? Claim.FIRST : Claim.RESUMED;
    }

    public void complete(Long activityId, String orderId) {
        luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_COMPLETE,
                reservationKeys(activityId, orderId), orderId, RedisKey.CONSUMED_TOKEN_TTL_SECONDS);
    }

    public List<Claim> claimBatchForCreation(Long activityId, List<SeckillOrderMessage> messages) {
        if (messages.stream().anyMatch(message -> !Objects.equals(activityId, message.getActivityId()))) {
            throw new IllegalArgumentException("Reservation batch must belong to one activity");
        }
        List<Claim> claims = new ArrayList<>(messages.size());
        for (int start = 0; start < messages.size(); start += RESERVATION_BATCH_SIZE) {
            int end = Math.min(start + RESERVATION_BATCH_SIZE, messages.size());
            claimChunk(activityId, messages.subList(start, end), claims);
        }
        return claims;
    }

    private void claimChunk(Long activityId, List<SeckillOrderMessage> messages, List<Claim> claims) {
        List<String> orderIds = messages.stream().map(SeckillOrderMessage::getOrderId).toList();
        List<Object> args = new ArrayList<>(1 + messages.size() * 3);
        args.add(PROCESSING_RETRY_MILLIS);
        for (SeckillOrderMessage message : messages) {
            args.add(message.getOrderId());
            args.add(message.getUserId());
            args.add(message.getStockBucket());
        }
        List<Long> result = luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_BATCH,
                batchReservationKeys(activityId, orderIds), args.toArray());
        if (result.size() != messages.size()) {
            throw new IllegalStateException("Unexpected reservation batch claim result size");
        }
        for (long code : result) {
            Claim claim = switch (Math.toIntExact(code)) {
                case 0 -> Claim.REJECTED;
                case 1 -> Claim.FIRST;
                case 2 -> Claim.RESUMED;
                default -> throw new IllegalStateException("Unexpected reservation batch claim result");
            };
            claims.add(claim);
        }
    }

    public void completeBatch(Long activityId, List<String> orderIds) {
        for (int start = 0; start < orderIds.size(); start += RESERVATION_BATCH_SIZE) {
            int end = Math.min(start + RESERVATION_BATCH_SIZE, orderIds.size());
            List<String> chunk = orderIds.subList(start, end);
            List<Object> args = new ArrayList<>(1 + chunk.size());
            args.add(RedisKey.CONSUMED_TOKEN_TTL_SECONDS);
            args.addAll(chunk);
            luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_COMPLETE_BATCH,
                    batchReservationKeys(activityId, chunk), args.toArray());
        }
    }

    private List<String> batchReservationKeys(Long activityId, List<String> orderIds) {
        List<String> keys = new ArrayList<>(1 + orderIds.size());
        keys.add(RedisKey.seckillReservationsDue(activityId));
        for (String orderId : orderIds) {
            keys.add(RedisKey.seckillReservation(activityId, orderId));
        }
        keys.add(RedisKey.seckillReservationRecoveryLeases(activityId));
        return keys;
    }

    public boolean confirmClaimOrRelease(Long activityId, String orderId) {
        return resolve(activityId, orderId, 0)[0] == 2;
    }

    public Set<String> dueOrderIds(Long activityId, int limit) {
        return new LinkedHashSet<>(luaExecutor.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_DUE,
                List.of(RedisKey.seckillReservationsDue(activityId)), limit));
    }

    public RecoveryBatch claimDueBatch(Long activityId, int limit) {
        if (limit < 1 || limit > RECOVERY_BATCH_SIZE) {
            throw new IllegalArgumentException("Invalid recovery batch size");
        }
        List<String> result = luaExecutor.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_DUE_BATCH,
                List.of(RedisKey.seckillReservationsDue(activityId), RedisKey.seckillReservationRecoveryLeases(activityId)),
                limit, PROCESSING_RETRY_MILLIS);
        if (result.isEmpty()) {
            throw new IllegalStateException("Missing reservation lease deadline");
        }
        return new RecoveryBatch(activityId, Long.parseLong(result.get(0)), result.subList(1, result.size()));
    }

    public RecoveryResult resolveBatch(RecoveryBatch batch) {
        List<ReleasedReservation> released = new ArrayList<>();
        List<SeckillOrderMessage> resumed = new ArrayList<>();
        List<QuarantinedReservation> quarantined = new ArrayList<>();
        if (batch.orderIds().isEmpty()) {
            return new RecoveryResult(released, resumed, quarantined);
        }
        long activityId = batch.activityId();
        String first = batch.orderIds().get(0);
        List<String> keys = recoveryKeys(activityId, first);
        List<Object> args = new ArrayList<>(List.of(first, RedisKey.SECKILL_STOCK_BUCKETS, PROCESSING_RETRY_MILLIS,
                MAX_RECOVERY_ATTEMPTS, batch.deadlineMillis()));
        for (String orderId : batch.orderIds().subList(1, batch.orderIds().size())) {
            keys.add(RedisKey.seckillReservation(activityId, orderId));
            args.add(orderId);
        }
        List<String> result = luaExecutor.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_RESOLVE, keys, args.toArray());
        if (result.size() != batch.orderIds().size() * 4) {
            throw new IllegalStateException("Unexpected reservation recovery result size");
        }
        for (int index = 0; index < batch.orderIds().size(); index++) {
            int offset = index * 4;
            String orderId = batch.orderIds().get(index);
            int code = Integer.parseInt(result.get(offset));
            String value = result.get(offset + 1);
            String detail = result.get(offset + 2);
            switch (code) {
                case 1, 2 -> { }
                case 3 -> resume(batch, orderId, Integer.parseInt(value), Long.parseLong(detail), result.get(offset + 3))
                        .ifPresentOrElse(resumed::add, () -> quarantineInvalidMessage(batch, orderId, quarantined));
                case 4, 5 -> released.add(new ReleasedReservation(activityId, orderId, Long.parseLong(value), releaseReason(code)));
                case 6 -> quarantined.add(new QuarantinedReservation(orderId, detail));
                default -> throw new IllegalStateException("Unexpected reservation recovery status " + code);
            }
        }
        return new RecoveryResult(released, resumed, quarantined);
    }

    private Optional<SeckillOrderMessage> resume(RecoveryBatch batch, String orderId, int bucket, long userId, String payload) {
        try {
            SeckillOrderMessage message = readMessage(payload);
            if (message != null && orderId.equals(message.getOrderId()) && Objects.equals(userId, message.getUserId())
                    && Objects.equals(batch.activityId(), message.getActivityId()) && !Boolean.TRUE.equals(message.getDurableAdmission())) {
                message.setStockBucket(bucket);
                message.setReservationTracked(true);
                return Optional.of(message);
            }
        } catch (JsonProcessingException e) {
            log.debug("Invalid reservation message activityId={} orderId={}", batch.activityId(), orderId);
        }
        return Optional.empty();
    }

    private void quarantineInvalidMessage(RecoveryBatch batch, String orderId, List<QuarantinedReservation> quarantined) {
        String reason = "INVALID_MESSAGE";
        try {
            if (quarantineReservation(batch.activityId(), orderId, reason, batch.deadlineMillis())) {
                quarantined.add(new QuarantinedReservation(orderId, reason));
            }
        } catch (RuntimeException e) {
            log.warn("Seckill reservation quarantine failed activityId={} orderId={}", batch.activityId(), orderId, e);
        }
    }

    public boolean quarantineReservation(Long activityId, String orderId, String reason) {
        return quarantineReservation(activityId, orderId, reason, 0);
    }

    private boolean quarantineReservation(Long activityId, String orderId, String reason, long deadlineMillis) {
        List<String> keys = List.of(RedisKey.seckillReservation(activityId, orderId), RedisKey.seckillReservationsDue(activityId),
                RedisKey.seckillReservationRecoveryLeases(activityId), RedisKey.seckillReservationsQuarantine(activityId));
        return luaExecutor.parse(luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_QUARANTINE, keys,
                orderId, reason, deadlineMillis))[0] == 6;
    }

    public void markArchivedBatch(Long activityId, List<ReleasedReservation> receipts) {
        if (receipts.size() > RECOVERY_BATCH_SIZE || receipts.stream().anyMatch(receipt -> receipt.activityId() != activityId)) {
            throw new IllegalArgumentException("Invalid reservation archive batch");
        }
        if (receipts.isEmpty()) {
            return;
        }
        List<String> keys = new ArrayList<>(List.of(RedisKey.seckillReservationsDue(activityId),
                RedisKey.seckillReservationRecoveryLeases(activityId)));
        List<Object> args = new ArrayList<>(receipts.size() * 2);
        for (ReleasedReservation receipt : receipts) {
            keys.add(RedisKey.seckillReservation(activityId, receipt.orderId()));
            args.add(receipt.orderId());
            args.add(receipt.reason().name());
        }
        luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RECEIPT_ARCHIVED_BATCH, keys, args.toArray());
    }

    public Optional<SeckillOrderMessage> recover(Long activityId, String orderId, Consumer<ReleasedReservation> archive) {
        long[] result = resolve(activityId, orderId, PROCESSING_RETRY_MILLIS);
        if (result[0] == 4 || result[0] == 5) {
            ReleaseReason reason = releaseReason(result[0]);
            archive.accept(new ReleasedReservation(activityId, orderId, result[1], reason));
            luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RECEIPT_ARCHIVED,
                    reservationKeys(activityId, orderId), orderId, reason.name());
        }
        if (result[0] != 3) {
            return Optional.empty();
        }
        String payload = redis.<String, String>opsForHash()
                .get(RedisKey.seckillReservation(activityId, orderId), "message");
        if (payload == null) {
            quarantineReservation(activityId, orderId, "MISSING_MESSAGE");
            return Optional.empty();
        }
        try {
            SeckillOrderMessage message = readMessage(payload);
            if (message == null) {
                quarantineReservation(activityId, orderId, "INVALID_MESSAGE");
                return Optional.empty();
            }
            message.setStockBucket((int) result[1]);
            return Optional.of(message);
        } catch (JsonProcessingException e) {
            quarantineReservation(activityId, orderId, "INVALID_MESSAGE");
            return Optional.empty();
        }
    }

    private static ReleaseReason releaseReason(long code) {
        return code == 4 ? ReleaseReason.RESERVATION_EXPIRED : ReleaseReason.DISPATCH_UNCONFIRMED;
    }

    private SeckillOrderMessage readMessage(String payload) throws JsonProcessingException {
        return objectMapper.readerFor(SeckillOrderMessage.class)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .readValue(payload);
    }

    private long[] resolve(Long activityId, String orderId, long retryDelayMillis) {
        return luaExecutor.parse(luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_RESOLVE,
                recoveryKeys(activityId, orderId), orderId, RedisKey.SECKILL_STOCK_BUCKETS, retryDelayMillis, MAX_RECOVERY_ATTEMPTS));
    }

    private List<String> recoveryKeys(Long activityId, String orderId) {
        List<String> keys = stockKeys(activityId);
        keys.add(RedisKey.seckillUsers(activityId));
        keys.add(RedisKey.seckillReservationOwners(activityId));
        keys.add(RedisKey.seckillReservation(activityId, orderId));
        keys.add(RedisKey.seckillReservationsDue(activityId));
        keys.add(RedisKey.seckillReservationsQuarantine(activityId));
        keys.add(RedisKey.seckillReservationRecoveryLeases(activityId));
        return keys;
    }

    private List<String> stockKeys(Long activityId) {
        List<String> keys = new ArrayList<>(RedisKey.SECKILL_STOCK_BUCKETS + 5);
        for (int bucket = 0; bucket < RedisKey.SECKILL_STOCK_BUCKETS; bucket++) {
            keys.add(RedisKey.seckillStockBucket(activityId, bucket));
        }
        return keys;
    }

    private List<String> reservationKeys(Long activityId, String orderId) {
        return List.of(RedisKey.seckillReservation(activityId, orderId), RedisKey.seckillReservationsDue(activityId),
                RedisKey.seckillReservationRecoveryLeases(activityId));
    }
}
