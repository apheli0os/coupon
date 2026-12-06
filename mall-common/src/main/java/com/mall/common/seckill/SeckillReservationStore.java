package com.mall.common.seckill;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.util.LuaScriptExecutor;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

@Component
@RequiredArgsConstructor
public class SeckillReservationStore {

    public enum Claim { FIRST, RESUMED, REJECTED }

    public record ReleasedReservation(long activityId, String orderId, long userId, ReleaseReason reason) { }

    public record RequestReceipt(String orderId, String activityStatus) { }

    private static final long PENDING_MILLIS = Duration.ofSeconds(RedisKey.TOKEN_TTL_SECONDS).toMillis();
    private static final long PROCESSING_RETRY_MILLIS = Duration.ofSeconds(30).toMillis();
    private static final int RESERVATION_BATCH_SIZE = 256;

    private final LuaScriptExecutor luaExecutor;
    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;

    public long[] reserve(SeckillOrderMessage message) {
        return reserve(message, null, Duration.ZERO);
    }

    public String findRequestReceipt(Long activityId, long userId, String requestId) {
        return redis.opsForValue().get(RedisKey.seckillRequestReceipt(activityId, userId, requestId));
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
        return luaExecutor.parse(luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL, keys,
                message.getUserId(), RedisKey.bucketOf(message.getUserId()), RedisKey.SECKILL_STOCK_BUCKETS,
                orderId, PENDING_MILLIS, payload, receiptTtl.toMillis()));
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
        return keys;
    }

    public boolean confirmClaimOrRelease(Long activityId, String orderId) {
        return resolve(activityId, orderId, 0)[0] == 2;
    }

    public Set<String> dueOrderIds(Long activityId, int limit) {
        Set<String> due = redis.opsForZSet().rangeByScore(
                RedisKey.seckillReservationsDue(activityId), 0, Instant.now().toEpochMilli(), 0, limit);
        return due == null ? Set.of() : due;
    }

    public Optional<SeckillOrderMessage> recover(Long activityId, String orderId, Consumer<ReleasedReservation> archive) {
        long[] result = resolve(activityId, orderId, PROCESSING_RETRY_MILLIS);
        if (result[0] == 4 || result[0] == 5) {
            ReleaseReason reason = result[0] == 4 ? ReleaseReason.RESERVATION_EXPIRED : ReleaseReason.DISPATCH_UNCONFIRMED;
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
            return Optional.empty();
        }
        try {
            SeckillOrderMessage message = objectMapper.readValue(payload, SeckillOrderMessage.class);
            message.setStockBucket((int) result[1]);
            return Optional.of(message);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("无法反序列化秒杀预占消息 orderId=" + orderId, e);
        }
    }

    private long[] resolve(Long activityId, String orderId, long retryDelayMillis) {
        List<String> keys = stockKeys(activityId);
        keys.add(RedisKey.seckillUsers(activityId));
        keys.add(RedisKey.seckillReservationOwners(activityId));
        keys.addAll(reservationKeys(activityId, orderId));
        return luaExecutor.parse(luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_RESOLVE,
                keys, orderId, RedisKey.SECKILL_STOCK_BUCKETS, retryDelayMillis));
    }

    private List<String> stockKeys(Long activityId) {
        List<String> keys = new ArrayList<>(RedisKey.SECKILL_STOCK_BUCKETS + 5);
        for (int bucket = 0; bucket < RedisKey.SECKILL_STOCK_BUCKETS; bucket++) {
            keys.add(RedisKey.seckillStockBucket(activityId, bucket));
        }
        return keys;
    }

    private List<String> reservationKeys(Long activityId, String orderId) {
        return List.of(RedisKey.seckillReservation(activityId, orderId), RedisKey.seckillReservationsDue(activityId));
    }
}
