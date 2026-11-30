package com.mall.coupon.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.util.LuaScriptExecutor;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

@Component
@RequiredArgsConstructor
public class CouponClaimReservations {

    private static final long CLAIM_TIMEOUT_MS = Duration.ofSeconds(RedisKey.TOKEN_TTL_SECONDS).toMillis();
    private static final long RETRY_MS = Duration.ofSeconds(30).toMillis();

    private final LuaScriptExecutor scripts;
    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;

    public long reserve(CouponClaimMessage message, int limit) {
        long template = message.getTemplateId();
        long id = message.getId();
        List<String> keys = List.of(RedisKey.couponStock(template), RedisKey.couponClaimHash(template),
                RedisKey.couponStatus(template), RedisKey.couponClaimToken(template, id),
                RedisKey.couponClaimPayloads(template), RedisKey.couponClaimsDue(template),
                RedisKey.couponClaimRevision(template));
        try {
            return scripts.parse(scripts.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM, keys,
                    message.getUserId(), limit, id, objectMapper.writeValueAsString(message), CLAIM_TIMEOUT_MS))[0];
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("无法保存领取凭据", e);
        }
    }

    public boolean beginDispatch(CouponClaimMessage message) {
        return transition(message, "dispatch") == 1;
    }

    public boolean claim(CouponClaimMessage message) {
        return transition(message, "claim") == 1;
    }

    public boolean releaseOrConfirmClaim(CouponClaimMessage message) {
        return transition(message, "release") == 2;
    }

    public void complete(CouponClaimMessage message) {
        transition(message, "complete");
    }

    public Set<String> due(long templateId, int limit) {
        Set<String> ids = redis.opsForZSet().rangeByScore(RedisKey.couponClaimsDue(templateId),
                0, Instant.now().toEpochMilli(), 0, limit);
        return ids == null ? Set.of() : ids;
    }

    public Optional<CouponClaimMessage> recover(long templateId, String id) {
        String payload = redis.<String, String>opsForHash().get(RedisKey.couponClaimPayloads(templateId), id);
        if (payload == null) {
            return Optional.empty();
        }
        try {
            CouponClaimMessage message = objectMapper.readValue(payload, CouponClaimMessage.class);
            if (!Long.valueOf(templateId).equals(message.getTemplateId()) || !id.equals(String.valueOf(message.getId()))) {
                throw new IllegalStateException("领取凭据与索引不一致");
            }
            return transition(message, "recover") == 3 ? Optional.of(message) : Optional.empty();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("无法读取领取凭据 id=" + id, e);
        }
    }

    private long transition(CouponClaimMessage message, String operation) {
        long template = message.getTemplateId();
        long id = message.getId();
        List<String> keys = List.of(RedisKey.couponClaimToken(template, id), RedisKey.couponClaimPayloads(template),
                RedisKey.couponClaimsDue(template), RedisKey.couponStock(template), RedisKey.couponClaimHash(template),
                RedisKey.couponRollbackGuard(template, id));
        return scripts.parse(scripts.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE, keys,
                operation, id, message.getUserId(), RETRY_MS, RedisKey.CONSUMED_TOKEN_TTL_SECONDS,
                RedisKey.ROLLBACK_GUARD_TTL_SECONDS))[0];
    }
}
