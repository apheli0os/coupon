package com.mall.coupon.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.util.LuaScriptExecutor;
import lombok.RequiredArgsConstructor;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Component
@RequiredArgsConstructor
public class CouponClaimReservations {

    private static final long CLAIM_TIMEOUT_MS = Duration.ofSeconds(RedisKey.TOKEN_TTL_SECONDS).toMillis();
    private static final long RETRY_MS = Duration.ofSeconds(30).toMillis();
    private static final int TRANSITION_BATCH_SIZE = 64;
    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> DUE_CLAIMS = dueScript();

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

    public List<CouponClaimMessage> claimBatch(List<CouponClaimMessage> messages) {
        return transitionBatch(messages, "claimBatch", RETRY_MS);
    }

    public Map<Long, CouponClaimMessage> snapshots(long template, List<Long> ids) {
        if (ids.isEmpty()) {
            return Map.of();
        }
        var result = new HashMap<Long, CouponClaimMessage>();
        var values = redis.<String, String>opsForHash().multiGet(RedisKey.couponClaimPayloads(template),
                ids.stream().map(String::valueOf).toList());
        if (values == null || values.size() != ids.size()) {
            throw new IllegalStateException("Incomplete coupon reservation read");
        }
        for (int i = 0; i < ids.size(); i++) {
            if (values.get(i) == null) {
                continue;
            }
            try {
                result.put(ids.get(i), objectMapper.readValue(values.get(i), CouponClaimMessage.class));
            } catch (JsonProcessingException error) {
                throw new DataIntegrityViolationException("Invalid coupon reservation", error);
            }
        }
        return result;
    }

    public void completeBatch(List<CouponClaimMessage> messages) {
        transitionBatch(messages, "completeBatch", RedisKey.CONSUMED_TOKEN_TTL_SECONDS);
    }

    private List<CouponClaimMessage> transitionBatch(List<CouponClaimMessage> messages, String operation, long ttl) {
        if (messages.isEmpty()) {
            return List.of();
        }
        long template = messages.get(0).getTemplateId();
        if (messages.stream().anyMatch(message -> message.getTemplateId() != template || message.getId() == null)) {
            throw new IllegalArgumentException("A claim batch must use one template and non-null coupon IDs");
        }
        var changed = new ArrayList<CouponClaimMessage>();
        for (int start = 0; start < messages.size(); start += TRANSITION_BATCH_SIZE) {
            var page = messages.subList(start, Math.min(start + TRANSITION_BATCH_SIZE, messages.size()));
            var keys = new ArrayList<String>(page.size() + 2);
            keys.add(RedisKey.couponClaimPayloads(template));
            keys.add(RedisKey.couponClaimsDue(template));
            var args = new ArrayList<Object>(page.size() + 2);
            args.add(operation);
            args.add(ttl);
            for (var message : page) {
                keys.add(RedisKey.couponClaimToken(template, message.getId()));
                args.add(message.getId());
            }
            var result = scripts.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE, keys, args.toArray());
            if (result.size() != page.size()) {
                throw new IllegalStateException("Missing claim batch results");
            }
            for (int i = 0; i < page.size(); i++) {
                if (result.get(i) == 1L) {
                    changed.add(page.get(i));
                }
            }
        }
        return changed;
    }

    @SuppressWarnings("rawtypes")
    private static DefaultRedisScript<List> dueScript() {
        var script = new DefaultRedisScript<List>();
        script.setLocation(new ClassPathResource("lua/coupon_claim_due.lua"));
        script.setResultType(List.class);
        return script;
    }

    public List<String> due(long templateId, int limit) {
        List<?> ids = redis.execute(DUE_CLAIMS, List.of(RedisKey.couponClaimsDue(templateId)), String.valueOf(limit));
        return ids == null ? List.of() : ids.stream().map(String.class::cast).toList();
    }

    public boolean deferIfDue(long templateId, String id) {
        return scripts.parse(scripts.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RETRY,
                List.of(RedisKey.couponClaimsDue(templateId)), id, RETRY_MS))[0] == 1;
    }

    public int restoreMissingDeadlines(long templateId, int pageSize) {
        var result = scripts.parse(scripts.execute("lua/coupon_claim_reindex.lua",
                List.of(RedisKey.couponClaimPayloads(templateId), RedisKey.couponClaimsDue(templateId),
                        RedisKey.couponClaimsCursor(templateId)), pageSize, RETRY_MS, CLAIM_TIMEOUT_MS));
        if (result[0] < 0) {
            throw new IllegalStateException("Unable to restore coupon deadlines");
        }
        return Math.toIntExact(result[0]);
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
