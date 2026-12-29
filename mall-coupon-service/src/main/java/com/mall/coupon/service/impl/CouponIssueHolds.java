package com.mall.coupon.service.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

@Component
@RequiredArgsConstructor
public class CouponIssueHolds {
    private static final String SCRIPT_HOLD = "lua/coupon_issue_hold.lua";
    private static final String SCRIPT_HOLD_BATCH = "lua/coupon_issue_hold_batch.lua";
    private static final Pattern HOLD = Pattern.compile("ISSUE:([0-9]{1,19}):([a-f0-9]{64})");
    private static final char[] HEX = "0123456789abcdef".toCharArray();
    private static final ThreadLocal<MessageDigest> SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException(failure);
        }
    });
    private static final ThreadLocal<char[]> HEX_BUFFER = ThreadLocal.withInitial(() -> new char[64]);
    private static final ThreadLocal<StringBuilder> KEY_BUFFER = ThreadLocal.withInitial(() -> new StringBuilder(128));
    private static final Cache<Long, TemplateKeys> TEMPLATE_KEYS = Caffeine.newBuilder().maximumSize(1024).build();

    private record TemplateKeys(String stock, String claims, String status, String payloads,
                                String due, String revision, String requests,
                                String tokenPrefix, String ticketPrefix) {
        private static TemplateKeys create(long template) {
            String base = "coupon:{" + template + "}:";
            return new TemplateKeys(
                    base + "stock",
                    base + "claims",
                    base + "status",
                    base + "claim:payloads",
                    base + "claim:due",
                    base + "claim:revision",
                    base + "claim:requests",
                    base + "token:",
                    base + "claim:ticket:");
        }

        private void appendTo(List<String> keys) {
            keys.add(stock);
            keys.add(claims);
            keys.add(status);
            keys.add(payloads);
            keys.add(due);
            keys.add(revision);
            keys.add(requests);
        }

        private String token(long claimId) {
            StringBuilder sb = KEY_BUFFER.get();
            sb.setLength(0);
            sb.append(tokenPrefix).append(claimId);
            return sb.toString();
        }

        private String ticket(long userId, String digest) {
            StringBuilder sb = KEY_BUFFER.get();
            sb.setLength(0);
            sb.append(ticketPrefix).append(userId).append(':').append(digest);
            return sb.toString();
        }
    }

    private static TemplateKeys templateKeys(long template) {
        return TEMPLATE_KEYS.get(template, TemplateKeys::create);
    }
    private final StringRedisTemplate redis;
    private final LuaScriptExecutor scripts;
    private final CouponIssueMapper issues;
    private final CouponTemplateMapper templates;
    private final CouponIssueTransactions transactions;
    private final UserCouponCacheService cache;
    private volatile CouponTemplateBuckets templateBuckets;

    @Autowired(required = false)
    void attachTemplateBuckets(CouponTemplateBuckets buckets) {
        templateBuckets = buckets;
    }

    static final class BatchRefusal extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final CouponIssue issue;

        BatchRefusal(CouponIssue issue, BizException cause) {
            super(cause);
            this.issue = issue;
        }

        CouponIssue issue() {
            return issue;
        }

        BizException refusal() {
            return (BizException) getCause();
        }
    }

    void reserve(CouponIssue issue, int limit, long available) {
        String key = digest(issue);
        var keys = keys(issue.templateId(), issue.claimId(), issue.userId(), key);
        var reply = transition(keys, "reserve", issue.claimId(), issue.userId(), key, limit, available);
        long response = reply[0];
        if (response == -6) {
            long previous = reply[1];
            verifyOrphanTakeover(issue, previous);
            response = transition(keys, "reserve", issue.claimId(), issue.userId(), key, limit, available, previous)[0];
        }
        if (response != 0) {
            throw mapRejection(response);
        }
    }

    void reserveBatch(List<CouponIssue> batch, int limit, long initialAvailable) {
        if (batch.isEmpty()) {
            return;
        }
        if (batch.size() == 1) {
            reserve(batch.get(0), limit, initialAvailable);
            return;
        }
        long template = batch.get(0).templateId();
        var cached = templateKeys(template);
        var digests = new String[batch.size()];
        var keys = new ArrayList<String>(7 + batch.size() * 2);
        cached.appendTo(keys);
        for (int i = 0; i < batch.size(); i++) {
            var issue = batch.get(i);
            if (issue.templateId() != template) {
                throw new IllegalArgumentException("Batch hold reservation requires one template");
            }
            String key = digest(issue);
            digests[i] = key;
            keys.add(cached.token(issue.claimId()));
            keys.add(cached.ticket(issue.userId(), key));
        }
        var expected = new String[batch.size()];
        Arrays.fill(expected, "");
        var retried = new boolean[batch.size()];
        for (int attempt = 0; attempt <= batch.size(); attempt++) {
            var args = new Object[4 + batch.size() * 4];
            args[0] = "reserve";
            args[1] = batch.size();
            args[2] = limit;
            args[3] = initialAvailable;
            for (int i = 0; i < batch.size(); i++) {
                var issue = batch.get(i);
                int base = 4 + i * 4;
                args[base] = issue.claimId();
                args[base + 1] = issue.userId();
                args[base + 2] = digests[i];
                args[base + 3] = expected[i];
            }
            var reply = scripts.execute(SCRIPT_HOLD_BATCH, keys, args);
            long response = reply.size() >= 3 ? reply.get(0) : -99L;
            if (response == 0) {
                return;
            }
            int index = reply.size() >= 2 ? (int) (reply.get(1) - 1L) : -1;
            if (response == -6) {
                if (index < 0 || index >= batch.size() || retried[index]) {
                    throw new BizException(ResultCode.SYSTEM_ERROR);
                }
                long previous = reply.get(2);
                verifyOrphanTakeover(batch.get(index), previous);
                retried[index] = true;
                expected[index] = Long.toString(previous);
                continue;
            }
            BizException failure = mapRejection(response);
            if (response == -1 || response == -2 || response == -3) {
                CouponIssue offending = index >= 0 && index < batch.size() ? batch.get(index) : batch.get(0);
                throw new BatchRefusal(offending, failure);
            }
            throw failure;
        }
        throw new BizException(ResultCode.SYSTEM_ERROR);
    }

    private void verifyOrphanTakeover(CouponIssue issue, long previous) {
        if (previous <= 0 || previous == issue.claimId() || !TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new DataIntegrityViolationException("Unverified previous coupon hold");
        }
        CouponTemplateBuckets buckets = templateBuckets;
        boolean authorized;
        if (buckets != null && buckets.enabled()) {
            authorized = buckets.lockBucket(issue.templateId(), buckets.bucketOf(issue.userId())) != null
                    && templates.findReadOnly(issue.templateId()) != null;
        } else {
            authorized = templates.findForPublish(issue.templateId()) != null;
        }
        if (!authorized || issues.find(previous) != null) {
            throw new DataIntegrityViolationException("Unverified previous coupon hold");
        }
    }

    private static BizException mapRejection(long response) {
        return new BizException(switch ((int) response) {
            case -1 -> ResultCode.COUPON_NOT_STARTED;
            case -2 -> ResultCode.COUPON_LIMIT_EXCEEDED;
            case -3 -> ResultCode.COUPON_SOLD_OUT;
            default -> ResultCode.SYSTEM_ERROR;
        });
    }

    void finish(CouponIssue issue) {
        resolve("complete", issue.templateId(), issue.claimId(), issue.userId(), digest(issue));
    }

    void finishBatch(long template, List<CouponIssue> batch) {
        if (batch.isEmpty()) {
            return;
        }
        if (batch.size() == 1) {
            finish(batch.get(0));
            return;
        }
        var cached = templateKeys(template);
        var keys = new ArrayList<String>(7 + batch.size() * 2);
        cached.appendTo(keys);
        var args = new Object[2 + batch.size() * 3];
        args[0] = "complete";
        args[1] = batch.size();
        for (int i = 0; i < batch.size(); i++) {
            var issue = batch.get(i);
            String key = digest(issue);
            keys.add(cached.token(issue.claimId()));
            keys.add(cached.ticket(issue.userId(), key));
            int base = 2 + i * 3;
            args[base] = issue.claimId();
            args[base + 1] = issue.userId();
            args[base + 2] = key;
        }
        var reply = scripts.execute(SCRIPT_HOLD_BATCH, keys, args);
        long code = reply.isEmpty() ? -99L : reply.get(0);
        if (code != 0 && code != 1) {
            throw new DataIntegrityViolationException("Unverified coupon hold");
        }
    }

    public boolean recover(long template, String id) {
        String marker = redis.<String, String>opsForHash().get(RedisKey.couponClaimPayloads(template), id);
        if (marker == null) {
            marker = redis.<String, String>opsForHash().get(RedisKey.couponClaimRequests(template), id);
            if (marker == null) {
                return recoverMissingMarker(template, id);
            }
        }
        if (!marker.startsWith("ISSUE:")) {
            return false;
        }
        var match = HOLD.matcher(marker);
        if (!match.matches()) {
            throw new DataIntegrityViolationException("Malformed coupon hold");
        }
        long claim = Long.parseLong(id);
        long user = Long.parseLong(match.group(1));
        return transactions.commit(() -> {
            if (templates.findForPublish(template) == null) {
                throw new DataIntegrityViolationException("Missing template for coupon hold");
            }
            CouponTemplateBuckets buckets = templateBuckets;
            if (buckets != null && buckets.enabled()) {
                buckets.lockBucket(template, buckets.bucketOf(user));
            }
            var entry = issues.find(claim);
            if (entry == null) {
                resolve("abort", template, claim, user, match.group(2));
            } else if (entry.userId() != user || entry.templateId() != template || entry.requestKey() == null
                    || !digest(entry).equals(match.group(2))) {
                throw new DataIntegrityViolationException("Coupon hold owner conflict");
            } else if (entry.delivered()) {
                cache.evictIssuedWallet(entry.userId());
                finish(entry);
            } else {
                scripts.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RETRY,
                        List.of(RedisKey.couponClaimsDue(template)), id, 30_000);
            }
            return true;
        });
    }

    private boolean recoverMissingMarker(long template, String rawId) {
        long id;
        try {
            id = Long.parseLong(rawId);
        } catch (NumberFormatException malformed) {
            return false;
        }
        var current = issues.find(id);
        if (current == null || current.templateId() != template || current.requestKey() == null || !current.delivered()) {
            return false;
        }
        cache.evictIssuedWallet(current.userId());
        finish(current);
        return true;
    }

    private void resolve(String action, long template, long claim, long user, String key) {
        long code = transition(keys(template, claim, user, key), action, claim, user, key, 0, 0)[0];
        if (code != 0 && code != 1) {
            throw new DataIntegrityViolationException("Unverified coupon hold");
        }
    }

    private static List<String> keys(long template, long claim, long user, String key) {
        var cached = templateKeys(template);
        return List.of(cached.stock, cached.claims, cached.status, cached.payloads,
                cached.due, cached.revision, cached.requests, cached.token(claim), cached.ticket(user, key));
    }

    private long[] transition(List<String> keys, Object... args) {
        return scripts.parse(scripts.execute(SCRIPT_HOLD, keys, args));
    }

    private static String digest(CouponIssue issue) {
        MessageDigest sha = SHA256.get();
        sha.reset();
        byte[] hash = sha.digest(issue.requestKey().getBytes(StandardCharsets.US_ASCII));
        char[] chars = HEX_BUFFER.get();
        for (int i = 0; i < hash.length; i++) {
            int value = hash[i] & 0xff;
            chars[i * 2] = HEX[value >>> 4];
            chars[i * 2 + 1] = HEX[value & 0x0f];
        }
        return new String(chars);
    }
}
