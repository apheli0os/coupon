package com.mall.coupon.job;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.impl.CouponClaimCountPages;
import com.mall.coupon.service.impl.RedisCouponWallet;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

@Slf4j
@Component
public class CouponStockReconcileJob {

    private static final Duration PENDING_TTL = Duration.ofMinutes(15);
    private static final String MISSING_MARKER = "__MISSING__";
    private static final int SCAN_BATCH_SIZE = 256;
    private static final Pattern CLAIM_TOKEN = Pattern.compile("coupon:\\{([0-9]+)\\}:token:.*");

    private final CouponTemplateMapper templateMapper;
    private final UserCouponMapper userCouponMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final RedissonClient redissonClient;
    private final LuaScriptExecutor luaExecutor;
    private final BusinessMetrics businessMetrics;
    private final CouponIssueMapper issuance;
    private final long maxAutoFixDiff;
    private final CouponClaimCountPages claimCounts;
    private RedisCouponWallet redisWallet;

    @Autowired(required = false)
    void configureRedisWallet(RedisCouponWallet wallet) {
        redisWallet = wallet;
    }

    public CouponStockReconcileJob(
            CouponTemplateMapper templateMapper,
            UserCouponMapper userCouponMapper,
            StringRedisTemplate stringRedisTemplate,
            RedissonClient redissonClient,
            LuaScriptExecutor luaExecutor,
            BusinessMetrics businessMetrics,
            CouponIssueMapper issuance,
            long maxAutoFixDiff) {
        this(templateMapper, userCouponMapper, stringRedisTemplate, redissonClient, luaExecutor, businessMetrics,
                issuance, maxAutoFixDiff, new CouponClaimCountPages(userCouponMapper));
    }

    @Autowired
    public CouponStockReconcileJob(
            CouponTemplateMapper templateMapper,
            UserCouponMapper userCouponMapper,
            StringRedisTemplate stringRedisTemplate,
            RedissonClient redissonClient,
            LuaScriptExecutor luaExecutor,
            BusinessMetrics businessMetrics,
            CouponIssueMapper issuance,
            @Value("${mall.coupon.reconcile-max-autofix-diff:50}") long maxAutoFixDiff,
            CouponClaimCountPages claimCounts) {
        this.claimCounts = claimCounts;
        this.templateMapper = templateMapper;
        this.userCouponMapper = userCouponMapper;
        this.stringRedisTemplate = stringRedisTemplate;
        this.redissonClient = redissonClient;
        this.luaExecutor = luaExecutor;
        this.businessMetrics = businessMetrics;
        this.issuance = issuance;
        this.maxAutoFixDiff = Math.max(0L, maxAutoFixDiff);
    }

    @Scheduled(fixedDelayString = "${mall.coupon.reconcile-scan-ms:300000}", initialDelayString = "${mall.coupon.reconcile-initial-delay-ms:60000}")
    public void reconcileActiveTemplates() {
        RLock lock = redissonClient.getLock(RedisKey.couponReconcileJobLock());
        boolean locked = false;
        try {
            locked = lock.tryLock(0, TimeUnit.SECONDS);
            if (!locked) {
                return;
            }
            LocalDateTime now = LocalDateTime.now();
            List<CouponTemplate> activeTemplates = templateMapper.selectList(
                    new LambdaQueryWrapper<CouponTemplate>()
                            .eq(CouponTemplate::getStatus, CouponEnums.TEMPLATE_ACTIVE));
            if (activeTemplates.isEmpty()) {
                return;
            }
            var busy = unfinishedTemplates();
            for (CouponTemplate template : activeTemplates) {
                try {
                    if (!busy.contains(template.getId())) {
                        reconcileSingle(template, now, true);
                    }
                } catch (Exception e) {
                    log.error("优惠券模板对账异常，跳过本模板 templateId={}", template.getId(), e);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    void reconcileSingle(CouponTemplate template, LocalDateTime now) {
        reconcileSingle(template, now, false);
    }

    private Set<Long> unfinishedTemplates() {
        var busy = new HashSet<Long>();
        var groups = new HashMap<Long, List<String>>();
        int count = 0;
        for (String key : redissonClient.getKeys().getKeysByPattern("coupon:{*}:token:*", SCAN_BATCH_SIZE)) {
            var matcher = CLAIM_TOKEN.matcher(key);
            if (!matcher.matches()) {
                continue;
            }
            Long id = parseObservedStock(matcher.group(1));
            if (id == null) {
                continue;
            }
            if (!busy.contains(id)) {
                groups.computeIfAbsent(id, ignored -> new ArrayList<>()).add(key);
                if (++count == SCAN_BATCH_SIZE) {
                    collectUnfinished(groups, busy);
                    groups.clear();
                    count = 0;
                }
            }
        }
        collectUnfinished(groups, busy);
        return busy;
    }

    private void collectUnfinished(Map<Long, List<String>> groups, Set<Long> busy) {
        groups.forEach((id, keys) -> {
            try {
                if (containsUnfinishedToken(keys)) {
                    busy.add(id);
                }
            } catch (RuntimeException unavailable) {
                busy.add(id);
                log.warn("Coupon token check failed for template {}", id, unavailable);
            }
        });
    }

    private void reconcileSingle(CouponTemplate template, LocalDateTime now, boolean tokensScanned) {
        Long templateId = template.getId();
        if (redisWallet != null && redisWallet.selected(templateId) != null) {
            return;
        }
        RLock templateLock = redissonClient.getLock(RedisKey.couponTemplateLock(templateId));
        boolean locked = false;
        try {
            locked = templateLock.tryLock(0, TimeUnit.SECONDS);
            if (!locked) {
                return;
            }
            CouponTemplate latest = templateMapper.selectById(templateId);
            if (latest == null || !Integer.valueOf(CouponEnums.TEMPLATE_ACTIVE).equals(latest.getStatus())) {
                return;
            }
            String revision = stringRedisTemplate.opsForValue().get(RedisKey.couponClaimRevision(templateId));
            if (tokensScanned ? Boolean.TRUE.equals(stringRedisTemplate.hasKey(RedisKey.couponClaimPayloads(templateId)))
                    : hasInFlightTokens(templateId)) {
                log.debug("优惠券模板存在在途落库凭证，跳过本轮对账 templateId={}", templateId);
                return;
            }
            if (issuance.pending(templateId) > 0 || hasIssuanceIndex(templateId)) {
                return;
            }
            String projection = stringRedisTemplate.opsForValue().get(RedisKey.couponStockTotal(templateId));
            long dbCount = userCouponMapper.countByTemplate(templateId);
            int total = latest.getTotal() == null ? 0 : latest.getTotal();
            long expectedStock = Math.max(0L, total - dbCount);

            String stockKey = RedisKey.couponStock(templateId);
            String currentRaw = stringRedisTemplate.opsForValue().get(stockKey);
            String pendingKey = RedisKey.couponReconcilePending(templateId);
            Long parsedStock = parseObservedStock(currentRaw);
            if (parsedStock == null || parsedStock < 0 || dbCount > total || latest.getReceived() == null
                    || latest.getReceived().longValue() != dbCount) {
                stringRedisTemplate.delete(pendingKey);
                businessMetrics.recordCouponReconcileAlert();
                log.warn("Coupon balance requires verification templateId={} received={} rows={} total={}",
                        templateId, latest.getReceived(), dbCount, total);
                return;
            }
            String observedMarker = currentRaw;
            long currentStock = parsedStock;

            long diff = expectedStock - currentStock;
            Map<String, String> corrections = new HashMap<>();
            boolean repairableClaims = findClaimCorrections(templateId, dbCount, corrections);
            if (diff == 0 && repairableClaims && corrections.isEmpty()
                    && (projection == null || projection.equals(String.valueOf(total)))) {
                stringRedisTemplate.delete(pendingKey);
                return;
            }
            String direction = diff == 0 ? "CLAIMS" : (diff > 0 ? "UNDER" : "OVER");
            String pending = stringRedisTemplate.opsForValue().get(pendingKey);
            if (!direction.equals(pending)) {
                stringRedisTemplate.opsForValue().set(pendingKey, direction, PENDING_TTL);
                log.info("优惠券库存首轮发现偏差，进入防抖观察 templateId={} redisStock={} expectedStock={} dir={}",
                        templateId, currentStock, expectedStock, direction);
                return;
            }

            if (Math.abs(diff) > maxAutoFixDiff || !repairableClaims) {
                stringRedisTemplate.delete(pendingKey);
                businessMetrics.recordCouponReconcileAlert();
                log.error("[RECONCILE-ALERT] 优惠券库存偏差超过自动修复阈值，拒绝覆盖库存 "
                                + "templateId={} redisStock={} expectedStock={} diff={} threshold={}",
                        templateId, currentStock, expectedStock, diff, maxAutoFixDiff);
                return;
            }

            if (hasInFlightTokens(templateId) || issuance.pending(templateId) > 0) {
                log.debug("优惠券模板提交前检测到在途落库凭证，放弃本轮覆盖 templateId={}", templateId);
                return;
            }

            Duration ttl = RedisKey.activityKeyTtl(now, latest.getEndTime());
            long ttlSeconds = Math.max(1L, ttl.toSeconds());
            List<String> argv = new ArrayList<>(List.of(observedMarker, String.valueOf(expectedStock),
                    String.valueOf(ttlSeconds), revision == null ? MISSING_MARKER : revision, String.valueOf(total),
                    projection == null ? MISSING_MARKER : projection));
            corrections.forEach((user, count) -> {
                argv.add(user);
                argv.add(count);
            });
            long[] res = luaExecutor.parse(luaExecutor.execute(
                    LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK,
                    List.of(stockKey, RedisKey.couponClaimHash(templateId), pendingKey,
                            RedisKey.couponClaimPayloads(templateId), RedisKey.couponClaimRevision(templateId),
                            RedisKey.couponStockTotal(templateId), RedisKey.couponClaimsDue(templateId),
                            RedisKey.couponClaimRequests(templateId)),
                    argv.toArray()));
            if (res[0] == 1L) {
                businessMetrics.recordCouponReconcileAutoFix();
                log.warn("[RECONCILE] 修复优惠券 Redis-DB 库存偏差 templateId={} redisStock={} expectedStock={} dbCount={}",
                        templateId, currentStock, expectedStock, dbCount);
            } else {
                log.info("优惠券库存 CAS 跳过（并发领券已改动库存） templateId={} observed={}", templateId, observedMarker);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (locked && templateLock.isHeldByCurrentThread()) {
                templateLock.unlock();
            }
        }
    }

    private Long parseObservedStock(String raw) {
        if (raw == null) {
            return null;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    public long prepareReviewedStock(long templateId) {
        RLock lock = redissonClient.getLock(RedisKey.couponTemplateLock(templateId));
        boolean locked = false;
        try {
            locked = lock.tryLock(3, TimeUnit.SECONDS);
            if (!locked) {
                throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
            }
            if (redisWallet != null && redisWallet.selected(templateId) != null) {
                throw new BizException(ResultCode.PARAM_ERROR, "Redis 裁决活动须保留原名额记录");
            }
            CouponTemplate template = templateMapper.selectById(templateId);
            LocalDateTime now = LocalDateTime.now();
            if (template == null) {
                throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
            }
            if (template.getStatus() == CouponEnums.TEMPLATE_ENDED || !now.isBefore(template.getEndTime())) {
                throw new BizException(ResultCode.COUPON_ENDED);
            }
            String statusKey = RedisKey.couponStatus(templateId);
            String revisionKey = RedisKey.couponClaimRevision(templateId);
            String revision = stringRedisTemplate.opsForValue().get(revisionKey);
            if (!RedisKey.STATUS_RECONCILE.equals(stringRedisTemplate.opsForValue().get(statusKey))
                    || hasInFlightTokens(templateId) || issuance.pending(templateId) > 0) {
                throw new BizException(ResultCode.PARAM_ERROR, "仅能恢复已冻结且无在途领取的模板");
            }
            long persisted = userCouponMapper.countByTemplate(templateId);
            Map<String, String> corrections = new HashMap<>();
            if (persisted != template.getReceived() || persisted > template.getTotal()
                    || !findClaimCorrections(templateId, persisted, corrections) || !corrections.isEmpty()) {
                throw new BizException(ResultCode.PARAM_ERROR, "模板已领数、用户券与 Redis 限领数须先核对一致");
            }
            long stock = template.getTotal() - persisted;
            long ttl = Math.max(1L, RedisKey.activityKeyTtl(now, template.getEndTime()).toSeconds());
            long[] restored = luaExecutor.parse(luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH,
                    List.of(RedisKey.couponStock(templateId), statusKey, RedisKey.couponClaimHash(templateId),
                            RedisKey.couponClaimPayloads(templateId), RedisKey.couponClaimsDue(templateId), revisionKey,
                            RedisKey.couponStockTotal(templateId)),
                    "restore", 0, stock, ttl, revision == null ? MISSING_MARKER : revision, template.getTotal()));
            if (restored[0] != 1) {
                throw new BizException(ResultCode.SYSTEM_ERROR, "核对期间领券状态有变化，请重新检查");
            }
            return stock;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BizException(ResultCode.LOCK_ACQUIRE_FAILED);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private boolean findClaimCorrections(long templateId, long dbCount, Map<String, String> corrections) {
        long total = 0;
        long foundUsers = 0;
        long remaining = maxAutoFixDiff;
        Long after = null;
        String key = RedisKey.couponClaimHash(templateId);
        var hash = stringRedisTemplate.<String, String>opsForHash();
        while (true) {
            var page = claimCounts.read(templateId, after);
            for (int start = 0; start < page.size(); start += SCAN_BATCH_SIZE) {
                List<String> users = page.users(start, Math.min(start + SCAN_BATCH_SIZE, page.size()));
                List<String> counts = hash.multiGet(key, users);
                if (counts == null || counts.size() != users.size()) {
                    return false;
                }
                for (int i = 0; i < users.size(); i++) {
                    long expected = page.count(start + i);
                    String value = counts.get(i);
                    Long current = value == null ? Long.valueOf(0) : parseObservedStock(value);
                    if (current == null || current < 0 || expected > dbCount - total) {
                        return false;
                    }
                    total += expected;
                    if (value != null) {
                        foundUsers++;
                    }
                    if (current != expected) {
                        remaining -= Math.abs(current - expected);
                        if (remaining < 0) {
                            return false;
                        }
                        corrections.put(users.get(i), String.valueOf(expected));
                    }
                }
            }
            after = page.next();
            if (after == null) {
                break;
            }
        }
        if (total != dbCount) {
            return false;
        }
        Long redisUsers = hash.size(key);
        if (redisUsers == null || redisUsers < foundUsers || redisUsers - foundUsers > remaining) {
            return false;
        }
        if (redisUsers == foundUsers) {
            return true;
        }
        try (var cursor = hash.scan(key, ScanOptions.scanOptions().count(SCAN_BATCH_SIZE).build())) {
            Map<Long, Long> batch = new HashMap<>();
            while (cursor.hasNext()) {
                var entry = cursor.next();
                Long user = parseObservedStock(entry.getKey());
                Long count = parseObservedStock(entry.getValue());
                if (user == null || !user.toString().equals(entry.getKey()) || count == null || count < 0) {
                    return false;
                }
                batch.put(user, count);
                if (batch.size() == SCAN_BATCH_SIZE) {
                    remaining = removeUnexpectedUsers(templateId, batch, corrections, remaining);
                    if (remaining < 0) {
                        return false;
                    }
                    batch.clear();
                }
            }
            return batch.isEmpty() || removeUnexpectedUsers(templateId, batch, corrections, remaining) >= 0;
        }
    }

    private long removeUnexpectedUsers(long templateId, Map<Long, Long> batch,
                                       Map<String, String> corrections, long remaining) {
        var existing = new HashSet<>(userCouponMapper.existingClaimUsers(templateId, new ArrayList<>(batch.keySet())));
        for (var entry : batch.entrySet()) {
            if (!existing.contains(entry.getKey()) && corrections.put(entry.getKey().toString(), "0") == null) {
                remaining -= Math.max(1, entry.getValue());
                if (remaining < 0) {
                    break;
                }
            }
        }
        return remaining;
    }

    private boolean hasIssuanceIndex(long templateId) {
        return Boolean.TRUE.equals(stringRedisTemplate.hasKey(RedisKey.couponClaimsDue(templateId)))
                || Boolean.TRUE.equals(stringRedisTemplate.hasKey(RedisKey.couponClaimRequests(templateId)));
    }

    boolean hasInFlightTokens(Long templateId) {
        if (Boolean.TRUE.equals(stringRedisTemplate.hasKey(RedisKey.couponClaimPayloads(templateId)))
                || hasIssuanceIndex(templateId)) {
            return true;
        }
        String pattern = "coupon:{" + templateId + "}:token:*";
        try (Cursor<String> cursor = stringRedisTemplate.scan(
                ScanOptions.scanOptions().match(pattern).count(SCAN_BATCH_SIZE).build())) {
            List<String> keys = new ArrayList<>(SCAN_BATCH_SIZE);
            while (cursor.hasNext()) {
                keys.add(cursor.next());
                if (keys.size() == SCAN_BATCH_SIZE) {
                    if (containsUnfinishedToken(keys)) {
                        return true;
                    }
                    keys.clear();
                }
            }
            return !keys.isEmpty() && containsUnfinishedToken(keys);
        }
    }

    private boolean containsUnfinishedToken(List<String> keys) {
        List<String> states = stringRedisTemplate.opsForValue().multiGet(keys);
        return states == null || states.size() != keys.size()
                || states.stream().anyMatch(state -> state != null && !state.startsWith("CONSUMED:"));
    }
}
