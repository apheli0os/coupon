package com.mall.coupon.cache;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.common.cache.CacheReadMetrics;
import com.mall.common.cache.CacheReadMetrics.Outcome;
import com.mall.common.constants.RedisKey;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.UserCouponMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

@Slf4j
@Component
@RequiredArgsConstructor
public class UserCouponCacheService {

    private static final String EMPTY_SENTINEL = "-1";
    private static final int MAX_INDEXED_COUPONS = 256;
    private static final String DIRECT = "__DIRECT__";
    private static final String MISS_MARKER = "__MISS__";
    private static final String SENTINEL_SCORE = "9999999999999";
    private static final Duration CACHE_TTL = Duration.ofMinutes(30);
    private static final Duration EMPTY_TTL = Duration.ofSeconds(60);
    private static final long EPOCH_TTL_SECONDS = 300L;

    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> READ_ZSET_SCRIPT = new DefaultRedisScript<>(
            "local count = redis.call('ZCARD', KEYS[1]) "
                    + "if count == 0 then "
                    + "local epoch = redis.call('GET', KEYS[2]) "
                    + "if not epoch or #epoch ~= #ARGV[4] then "
                    + "epoch = ARGV[4] redis.call('SET', KEYS[2], epoch, 'EX', ARGV[5]) end "
                    + "return {'" + MISS_MARKER + "', epoch} end "
                    + "if count > " + MAX_INDEXED_COUPONS + " then return {'" + DIRECT + "'} end "
                    + "if count == 1 and redis.call('ZSCORE',KEYS[1],'" + EMPTY_SENTINEL + "') then "
                    + "return {'" + EMPTY_SENTINEL + "'} end "
                    + "redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1]) "
                    + "local items = redis.call('ZRANGE', KEYS[1], 0, " + (MAX_INDEXED_COUPONS - 1) + ") "
                    + "if #items == 0 then "
                    + "redis.call('ZADD', KEYS[1], ARGV[2], '" + EMPTY_SENTINEL + "') "
                    + "redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3])) "
                    + "return {'" + EMPTY_SENTINEL + "'} "
                    + "end "
                    + "return items",
            List.class);

    private static final DefaultRedisScript<Long> EVICT_ZSET_SCRIPT = new DefaultRedisScript<>(
            "redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[1], 'XX') "
                    + "redis.call('DEL', KEYS[1]) "
                    + "return 1",
            Long.class);

    private static final DefaultRedisScript<Long> EVICT_ZSET_BATCH_SCRIPT = new DefaultRedisScript<>(
            "local ttl = ARGV[1] "
                    + "local count = tonumber(ARGV[2]) "
                    + "for i = 1, count do "
                    + "redis.call('SET', KEYS[2 * i], ARGV[2 + i], 'EX', ttl, 'XX') "
                    + "redis.call('DEL', KEYS[2 * i - 1]) "
                    + "end "
                    + "return count",
            Long.class);

    private static final DefaultRedisScript<Long> POPULATE_ZSET_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('GET', KEYS[2]) ~= ARGV[1] or redis.call('EXISTS', KEYS[1]) == 1 then return 0 end "
                    + "for i = 3, #ARGV - 1, 2 do "
                    + "redis.call('ZADD', KEYS[1], ARGV[i + 1], ARGV[i]) "
                    + "end "
                    + "redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2])) "
                    + "return 1",
            Long.class);

    private final StringRedisTemplate stringRedisTemplate;
    private final UserCouponMapper userCouponMapper;
    private final CacheReadMetrics metrics;
    private boolean directWalletReads;
    private boolean omitUnusedIndexEviction;
    private enum ReadPath { DATABASE, CHECK_EMPTY }

    private final Cache<Long, ReadPath> readHints = Caffeine.newBuilder()
            .maximumSize(10_000)
            .expireAfterWrite(Duration.ofSeconds(30))
            .build();

    @Autowired
    void configureRedisWalletReads(Environment environment) {
        directWalletReads = environment.acceptsProfiles(Profiles.of("redis-wallet-trial"));
        omitUnusedIndexEviction = directWalletReads && Boolean.TRUE.equals(
                environment.getProperty("mall.coupon.redis-wallet.omit-unused-index-eviction", Boolean.class, false));
    }

    public List<UserCoupon> listUnusedCoupons(Long userId, LocalDateTime now) {
        if (userId == null) {
            return List.of();
        }
        if (directWalletReads) {
            metrics.wallet(Outcome.DIRECT);
            return loadWallet(userId, now, null);
        }
        ReadPath path = readHints.getIfPresent(userId);
        if (path == ReadPath.DATABASE) {
            metrics.wallet(Outcome.DIRECT);
            var current = loadWallet(userId, now, null);
            if (current.isEmpty()) {
                readHints.asMap().remove(userId, path);
            }
            return current;
        }
        String key = RedisKey.userUnusedCouponZSet(userId);
        String epochKey = RedisKey.userUnusedCouponEpoch(userId);
        List<Long> ids = null;
        String observedEpoch = null;
        try {
            if (path == ReadPath.CHECK_EMPTY) {
                var members = stringRedisTemplate.opsForZSet().range(key, 0, 1);
                if (members != null && members.size() == 1 && members.contains(EMPTY_SENTINEL)) {
                    metrics.wallet(Outcome.REMOTE);
                    metrics.wallet(Outcome.EMPTY);
                    return List.of();
                }
                readHints.asMap().remove(userId, path);
            }
            long nowEpoch = now.atZone(ZoneId.systemDefault()).toEpochSecond();
            List<?> rawMembers = stringRedisTemplate.execute(
                    READ_ZSET_SCRIPT,
                    List.of(key, epochKey),
                    String.valueOf(nowEpoch),
                    SENTINEL_SCORE,
                    String.valueOf(EMPTY_TTL.toSeconds()), newEpoch(), String.valueOf(EPOCH_TTL_SECONDS));
            if (rawMembers == null || rawMembers.isEmpty()) {
                metrics.wallet(Outcome.READ_ERROR);
            } else if (MISS_MARKER.equals(String.valueOf(rawMembers.get(0)))) {
                if (rawMembers.size() == 2 && rawMembers.get(1) instanceof String epoch && !epoch.isBlank()) {
                    observedEpoch = epoch;
                } else {
                    metrics.wallet(Outcome.INVALID);
                }
            } else if (rawMembers.size() > MAX_INDEXED_COUPONS || DIRECT.equals(String.valueOf(rawMembers.get(0)))) {
                metrics.wallet(Outcome.LARGE);
            } else {
                ids = parseCouponIds(rawMembers);
                metrics.wallet(ids == null ? Outcome.INVALID : Outcome.REMOTE);
            }
        } catch (Exception e) {
            metrics.wallet(Outcome.READ_ERROR);
            log.warn("读取用户可用券 ZSet 缓存失败，降级查询 DB userId={}", userId, e);
        }
        if (ids != null && ids.isEmpty()) {
            readHints.asMap().putIfAbsent(userId, ReadPath.CHECK_EMPTY);
            metrics.wallet(Outcome.EMPTY);
            return List.of();
        }
        var coupons = loadWallet(userId, now, ids);
        if (!coupons.isEmpty()) {
            readHints.put(userId, ReadPath.DATABASE);
        }
        if (observedEpoch != null && coupons.size() <= MAX_INDEXED_COUPONS) {
            writeCacheQuietly(key, epochKey, observedEpoch, coupons);
        } else if (observedEpoch != null) {
            metrics.wallet(Outcome.LARGE);
        }
        return coupons;
    }

    public void evictUnusedCoupons(Long userId) {
        if (userId == null) {
            return;
        }
        if (omitUnusedIndexEviction) {
            readHints.invalidate(userId);
            metrics.wallet(Outcome.EVICTION_OMITTED);
            return;
        }
        try {
            evictIndex(userId);
        } catch (Exception e) {
            metrics.wallet(Outcome.EVICTION_ERROR);
            log.warn("清理用户可用券缓存失败 userId={}", userId, e);
        }
    }

    public void evictRefundWallet(long userId) {
        if (!Long.valueOf(1L).equals(evictIndex(userId))) {
            throw new IllegalStateException("Refund wallet cache invalidation unconfirmed");
        }
    }

    public void evictIssuedWallet(long userId) {
        if (!Long.valueOf(1L).equals(evictIndex(userId))) {
            throw new IllegalStateException("Issued coupon wallet invalidation unconfirmed");
        }
    }

    public void evictIssuedWallets(List<Long> userIds) {
        if (userIds == null || userIds.isEmpty()) {
            return;
        }
        if (userIds.size() == 1) {
            evictIssuedWallet(userIds.get(0));
            return;
        }
        for (Long userId : userIds) {
            readHints.invalidate(userId);
        }
        if (!evictIndexBatch(userIds)) {
            for (Long userId : userIds) {
                evictIssuedWallet(userId);
            }
        }
    }

    public void evictUnusedCouponsBatch(List<Long> userIds) {
        if (userIds == null || userIds.isEmpty()) {
            return;
        }
        if (userIds.size() == 1) {
            evictUnusedCoupons(userIds.get(0));
            return;
        }
        var valid = userIds.stream().filter(java.util.Objects::nonNull).distinct().toList();
        if (valid.isEmpty()) {
            return;
        }
        for (Long userId : valid) {
            readHints.invalidate(userId);
        }
        if (omitUnusedIndexEviction) {
            metrics.wallet(Outcome.EVICTION_OMITTED, valid.size());
            return;
        }
        try {
            if (!evictIndexBatch(valid)) {
                for (Long userId : valid) {
                    evictUnusedCoupons(userId);
                }
            }
        } catch (Exception e) {
            metrics.wallet(Outcome.EVICTION_ERROR);
            log.warn("批量清理用户可用券缓存失败 count={}", valid.size(), e);
        }
    }

    private boolean evictIndexBatch(List<Long> userIds) {
        var keys = new ArrayList<String>(userIds.size() * 2);
        var args = new Object[userIds.size() + 2];
        args[0] = String.valueOf(EPOCH_TTL_SECONDS);
        args[1] = String.valueOf(userIds.size());
        for (int index = 0; index < userIds.size(); index++) {
            long userId = userIds.get(index);
            keys.add(RedisKey.userUnusedCouponZSet(userId));
            keys.add(RedisKey.userUnusedCouponEpoch(userId));
            args[index + 2] = newEpoch();
        }
        try {
            Long applied = stringRedisTemplate.execute(EVICT_ZSET_BATCH_SCRIPT, keys, args);
            if (!Long.valueOf(userIds.size()).equals(applied)) {
                throw new IllegalStateException("Issued coupon wallet invalidation unconfirmed");
            }
            return true;
        } catch (RuntimeException failure) {
            if (isCrossSlot(failure)) {
                return false;
            }
            throw failure;
        }
    }

    private static boolean isCrossSlot(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            String message = current.getMessage();
            if (message != null && message.contains("CROSSSLOT")) {
                return true;
            }
        }
        return false;
    }

    private Long evictIndex(long userId) {
        readHints.invalidate(userId);
        return stringRedisTemplate.execute(EVICT_ZSET_SCRIPT,
                List.of(RedisKey.userUnusedCouponZSet(userId), RedisKey.userUnusedCouponEpoch(userId)),
                String.valueOf(EPOCH_TTL_SECONDS), newEpoch());
    }

    private static String newEpoch() {
        return Long.toString(ThreadLocalRandom.current().nextLong(1L << 60, 1L << 62));
    }

    private List<UserCoupon> loadWallet(Long userId, LocalDateTime now, List<Long> ids) {
        metrics.wallet(Outcome.DATABASE);
        try {
            return queryUnusedFromDb(userId, now, ids);
        } catch (RuntimeException failure) {
            metrics.wallet(Outcome.DATABASE_ERROR);
            throw failure;
        }
    }

    private List<UserCoupon> queryUnusedFromDb(Long userId, LocalDateTime now, List<Long> ids) {
        var query = new LambdaQueryWrapper<UserCoupon>()
                .eq(UserCoupon::getUserId, userId)
                .eq(UserCoupon::getStatus, CouponEnums.COUPON_UNUSED)
                .gt(UserCoupon::getExpireTime, now)
                .orderByAsc(UserCoupon::getExpireTime, UserCoupon::getId);
        if (ids != null) {
            query.in(UserCoupon::getId, ids);
        }
        List<UserCoupon> list = userCouponMapper.selectList(query);
        return list == null ? List.of() : list;
    }

    private void writeCacheQuietly(String key, String epochKey, String expectedEpoch, List<UserCoupon> coupons) {
        try {
            List<String> args = new ArrayList<>();
            args.add(expectedEpoch);
            if (coupons.isEmpty()) {
                args.add(String.valueOf(EMPTY_TTL.toSeconds()));
                args.add(EMPTY_SENTINEL);
                args.add(SENTINEL_SCORE);
            } else {
                args.add(String.valueOf(CACHE_TTL.toSeconds()));
                ZoneId zone = ZoneId.systemDefault();
                for (UserCoupon coupon : coupons) {
                    args.add(String.valueOf(coupon.getId()));
                    long score = coupon.getExpireTime() == null
                            ? Long.MAX_VALUE
                            : coupon.getExpireTime().atZone(zone).toEpochSecond();
                    args.add(String.valueOf(score));
                }
            }
            var applied = stringRedisTemplate.execute(POPULATE_ZSET_SCRIPT, List.of(key, epochKey), args.toArray());
            if (Long.valueOf(0).equals(applied)) {
                metrics.wallet(Outcome.STALE_FILL);
            } else if (!Long.valueOf(1).equals(applied)) {
                metrics.wallet(Outcome.WRITE_ERROR);
            }
        } catch (Exception e) {
            metrics.wallet(Outcome.WRITE_ERROR);
            log.warn("回填用户可用券 ZSet 缓存失败 key={}", key, e);
        }
    }

    private List<Long> parseCouponIds(List<?> members) {
        List<Long> ids = new ArrayList<>(members.size());
        for (Object rawMember : members) {
            String member = String.valueOf(rawMember);
            if (EMPTY_SENTINEL.equals(member)) {
                continue;
            }
            try {
                long id = Long.parseLong(member);
                if (id <= 0) {
                    return null;
                }
                ids.add(id);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return ids;
    }
}
