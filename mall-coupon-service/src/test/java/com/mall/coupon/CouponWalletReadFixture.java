package com.mall.coupon;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.cache.CacheReadMetrics;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.dto.CouponQuoteRequestDTO;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.slf4j.LoggerFactory.getLogger;

final class CouponWalletReadFixture {
    private static final long START = 1_830_000_000_000_000_000L;
    private static final int REPEATS = 15;
    private final UserCouponMapper coupons;
    private final UserCouponCacheService cache;
    private final CouponService service;
    private final StringRedisTemplate redis;
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;

    CouponWalletReadFixture(ApplicationContext context) {
        coupons = context.getBean(UserCouponMapper.class);
        cache = context.getBean(UserCouponCacheService.class);
        service = context.getBean(CouponService.class);
        redis = context.getBean(StringRedisTemplate.class);
        jdbc = context.getBean(JdbcTemplate.class);
        json = context.getBean(ObjectMapper.class);
    }

    void verify() throws Exception {
        String current = jdbc.queryForObject("SELECT @@server_uuid", String.class);
        assertEquals(System.getenv("COUPON_ISSUE_MYSQL_ID"), current);
        assertEquals("coupon_probe", jdbc.queryForObject("SELECT DATABASE()", String.class));
        rejectExpiredAndSupersededFills();
        for (int size : List.of(32, 256, 257, 1024, 4096)) {
            long user = 1_000_000L + size;
            assertEquals(0L, jdbc.queryForObject("SELECT COUNT(*) FROM user_coupon WHERE user_id=?", Long.class, user));
            String key = RedisKey.userUnusedCouponZSet(user);
            UserContext.set(user);
            try {
                LocalDateTime clock = LocalDateTime.now().withNano(0);
                List<UserCoupon> fixture = populate(user, size, clock);
                assertEquals(size, cache.listUnusedCoupons(user, clock).size());
                if (size > 256) {
                    assertFalse(Boolean.TRUE.equals(redis.hasKey(key)));
                }
                index(user, fixture);
                assertResults(fixture);
                compare(user, clock, fixture);
            } finally {
                UserContext.clear();
                jdbc.update("DELETE FROM user_coupon WHERE user_id=? AND id>? AND id<=?", user, START, START + size);
                redis.delete(List.of(key, RedisKey.userUnusedCouponEpoch(user)));
            }
        }
        for (int active : List.of(0, 1, 8, 32, 128, 256)) {
            choices(active, 0);
        }
        for (int active : List.of(1, 8, 32, 256)) {
            choices(active, 4096);
        }
    }

    private void rejectExpiredAndSupersededFills() {
        long user = 481290L;
        String key = RedisKey.userUnusedCouponZSet(user);
        String epoch = RedisKey.userUnusedCouponEpoch(user);
        var mapper = mock(UserCouponMapper.class);
        var registry = new SimpleMeterRegistry();
        try {
            var racing = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(registry));
            assertFalse(Boolean.TRUE.equals(redis.hasKey(key)));
            when(mapper.selectList(any())).thenAnswer(invocation -> {
                var ticket = redis.opsForValue().get(epoch);
                assertTrue(ticket != null && !ticket.isBlank());
                cache.evictIssuedWallet(user);
                assertFalse(ticket.equals(redis.opsForValue().get(epoch)));
                assertTrue(Boolean.TRUE.equals(redis.delete(epoch)));
                return List.of();
            }).thenAnswer(invocation -> {
                redis.opsForZSet().add(key, "1234", 9_999_999_999L);
                return List.of();
            });
            assertTrue(racing.listUnusedCoupons(user, LocalDateTime.now()).isEmpty());
            assertFalse(Boolean.TRUE.equals(redis.hasKey(key)));
            assertTrue(racing.listUnusedCoupons(user, LocalDateTime.now()).isEmpty());
            assertEquals(java.util.Set.of("1234"), redis.opsForZSet().range(key, 0, -1));
            assertEquals(2, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "stale_fill").counter().count());
        } finally {
            registry.close();
            redis.delete(List.of(key, epoch));
        }
    }

    private List<UserCoupon> populate(long user, int count, LocalDateTime clock) {
        var fixture = new ArrayList<UserCoupon>(count);
        for (int i = 1; i <= count; i++) {
            var row = new UserCoupon();
            row.setId(START + i);
            row.setUserId(user);
            row.setTemplateId(1_000_000L + i);
            row.setCouponName("wallet-" + i);
            row.setStatus(0);
            row.setType(1);
            row.setTarget(0);
            row.setDiscountValue(i == 1 ? new BigDecimal("39.00") : BigDecimal.ONE);
            row.setThreshold(i == 2 ? new BigDecimal("501.00") : BigDecimal.ZERO);
            row.setCreateTime(clock.minusMinutes(5));
            row.setExpireTime(clock.plusDays(2).plusSeconds(i == 1 ? count + 1L : i));
            row.setUpdateTime(clock.minusMinutes(5));
            fixture.add(row);
        }
        for (int start = 0; start < count; start += 128) {
            var page = fixture.subList(start, Math.min(count, start + 128));
            assertEquals(page.size(), coupons.batchInsertIgnore(page));
        }
        return fixture;
    }

    private void index(long user, List<UserCoupon> rows) {
        var script = new DefaultRedisScript<>("for i=1,#ARGV,2 do redis.call('ZADD',KEYS[1],ARGV[i+1],ARGV[i]) end "
                + "redis.call('EXPIRE',KEYS[1],300) return redis.call('ZCARD',KEYS[1])", Long.class);
        var args = new ArrayList<String>();
        for (var row : rows) {
            args.add(row.getId().toString());
            args.add(Long.toString(row.getExpireTime().atZone(ZoneId.systemDefault()).toEpochSecond()));
        }
        assertEquals((long) rows.size(), redis.execute(script, List.of(RedisKey.userUnusedCouponZSet(user)), args.toArray()));
    }

    private void assertResults(List<UserCoupon> rows) throws Exception {
        long user = rows.get(0).getUserId();
        var first = service.pageMyCoupons(1, 20, 0);
        var second = service.pageMyCoupons(2, 20, 0);
        assertEquals(rows.size(), first.getTotal());
        var ordered = rows.stream().map(UserCoupon::getId).sorted(Comparator.reverseOrder()).toList();
        assertEquals(ordered.subList(0, 20), first.getRecords().stream().map(UserCoupon::getId).toList());
        assertEquals(ordered.subList(20, Math.min(rows.size(), 40)), second.getRecords().stream().map(UserCoupon::getId).toList());
        assertTrue(first.getRecords().stream().allMatch(r -> r.getUserId() == user));
        var request = new CouponQuoteRequestDTO();
        request.setOrderAmount(new BigDecimal("500"));
        var quote = service.quoteCoupons(request);
        assertEquals(rows.size() - 1, quote.getAvailableCoupons().size());
        assertEquals(1, quote.getUnavailableCoupons().size());
        assertEquals(START + 2, quote.getUnavailableCoupons().get(0).getUserCouponId());
        assertFalse(first.getRecords().stream().anyMatch(row -> row.getId() == START + 1));
        assertEquals(START + 1, quote.getAvailableCoupons().get(0).getUserCouponId());
        int fullBytes = json.writeValueAsBytes(service.listMyCoupons(0)).length;
        int pageBytes = json.writeValueAsBytes(first).length;
        getLogger(getClass()).info("WALLET_PAYLOAD size={} fullBytes={} pageBytes={} bestIdVerified=true", rows.size(), fullBytes, pageBytes);
    }

    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> full = new DefaultRedisScript<>(
            "if redis.call('EXISTS', KEYS[1]) == 0 then return {'__MISS__'} end "
                    + "redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1]) "
                    + "local items = redis.call('ZRANGE', KEYS[1], 0, -1) "
                    + "if #items == 0 then redis.call('ZADD', KEYS[1], ARGV[2], '-1') "
                    + "redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3])) return {'-1'} end return items", List.class);

    private List<UserCoupon> oldRead(long user, LocalDateTime clock) {
        List<?> candidates = redis.execute(full, List.of(RedisKey.userUnusedCouponZSet(user)),
                String.valueOf(clock.atZone(ZoneId.systemDefault()).toEpochSecond()), "9999999999999", "60");
        if (candidates == null || candidates.isEmpty() || candidates.contains("__MISS__")) {
            throw new IllegalStateException("Warm baseline index missing");
        }
        if (candidates.equals(List.of("-1"))) {
            return List.of();
        }
        var ids = new ArrayList<Long>(candidates.size());
        for (var item : candidates) {
            String value = String.valueOf(item);
            if (!"-1".equals(value)) {
                ids.add(Long.parseLong(value));
            }
        }
        return coupons.selectList(new LambdaQueryWrapper<UserCoupon>().eq(UserCoupon::getUserId, user)
                .in(UserCoupon::getId, ids).eq(UserCoupon::getStatus, 0).gt(UserCoupon::getExpireTime, clock)
                .orderByAsc(UserCoupon::getExpireTime));
    }

    private void compare(long user, LocalDateTime clock, List<UserCoupon> rows) {
        var before = new ArrayList<Long>();
        var after = new ArrayList<Long>();
        var ids = orderedIds(rows);
        for (int i = 0; i < 2 * (REPEATS + 3); i++) {
            boolean baseline = i % 4 == 0 || i % 4 == 3;
            long start = System.nanoTime();
            var selected = baseline ? oldRead(user, clock) : cache.listUnusedCoupons(user, clock);
            long nanos = System.nanoTime() - start;
            assertEquals(ids, selected.stream().map(UserCoupon::getId).toList());
            if (i >= 6) {
                (baseline ? before : after).add(nanos);
            }
        }
        assertEquals(REPEATS, before.size());
        assertEquals(REPEATS, after.size());
        getLogger(getClass()).info("WALLET_READ size={} warmup=3 samples={} originalUs={} currentUs={}",
                rows.size(), REPEATS, micros(before), micros(after));
    }

    private List<Long> orderedIds(List<UserCoupon> rows) {
        return rows.stream().sorted(Comparator.comparing(UserCoupon::getExpireTime).thenComparing(UserCoupon::getId))
                .map(UserCoupon::getId).toList();
    }

    private void choices(int active, int stale) {
        long user = 2_000_000L + active + stale;
        var key = RedisKey.userUnusedCouponZSet(user);
        assertEquals(0L, jdbc.queryForObject("SELECT COUNT(*) FROM user_coupon WHERE user_id=?", Long.class, user));
        LocalDateTime clock = LocalDateTime.now().plusDays(3).withNano(0);
        try {
            var rows = populate(user, active + stale, clock);
            if (stale > 0) {
                assertEquals(stale, jdbc.update("UPDATE user_coupon SET expire_time=? WHERE user_id=? AND id>?",
                        clock.minusMinutes(1), user, START + active));
            }
            var live = rows.subList(0, active);
            assertEquals(active, cache.listUnusedCoupons(user, clock).size());
            if (active > 0) {
                index(user, live);
            }
            compareChoices(user, clock, orderedIds(live), stale);
            assertEquals(stale, jdbc.queryForObject("SELECT COUNT(*) FROM user_coupon WHERE user_id=? AND status=0 AND expire_time<=?",
                    Integer.class, user, clock));
        } finally {
            jdbc.update("DELETE FROM user_coupon WHERE user_id=? AND id>? AND id<=?", user, START, START + active + stale);
            redis.delete(List.of(key, RedisKey.userUnusedCouponEpoch(user)));
        }
    }

    private void compareChoices(long user, LocalDateTime clock, List<Long> ids, int stale) {
        var samples = List.of(new ArrayList<Long>(), new ArrayList<Long>(), new ArrayList<Long>());
        for (int i = 0; i < (REPEATS + 3) * 3; i++) {
            int variant = (i + i / 3) % 3;
            long started = System.nanoTime();
            var selected = switch (variant) {
                case 0 -> oldRead(user, clock);
                case 1 -> coupons.selectList(new LambdaQueryWrapper<UserCoupon>()
                        .eq(UserCoupon::getUserId, user).eq(UserCoupon::getStatus, 0).gt(UserCoupon::getExpireTime, clock)
                        .orderByAsc(UserCoupon::getExpireTime, UserCoupon::getId));
                default -> cache.listUnusedCoupons(user, clock);
            };
            long nanos = System.nanoTime() - started;
            assertEquals(ids, selected.stream().map(UserCoupon::getId).toList());
            if (i >= 9) {
                samples.get(variant).add(nanos);
            }
        }
        getLogger(getClass()).info("WALLET_CHOICE active={} stale={} indexedUs={} sqlUs={} currentUs={}", ids.size(), stale,
                micros(samples.get(0)), micros(samples.get(1)), micros(samples.get(2)));
    }

    private static List<Long> micros(List<Long> times) {
        return times.stream().map(value -> value / 1000).toList();
    }
}
