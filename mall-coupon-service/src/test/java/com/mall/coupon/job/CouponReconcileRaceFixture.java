package com.mall.coupon.job;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.consumer.CouponClaimConsumer;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.CouponTemplateAuditLog;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponTemplateAuditLogMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.CouponTemplateService;
import com.mall.coupon.service.impl.CouponClaimCountPages;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.redisson.api.RedissonClient;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class CouponReconcileRaceFixture {
    private static final long ORIGINAL_USER = 7_040_000_001L;
    private static final long COMPETING_USER = 7_040_000_002L;
    private static final long ABANDONED_USER = 7_040_000_003L;

    private final ApplicationContext context;
    private final StringRedisTemplate redis;
    private final UserCouponMapper coupons;
    private final CouponTemplateMapper templates;
    private final CouponClaimReservations reservations;
    private final CouponClaimConsumer consumer;
    private final CouponStockReconcileJob job;
    private final LocalDateTime now = LocalDateTime.now();

    private CouponReconcileRaceFixture(ApplicationContext context) {
        this.context = context;
        redis = context.getBean(StringRedisTemplate.class);
        coupons = context.getBean(UserCouponMapper.class);
        templates = context.getBean(CouponTemplateMapper.class);
        reservations = context.getBean(CouponClaimReservations.class);
        consumer = context.getBean(CouponClaimConsumer.class);
        job = context.getBean(CouponStockReconcileJob.class);
    }

    public static void verify(ApplicationContext context) throws Exception {
        new CouponReconcileRaceFixture(context).exercise();
    }

    public static void verifyBoundPages(ApplicationContext context) throws Exception {
        new CouponReconcileRaceFixture(context).exercisePages();
    }

    private void exercisePages() throws Exception {
        var jobLock = context.getBean(RedissonClient.class).getLock(RedisKey.couponReconcileJobLock());
        assertTrue(jobLock.tryLock(5, TimeUnit.SECONDS));
        try {
            var service = context.getBean(CouponTemplateService.class);
            var dto = new CouponTemplateCreateDTO();
            dto.setName("Reconcile windows");
            dto.setType(CouponEnums.TYPE_FIXED);
            dto.setDiscountValue(BigDecimal.ONE);
            dto.setTotal(4148);
            dto.setPerUserLimit(2);
            dto.setStartTime(now.minusHours(1));
            dto.setEndTime(now.plusDays(1));
            long id = service.create(dto);
            try {
                service.publish(id);
                seedWallet(id);
                CouponTemplate template = templates.selectById(id);
                for (boolean bound : List.of(false, true, true, false)) {
                    verifyScan(template, bound);
                }
            } finally {
                cleanup(id, List.of());
            }
        } finally {
            jobLock.unlock();
        }
    }

    private void seedWallet(long id) {
        var rows = new ArrayList<UserCoupon>();
        var claims = new HashMap<String, String>();
        var ids = context.getBean(IdGenerator.class);
        for (int i = 0; i < 4098; i++) {
            long user = ORIGINAL_USER + (i == 4097 ? 1024 : i);
            var wallet = new UserCoupon();
            wallet.setId(ids.nextId());
            wallet.setUserId(user);
            wallet.setTemplateId(id);
            wallet.setCouponName("Reconcile windows");
            wallet.setType(CouponEnums.TYPE_FIXED);
            wallet.setDiscountValue(BigDecimal.ONE);
            wallet.setThreshold(BigDecimal.ZERO);
            wallet.setStatus(CouponEnums.COUPON_UNUSED);
            wallet.setCreateTime(now);
            wallet.setUpdateTime(now);
            wallet.setExpireTime(now.plusDays(1));
            rows.add(wallet);
            claims.put(Long.toString(user), i == 4097 ? "2" : "1");
            if (rows.size() == 256 || i == 4097) {
                assertEquals(rows.size(), coupons.batchInsertIgnore(rows));
                redis.<String, String>opsForHash().putAll(RedisKey.couponClaimHash(id), claims);
                rows.clear();
                claims.clear();
            }
        }
        assertEquals(1, templates.incrReceivedBy(id, 4098));
        redis.opsForValue().set(RedisKey.couponStock(id), "50");
        assertBalance(id, 4098, "50");
    }

    private void verifyScan(CouponTemplate template, boolean bound) {
        long id = template.getId();
        String key = RedisKey.couponClaimHash(id);
        String pending = RedisKey.couponReconcilePending(id);
        var hash = redis.<String, String>opsForHash();
        for (int offset : List.of(255, 256, 1023, 1024, 4096)) {
            hash.put(key, Long.toString(ORIGINAL_USER + offset), "0");
        }
        hash.delete(key, Long.toString(ORIGINAL_USER + 2048));
        hash.put(key, Long.toString(ORIGINAL_USER + 5000), "1");
        var metrics = new SimpleMeterRegistry();
        try {
            var reader = new CouponClaimCountPages(coupons, context.getBean(DataSource.class), metrics, bound);
            var checking = new CouponStockReconcileJob(templates, coupons, redis, context.getBean(RedissonClient.class),
                    context.getBean(LuaScriptExecutor.class), context.getBean(BusinessMetrics.class),
                    context.getBean(CouponIssueMapper.class), 50, reader);
            checking.reconcileSingle(template, now);
            assertEquals("CLAIMS", value(pending));
            assertEquals("0", count(id, ORIGINAL_USER + 1024));
            checking.reconcileSingle(template, now);
            assertNull(value(pending));
            for (int offset : List.of(255, 256, 1023, 2048, 4096)) {
                assertEquals("1", count(id, ORIGINAL_USER + offset));
            }
            assertEquals("2", count(id, ORIGINAL_USER + 1024));
            assertNull(count(id, ORIGINAL_USER + 5000));
            assertEquals(4097L, hash.size(key));
            assertBalance(id, 4098, "50");
            checking.reconcileSingle(template, now);
            assertNull(value(pending));
            var pages = metrics.get("mall.coupon.reconcile.page").timer();
            assertEquals(bound ? 15 : 51, pages.count());
            assertEquals(3 * 4097, metrics.get("mall.coupon.reconcile.scanned.users").counter().count());
            org.slf4j.LoggerFactory.getLogger(CouponReconcileRaceFixture.class).info(
                    "Wallet audit bound={} scans=3 users=4097 pages={} readMs={}",
                    bound, pages.count(), pages.totalTime(TimeUnit.MILLISECONDS));
        } finally {
            metrics.close();
        }
    }

    private void exercise() throws Exception {
        var locks = context.getBean(RedissonClient.class);
        var jobLock = locks.getLock(RedisKey.couponReconcileJobLock());
        assertTrue(jobLock.tryLock(5, TimeUnit.SECONDS), "Scheduled reconcile still holds its lock");
        try {
            var templateService = context.getBean(CouponTemplateService.class);
            var dto = new CouponTemplateCreateDTO();
            dto.setName("Reconcile race");
            dto.setType(CouponEnums.TYPE_FIXED);
            dto.setDiscountValue(BigDecimal.ONE);
            dto.setTotal(3);
            dto.setStartTime(now.minusHours(1));
            dto.setEndTime(now.plusDays(1));
            long id = templateService.create(dto);
            var original = message(id, ORIGINAL_USER);
            var competing = message(id, COMPETING_USER);
            var abandoned = message(id, ABANDONED_USER);
            try {
                templateService.publish(id);
                CouponTemplate template = templates.selectById(id);
                deliver(original);
                assertBalance(id, 1, "2");
                stageDrift(template);
                job.reconcileSingle(template, now);
                assertEquals("1", count(id, ORIGINAL_USER));
                assertNull(value(RedisKey.couponReconcilePending(id)));
                assertBalance(id, 1, "2");

                stageDrift(template);
                race(template, "2", "1", () -> {
                    deliver(competing);
                    assertEquals(-4L, reservations.reserve(competing, 1));
                    consumer.onMessage(List.of(competing));
                    assertEquals(1L, coupons.countByUserAndTemplate(COMPETING_USER, id));
                    assertEquals(COMPETING_USER, coupons.selectById(competing.getId()).getUserId());
                    assertEquals("CONSUMED:" + competing.getId(), value(RedisKey.couponClaimToken(id, competing.getId())));
                });
                assertEquals("0", count(id, ORIGINAL_USER));
                assertEquals("1", count(id, COMPETING_USER));
                assertBalance(id, 2, "1");

                race(template, "1", "1", () -> {
                    assertEquals(0L, reservations.reserve(abandoned, 1));
                    assertFalse(reservations.releaseOrConfirmClaim(abandoned));
                    assertNull(value(RedisKey.couponClaimToken(id, abandoned.getId())));
                    assertEquals("1", value(RedisKey.couponRollbackGuard(id, abandoned.getId())));
                    assertNull(coupons.selectById(abandoned.getId()));
                });
                assertEquals("0", count(id, ORIGINAL_USER));
                assertEquals("1", count(id, COMPETING_USER));
                assertNull(count(id, ABANDONED_USER));
                assertBalance(id, 2, "1");

                job.reconcileSingle(template, now);
                assertEquals("1", count(id, ORIGINAL_USER));
                assertEquals("1", count(id, COMPETING_USER));
                assertNull(value(RedisKey.couponReconcilePending(id)));
                assertBalance(id, 2, "1");
            } finally {
                cleanup(id, List.of(original, competing, abandoned));
            }
        } finally {
            jobLock.unlock();
        }
    }

    private void stageDrift(CouponTemplate template) {
        long id = template.getId();
        redis.<String, String>opsForHash().put(RedisKey.couponClaimHash(id), Long.toString(ORIGINAL_USER), "0");
        job.reconcileSingle(template, now);
        assertEquals("CLAIMS", value(RedisKey.couponReconcilePending(id)));
        assertEquals("0", count(id, ORIGINAL_USER));
    }

    private void race(CouponTemplate template, String beforeStock, String afterStock, Runnable competingOperation)
            throws Exception {
        long id = template.getId();
        String revisionKey = RedisKey.couponClaimRevision(id);
        String beforeRevision = value(revisionKey);
        assertNotNull(beforeRevision);
        var paused = new PausedReconcileScript(redis);
        var review = new CouponStockReconcileJob(templates, coupons, redis, context.getBean(RedissonClient.class),
                paused, context.getBean(BusinessMetrics.class), context.getBean(CouponIssueMapper.class), 50);
        var executor = Executors.newSingleThreadExecutor();
        var result = executor.submit(() -> review.reconcileSingle(template, now));
        try {
            assertTrue(paused.ready.await(10, TimeUnit.SECONDS), "Expected an actual Redis CAS attempt");
            assertEquals(beforeStock, paused.observedStock);
            assertEquals(beforeRevision, paused.observedRevision);
            competingOperation.run();
            assertEquals(afterStock, value(RedisKey.couponStock(id)));
            assertNotEquals(beforeRevision, value(revisionKey));
            assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponClaimPayloads(id))));
            assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponClaimsDue(id))));
            paused.proceed.countDown();
            result.get(10, TimeUnit.SECONDS);
            assertEquals(List.of(0L, 0L), paused.result);
            assertEquals("CLAIMS", value(RedisKey.couponReconcilePending(id)));
        } finally {
            result.cancel(true);
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private void deliver(CouponClaimMessage message) {
        assertEquals(0L, reservations.reserve(message, 1));
        assertTrue(reservations.beginDispatch(message));
        consumer.onMessage(List.of(message));
    }

    private CouponClaimMessage message(long templateId, long userId) {
        var message = new CouponClaimMessage();
        message.setId(context.getBean(IdGenerator.class).nextId());
        message.setTemplateId(templateId);
        message.setUserId(userId);
        message.setCouponName("Reconcile race");
        message.setType(CouponEnums.TYPE_FIXED);
        message.setDiscountValue(BigDecimal.ONE);
        message.setThreshold(BigDecimal.ZERO);
        message.setStatus(CouponEnums.COUPON_UNUSED);
        message.setCreateTime(now);
        message.setUpdateTime(now);
        message.setExpireTime(now.plusDays(1));
        message.setReservationTracked(true);
        return message;
    }

    private void assertBalance(long template, long issued, String available) {
        assertEquals(issued, coupons.countByTemplate(template));
        assertEquals((int) issued, templates.selectById(template).getReceived());
        assertEquals(available, value(RedisKey.couponStock(template)));
    }

    private String count(long template, long user) {
        return redis.<String, String>opsForHash().get(RedisKey.couponClaimHash(template), Long.toString(user));
    }

    private String value(String key) {
        return redis.opsForValue().get(key);
    }

    private void cleanup(long template, List<CouponClaimMessage> messages) {
        coupons.delete(new LambdaQueryWrapper<UserCoupon>().eq(UserCoupon::getTemplateId, template));
        context.getBean(CouponTemplateAuditLogMapper.class).delete(new LambdaQueryWrapper<CouponTemplateAuditLog>()
                .eq(CouponTemplateAuditLog::getTemplateId, template));
        templates.deleteById(template);
        var keys = new ArrayList<>(List.of(RedisKey.couponStock(template), RedisKey.couponClaimHash(template),
                RedisKey.couponStatus(template), RedisKey.couponTemplateCache(template), RedisKey.couponStockTotal(template),
                RedisKey.couponClaimPayloads(template),
                RedisKey.couponClaimsDue(template), RedisKey.couponClaimRevision(template), RedisKey.couponReconcilePending(template)));
        for (var message : messages) {
            keys.add(RedisKey.couponClaimToken(template, message.getId()));
            keys.add(RedisKey.couponRollbackGuard(template, message.getId()));
            keys.add(RedisKey.userUnusedCouponZSet(message.getUserId()));
            keys.add(RedisKey.userUnusedCouponEpoch(message.getUserId()));
        }
        redis.delete(keys);
    }

    private static final class PausedReconcileScript extends LuaScriptExecutor {
        private final CountDownLatch ready = new CountDownLatch(1);
        private final CountDownLatch proceed = new CountDownLatch(1);
        private Object observedStock;
        private Object observedRevision;
        private List<Long> result;

        private PausedReconcileScript(StringRedisTemplate redis) {
            super(redis);
        }

        @Override
        public List<Long> execute(String path, List<String> keys, Object... args) {
            assertEquals(SCRIPT_COUPON_RECONCILE_STOCK, path);
            observedStock = args[0];
            observedRevision = args[3];
            ready.countDown();
            try {
                assertTrue(proceed.await(10, TimeUnit.SECONDS), "Expected a real concurrent reserve operation");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            result = super.execute(path, keys, args);
            return result;
        }
    }
}
