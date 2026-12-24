package com.mall.coupon.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateBucketMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.CouponClaimReservations;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public final class CouponTemplateBucketsMysqlFixture {

    private CouponTemplateBucketsMysqlFixture() {
    }

    public static void verifyUniformAndSkewedBorrow(ApplicationContext context) throws Exception {
        var jdbc = context.getBean(JdbcTemplate.class);
        var redis = context.getBean(StringRedisTemplate.class);
        var lua = context.getBean(LuaScriptExecutor.class);
        var templates = context.getBean(CouponTemplateMapper.class);
        var issues = context.getBean(CouponIssueMapper.class);
        var bucketMapper = context.getBean(CouponTemplateBucketMapper.class);
        var tx = context.getBean(CouponIssueTransactions.class);
        var json = context.getBean(ObjectMapper.class);

        long uniformTemplate = 98501L;
        long skewedTemplate = 98502L;
        try {
            runArm(jdbc, redis, lua, templates, issues, bucketMapper, tx, json, uniformTemplate, 80, 80, false);
            runArm(jdbc, redis, lua, templates, issues, bucketMapper, tx, json, skewedTemplate, 40, 41, true);
        } finally {
            for (long tid : List.of(uniformTemplate, skewedTemplate)) {
                jdbc.update("DELETE FROM coupon_template_bucket WHERE template_id = ?", tid);
                jdbc.update("DELETE FROM coupon_claim_issue WHERE template_id = ?", tid);
                jdbc.update("DELETE FROM coupon_template WHERE id = ?", tid);
                Set<String> keys = redis.keys("coupon:*" + tid + "*");
                if (keys != null && !keys.isEmpty()) {
                    redis.delete(keys);
                }
            }
        }
    }

    private static void runArm(
            JdbcTemplate jdbc,
            StringRedisTemplate redis,
            LuaScriptExecutor lua,
            CouponTemplateMapper templates,
            CouponIssueMapper issues,
            CouponTemplateBucketMapper bucketMapper,
            CouponIssueTransactions tx,
            ObjectMapper json,
            long templateId,
            int stock,
            int buyers,
            boolean skewToBucketZero) throws Exception {
        jdbc.update("""
                INSERT INTO coupon_template(id, name, merchant_id, type, discount_value, threshold, target, product_code,
                    total, received, per_user_limit, valid_days, start_time, end_time, status, create_time, update_time)
                VALUES(?, ?, 10, 1, 10.00, 50.00, 0, NULL, ?, 0, 1, 7, DATE_SUB(NOW(), INTERVAL 1 DAY),
                    DATE_ADD(NOW(), INTERVAL 1 DAY), ?, NOW(), NOW())
                """, templateId, "HotBucketIT-" + templateId, stock, CouponEnums.TEMPLATE_ACTIVE);
        redis.opsForValue().set(RedisKey.couponStock(templateId), Integer.toString(stock), Duration.ofHours(1));
        redis.opsForValue().set(RedisKey.couponStatus(templateId), "1", Duration.ofHours(1));

        var holds = new CouponIssueHolds(redis, lua, issues, templates, tx, mock(UserCouponCacheService.class));
        var buckets = new CouponTemplateBuckets(bucketMapper, templates, issues, tx, 8, true);
        holds.attachTemplateBuckets(buckets);

        var wallet = mock(CouponIssueWallet.class);
        when(wallet.counts(anyLong(), anyList())).thenReturn(Map.of());
        doReturn((LongFunction<Integer>) buyer -> Math.floorMod(buyer, 8)).when(wallet).databases();

        var ids = mock(IdGenerator.class);
        var idSeq = new AtomicLong(templateId * 1_000_000L);
        when(ids.nextId()).thenAnswer(inv -> idSeq.incrementAndGet());

        var registry = new SimpleMeterRegistry();
        try {
            var metrics = new CouponIssueMetrics(registry);
            var ledger = new CouponIssueLedger(
                    templates, issues, wallet, holds,
                    new CouponIssueSnapshot(json), tx, ids, metrics,
                    mock(CouponClaimReservations.class), true);
            ledger.attachTemplateBuckets(buckets);
            var batcher = new CouponIssueBatcher(ledger, metrics, 16, 128, 5000);
            batcher.configureBucketCount(8);
            assertTrue(buckets.ensureProvisioned(templateId));

            var accepted = new CopyOnWriteArrayList<CouponIssue>();
            var soldOut = new AtomicInteger();
            var errors = new CopyOnWriteArrayList<Throwable>();
            var nextIdx = new AtomicInteger();
            var start = new CountDownLatch(1);
            int threads = 16;
            var pool = Executors.newFixedThreadPool(threads);
            try {
                var futures = new ArrayList<Future<?>>(threads);
                for (int w = 0; w < threads; w++) {
                    futures.add(pool.submit(() -> {
                        try {
                            start.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        while (true) {
                            int i = nextIdx.getAndIncrement();
                            if (i >= buyers) {
                                return;
                            }
                            long uid = skewToBucketZero ? (long) (i + 1) * 8L : (710_000L + i);
                            try {
                                var result = batcher.accept(templateId, uid, "it-req-" + i, CouponClaimThrottledException::new);
                                accepted.add(result.issue());
                            } catch (BizException biz) {
                                if (biz.getCode() == ResultCode.COUPON_SOLD_OUT.getCode()) {
                                    soldOut.incrementAndGet();
                                } else {
                                    errors.add(biz);
                                }
                            } catch (Throwable failure) {
                                errors.add(failure);
                            }
                        }
                    }));
                }
                start.countDown();
                for (Future<?> f : futures) {
                    f.get(30, TimeUnit.SECONDS);
                }
            } finally {
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            }

            assertTrue(errors.isEmpty(), () -> "Unexpected admission errors: " + errors);
            assertEquals(stock, accepted.size());
            assertEquals(buyers - stock, soldOut.get());

            int totalConfirmed = 0;
            var list = new ArrayList<>(accepted);
            for (int offset = 0; offset < list.size(); offset += 16) {
                var chunk = list.subList(offset, Math.min(list.size(), offset + 16));
                totalConfirmed += ledger.confirmIssues(templateId, chunk);
            }
            assertEquals(stock, totalConfirmed);
            assertEquals(0, ledger.confirmIssues(templateId, list.subList(0, Math.min(4, list.size()))));

            assertEquals(stock, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM coupon_claim_issue WHERE template_id = ? AND delivered_at IS NOT NULL",
                    Integer.class, templateId));
            assertEquals(stock, jdbc.queryForObject(
                    "SELECT received FROM coupon_template WHERE id = ?", Integer.class, templateId));
            assertEquals(stock, buckets.sumQuota(templateId));
            assertEquals(stock, buckets.sumIssued(templateId));
            assertEquals(stock, buckets.sumConfirmed(templateId));
            assertEquals("0", redis.opsForValue().get(RedisKey.couponStock(templateId)));
            assertEquals("1", redis.opsForValue().get(RedisKey.couponStatus(templateId)));
        } finally {
            registry.close();
        }
    }
}
