package com.mall.coupon.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponStockReceipt;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateBucketMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.CouponStockOperations;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
        long tailTemplate = 98503L;
        try {
            runArm(jdbc, redis, lua, templates, issues, bucketMapper, tx, json, uniformTemplate, 80, 80, false);
            runArm(jdbc, redis, lua, templates, issues, bucketMapper, tx, json, skewedTemplate, 40, 41, true);
            verifyConcurrentTail(context, jdbc, redis, lua, templates, issues, bucketMapper, tx, json, tailTemplate);
        } finally {
            for (long tid : List.of(uniformTemplate, skewedTemplate, tailTemplate)) {
                jdbc.update("DELETE FROM coupon_stock_operation WHERE template_id = ?", tid);
                jdbc.update("DELETE FROM coupon_template_audit_log WHERE template_id = ?", tid);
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

    private static void seed(JdbcTemplate jdbc, StringRedisTemplate redis, long templateId, int stock) {
        jdbc.update("""
                INSERT INTO coupon_template(id, name, merchant_id, type, discount_value, threshold, target, product_code,
                    total, received, per_user_limit, valid_days, start_time, end_time, status, create_time, update_time)
                VALUES(?, ?, 10, 1, 10.00, 50.00, 0, NULL, ?, 0, 1, 7, DATE_SUB(NOW(), INTERVAL 1 DAY),
                    DATE_ADD(NOW(), INTERVAL 1 DAY), ?, NOW(), NOW())
                """, templateId, "HotBucketIT-" + templateId, stock, CouponEnums.TEMPLATE_ACTIVE);
        redis.opsForValue().set(RedisKey.couponStock(templateId), Integer.toString(stock), Duration.ofHours(1));
        redis.opsForValue().set(RedisKey.couponStatus(templateId), "1", Duration.ofHours(1));
    }

    private static void verifyConcurrentTail(
            ApplicationContext context, JdbcTemplate jdbc, StringRedisTemplate redis, LuaScriptExecutor lua,
            CouponTemplateMapper templates, CouponIssueMapper issues, CouponTemplateBucketMapper bucketMapper,
            CouponIssueTransactions tx, ObjectMapper json, long templateId) throws Exception {
        seed(jdbc, redis, templateId, 8);
        var barrier = new CyclicBarrier(3);
        var reads = new AtomicInteger();
        var wallet = mock(CouponIssueWallet.class);
        when(wallet.counts(anyLong(), anyList())).thenAnswer(inv -> {
            if (reads.incrementAndGet() <= 3) {
                barrier.await(12, TimeUnit.SECONDS);
            }
            return Map.of();
        });
        var buckets = new CouponTemplateBuckets(bucketMapper, templates, issues, tx, 8, true);
        assertTrue(buckets.ensureProvisioned(templateId));
        var ids = mock(IdGenerator.class);
        var seq = new AtomicLong(templateId * 1_000_000L);
        when(ids.nextId()).thenAnswer(inv -> seq.incrementAndGet());
        var pool = Executors.newFixedThreadPool(3);
        var registry = new SimpleMeterRegistry();
        try {
            var metrics = new CouponIssueMetrics(registry);
            var replicas = new ArrayList<CouponIssueLedger>();
            for (int i = 0; i < 3; i++) {
                var holds = new CouponIssueHolds(redis, lua, issues, templates, tx, mock(UserCouponCacheService.class));
                holds.attachTemplateBuckets(buckets);
                var replica = new CouponIssueLedger(templates, issues, wallet, holds, new CouponIssueSnapshot(json),
                        tx, ids, metrics, mock(CouponClaimReservations.class), true);
                replica.attachTemplateBuckets(buckets);
                replicas.add(replica);
            }
            var same = new CouponIssueLedger.Request(820000L, "same-tail", "tail");
            var attempts = replicas.stream().map(node -> pool.submit(() -> node.acceptBucket(templateId, 0, same))).toList();
            var unique = new java.util.HashSet<Long>();
            int created = 0;
            for (var attempt : attempts) {
                var result = attempt.get(20, TimeUnit.SECONDS);
                unique.add(result.issue().claimId());
                created += result.created() ? 1 : 0;
            }
            assertEquals(1, created);
            assertEquals(1, unique.size());
            assertEquals(1, buckets.listBuckets(templateId).get(0).quota());
            assertEquals(1, buckets.sumIssued(templateId));
            assertEquals("7", redis.opsForValue().get(RedisKey.couponStock(templateId)));

            var stock = context.getAutowireCapableBeanFactory().createBean(CouponStockOperations.class);
            ReflectionTestUtils.setField(stock, "templateBuckets", buckets);
            var together = new CyclicBarrier(2);
            var increase = pool.submit(() -> {
                together.await(10, TimeUnit.SECONDS);
                UserContext.set(740021L, CommonConstant.ROLE_ADMIN);
                try {
                    var receipt = stock.increase(templateId, 8, "increase-at-tail");
                    assertEquals(receipt, stock.increase(templateId, 8, "increase-at-tail"));
                    return receipt;
                } finally {
                    UserContext.clear();
                }
            });
            var admission = pool.submit(() -> {
                together.await(10, TimeUnit.SECONDS);
                return replicas.get(1).acceptBucket(templateId, 1, new CouponIssueLedger.Request(820001L, "other", "tail"));
            });
            assertTrue(admission.get(20, TimeUnit.SECONDS).created());
            assertEquals(CouponStockReceipt.State.APPLIED, increase.get(20, TimeUnit.SECONDS).state());
            assertEquals(16, templates.findReadOnly(templateId).getTotal());
            assertEquals(16, buckets.sumQuota(templateId));
            assertEquals(2, buckets.sumIssued(templateId));
            assertEquals("14", redis.opsForValue().get(RedisKey.couponStock(templateId)));
            assertEquals("1", redis.opsForValue().get(RedisKey.couponStatus(templateId)));
            var issueIds = List.of(unique.iterator().next(), admission.get().issue().claimId());
            assertEquals(2, replicas.get(2).confirm(templateId, issueIds));
            assertEquals(0, replicas.get(0).confirm(templateId, issueIds));
            assertEquals(2, buckets.sumConfirmed(templateId));
            assertEquals(2, templates.findReadOnly(templateId).getReceived());
        } finally {
            pool.shutdownNow();
            registry.close();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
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
        seed(jdbc, redis, templateId, stock);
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
            batcher.configureLinger(skewToBucketZero ? 0 : 24, registry);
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
            list.sort(java.util.Comparator.comparingLong(CouponIssue::userId));
            var original = list.get(0);
            var repeated = batcher.accept(templateId, original.userId(), original.requestKey(), CouponClaimThrottledException::new);
            assertFalse(repeated.created());
            assertEquals(original.claimId(), repeated.issue().claimId());
            assertEquals(3, ledger.confirmIssues(templateId, list.subList(0, 3)));
            assertEquals(7, ledger.confirmIssues(templateId, list.subList(0, 10)));
            assertEquals(0, ledger.confirmIssues(templateId, list.subList(0, 10)));
            assertEquals(10, buckets.sumConfirmed(templateId));
            assertEquals(10, templates.findReadOnly(templateId).getReceived());
            totalConfirmed += 10;
            var other = new CouponIssueLedger(templates, issues, wallet, holds, new CouponIssueSnapshot(json),
                    tx, ids, metrics, mock(CouponClaimReservations.class), false);
            other.attachTemplateBuckets(buckets);
            var race = new CyclicBarrier(2);
            var confirmations = Executors.newFixedThreadPool(2);
            try {
                var optimistic = confirmations.submit(() -> {
                    race.await(10, TimeUnit.SECONDS);
                    return ledger.confirmIssues(templateId, list.subList(10, 20));
                });
                var locked = confirmations.submit(() -> {
                    race.await(10, TimeUnit.SECONDS);
                    return other.confirmIssues(templateId, list.subList(15, 25));
                });
                assertEquals(15, optimistic.get(20, TimeUnit.SECONDS) + locked.get(20, TimeUnit.SECONDS));
                assertEquals(0, ledger.confirmIssues(templateId, list.subList(10, 25)));
                assertEquals(25, buckets.sumConfirmed(templateId));
                assertEquals(25, templates.findReadOnly(templateId).getReceived());
                totalConfirmed += 15;
            } finally {
                confirmations.shutdownNow();
                assertTrue(confirmations.awaitTermination(10, TimeUnit.SECONDS));
            }
            for (int offset = 25; offset < list.size(); offset += 16) {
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
