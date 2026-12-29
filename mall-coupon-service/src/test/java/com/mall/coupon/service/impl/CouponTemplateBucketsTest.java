package com.mall.coupon.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateBucketMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.mock.env.MockEnvironment;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongFunction;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CouponTemplateBucketsTest {

    @Test
    void observesTheShapeOfCreditAttemptsEvenIfTheDatabaseRequestsAFallback() {
        var mapper = mock(CouponTemplateBucketMapper.class);
        var buckets = new CouponTemplateBuckets(mapper, mock(), mock(), mock(), 2);
        var meters = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        try {
            buckets.observeConfirmations(meters);
            when(mapper.confirmIssued(7, 1, 2)).thenReturn(1);
            when(mapper.confirmIssuedBatch(7, List.of(new CouponTemplateBucketMapper.BucketDelta(0, 1),
                    new CouponTemplateBucketMapper.BucketDelta(1, 2)))).thenReturn(1);
            assertTrue(buckets.tryConfirmByUsers(7L, List.of(3L, 5L)));
            assertFalse(buckets.tryConfirmByUsers(7L, List.of(3L, 4L, 5L)));
            assertTrue(buckets.tryConfirmByUsers(7L, List.of()));
            var single = meters.get("mall.coupon.issue.credit.attempts").tag("scope", "single").summary();
            var mixed = meters.get("mall.coupon.issue.credit.attempts").tag("scope", "mixed").summary();
            assertEquals(1L, single.count());
            assertEquals(2.0, single.totalAmount());
            assertEquals(1L, mixed.count());
            assertEquals(3.0, mixed.totalAmount());
        } finally {
            meters.close();
        }
    }

    @Intercepts(@Signature(type = StatementHandler.class, method = "prepare", args = {Connection.class, Integer.class}))
    private static final class SqlCounter implements Interceptor {
        private final AtomicInteger templateLocks = new AtomicInteger();
        private final AtomicInteger bucketLocks = new AtomicInteger();
        private final AtomicInteger bucketUpdates = new AtomicInteger();
        private final AtomicInteger pendingScans = new AtomicInteger();

        void reset() {
            templateLocks.set(0);
            bucketLocks.set(0);
            bucketUpdates.set(0);
            pendingScans.set(0);
        }

        @Override
        public Object intercept(Invocation invocation) throws Throwable {
            String sql = ((StatementHandler) invocation.getTarget()).getBoundSql().getSql();
            if (sql.contains("FROM coupon_template ") && sql.contains("FOR UPDATE")) {
                templateLocks.incrementAndGet();
            }
            if (sql.contains("FROM coupon_template_bucket") && sql.contains("FOR UPDATE")) {
                bucketLocks.incrementAndGet();
            }
            if (sql.contains("UPDATE coupon_template_bucket")) {
                bucketUpdates.incrementAndGet();
            }
            if (sql.contains("COUNT(*)") && sql.contains("coupon_claim_issue")) {
                pendingScans.incrementAndGet();
            }
            return invocation.proceed();
        }
    }

    @Test
    void existingClaimsAreCountedOnceAndIncompatibleLayoutCannotFallBackToGlobalAdmission() throws Exception {
        try (var fixture = new IssueShardFixture(false)) {
            fixture.createTemplate(803L, 12);
            var db = fixture.physical.get(0);
            db.update("UPDATE coupon_template SET received=3 WHERE id=803");
            db.update("""
                    INSERT INTO coupon_claim_issue
                    (claim_id,template_id,user_id,merchant_id,request_key,user_ordinal,payload,trace_id,delivered_at)
                    VALUES (31,803,9,10,'old',1,'{}','a',CURRENT_TIMESTAMP),
                           (32,803,10,10,'waiting',1,'{}','b',NULL)
                    """);
            var buckets = new CouponTemplateBuckets(fixture.bucketMapper, fixture.templates, fixture.issues, fixture.tx, 8);
            fixture.ledger.attachTemplateBuckets(buckets);
            assertTrue(buckets.ensureProvisioned(803L));
            assertEquals(12, buckets.sumQuota(803L));
            assertEquals(4, buckets.sumIssued(803L));
            assertEquals(3, buckets.sumConfirmed(803L));
            assertEquals(1, fixture.ledger.confirm(803L, List.of(32L)));
            assertEquals(0, fixture.ledger.confirm(803L, List.of(32L)));
            assertEquals(4, buckets.sumConfirmed(803L));
            var incompatible = new CouponTemplateBuckets(fixture.bucketMapper, fixture.templates, fixture.issues, fixture.tx, 4);
            fixture.ledger.attachTemplateBuckets(incompatible);
            assertThrows(IllegalStateException.class, () -> fixture.ledger.acceptBucket(803L, 1, new Request(13, "drift", "c")));
            assertEquals(4, buckets.sumIssued(803L));
        }
    }

    @Test
    void exhaustedBuyerCannotTriggerBorrowAndAlreadyRefilledBucketIsRetried() throws Exception {
        try (var fixture = new IssueShardFixture(false)) {
            fixture.createTemplate(804L, 8);
            fixture.physical.get(0).update("UPDATE coupon_template SET per_user_limit=1 WHERE id=804");
            var buckets = new CouponTemplateBuckets(fixture.bucketMapper, fixture.templates, fixture.issues, fixture.tx, 8);
            fixture.ledger.attachTemplateBuckets(buckets);
            fixture.ledger.acceptBucket(804L, 1, new Request(9, "first", "c"));
            var denied = assertThrows(BizException.class,
                    () -> fixture.ledger.acceptBucket(804L, 1, new Request(9, "second", "c")));
            assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), denied.getCode());
            assertEquals(0, buckets.listBuckets(804L).get(1).remaining());
            assertTrue(buckets.transferQuota(804L, 2, 1, 1));
            var snapshot = buckets.listBuckets(804L);
            assertEquals(1, buckets.borrowForBucket(804L, 1, 1));
            assertEquals(snapshot, buckets.listBuckets(804L));
        }
    }

    @Test
    void stripedBucketsEliminateTemplateRowLocksAndPendingScansWhileConservingQuotaAndRollingBackFailures() throws Exception {
        var db = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;LOCK_TIMEOUT=5000", "sa", "");
        var registry = new SimpleMeterRegistry();
        try (var keeper = db.getConnection(); var ddl = keeper.createStatement()) {
            ddl.execute("CREATE TABLE coupon_template(id BIGINT PRIMARY KEY, merchant_id BIGINT, total INT, received INT, status INT,"
                    + "per_user_limit INT, valid_days INT, start_time TIMESTAMP, end_time TIMESTAMP, update_time TIMESTAMP)");
            ddl.execute("CREATE TABLE coupon_claim_issue(claim_id BIGINT PRIMARY KEY, template_id BIGINT, user_id BIGINT,"
                    + "merchant_id BIGINT, request_key VARCHAR(64), user_ordinal BIGINT, payload VARCHAR(4096),"
                    + "trace_id VARCHAR(64), attempts INT DEFAULT 0, delivered_at TIMESTAMP, retry_at TIMESTAMP,"
                    + "UNIQUE(template_id,user_id,request_key), UNIQUE(template_id,user_id,user_ordinal))");
            ddl.execute("CREATE TABLE coupon_template_bucket(template_id BIGINT NOT NULL, bucket_id INT NOT NULL,"
                    + "quota INT NOT NULL, issued INT NOT NULL DEFAULT 0, confirmed INT NOT NULL DEFAULT 0,"
                    + "PRIMARY KEY(template_id, bucket_id),"
                    + "CHECK(bucket_id >= 0 AND quota >= 0 AND issued >= 0 AND confirmed >= 0"
                    + " AND issued <= quota AND confirmed <= issued))");
            var jdbc = new JdbcTemplate(db);
            jdbc.update("INSERT INTO coupon_template VALUES(77, 10, 40, 0, ?, 2, 7, DATEADD('DAY',-1,NOW()), DATEADD('DAY',1,NOW()), NOW())",
                    CouponEnums.TEMPLATE_ACTIVE);

            var counter = new SqlCounter();
            var config = new MybatisConfiguration(new Environment("buckets", new SpringManagedTransactionFactory(), db));
            config.setMapUnderscoreToCamelCase(true);
            config.addMapper(CouponTemplateMapper.class);
            config.addMapper(CouponIssueMapper.class);
            config.addMapper(CouponTemplateBucketMapper.class);
            config.addInterceptor(counter);
            var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(config));
            var templates = session.getMapper(CouponTemplateMapper.class);
            var issues = session.getMapper(CouponIssueMapper.class);
            var bucketMapper = session.getMapper(CouponTemplateBucketMapper.class);
            var tx = new CouponIssueTransactions(new DataSourceTransactionManager(db));
            var buckets = new CouponTemplateBuckets(bucketMapper, templates, issues, tx, 8);
            var wallet = mock(CouponIssueWallet.class);
            var holds = mock(CouponIssueHolds.class);
            var ids = mock(IdGenerator.class);
            var seq = new AtomicLong(500);
            when(ids.nextId()).thenAnswer(call -> seq.incrementAndGet());
            doReturn((LongFunction<Integer>) buyer -> Math.floorMod(buyer, 8)).when(wallet).databases();

            var ledger = new CouponIssueLedger(templates, issues, wallet, holds,
                    new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules()),
                    tx, ids, new CouponIssueMetrics(registry), mock());
            ledger.attachTemplateBuckets(buckets);

            assertTrue(buckets.ensureProvisioned(77L));
            assertEquals(40L, buckets.sumQuota(77L));
            assertEquals(8, buckets.listBuckets(77L).size());

            var seenAvailable = new ArrayList<Long>();
            doAnswer(inv -> {
                seenAvailable.add(inv.getArgument(2, Long.class));
                return null;
            }).when(holds).reserveBatch(anyList(), anyInt(), anyLong());

            counter.reset();
            for (int b = 0; b < 8; b++) {
                var batch = new ArrayList<Request>();
                for (int k = 0; k < 5; k++) {
                    long uid = (long) k * 8 + b + 8;
                    batch.add(new Request(uid, "k-" + uid, "t-" + uid));
                }
                var outcomes = ledger.acceptBucketBatch(77L, b, batch);
                assertEquals(5, outcomes.size());
                assertTrue(outcomes.stream().allMatch(o -> o.acceptance() != null && o.acceptance().created()));
            }
            assertEquals(8, seenAvailable.size());
            assertTrue(seenAvailable.stream().allMatch(v -> v == 40L));
            assertEquals(0, counter.templateLocks.get());
            assertEquals(0, counter.pendingScans.get());
            assertEquals(0, counter.bucketLocks.get());
            assertEquals(8, counter.bucketUpdates.get());
            assertEquals(40L, buckets.sumIssued(77L));
            assertEquals(40, jdbc.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE template_id=77", Integer.class));

            var soldOut = ledger.acceptBucketBatch(77L, 0, List.of(new Request(800L, "over", "t-over")));
            assertEquals(ResultCode.COUPON_SOLD_OUT.getCode(), ((BizException) soldOut.get(0).failure()).getCode());
            assertEquals(1, counter.bucketLocks.get());

            tx.commit(() -> {
                assertEquals(1, templates.increaseTotal(77L, 8));
                buckets.distributeIncrease(77L, 8);
                return null;
            });
            assertEquals(48L, buckets.sumQuota(77L));

            assertTrue(buckets.transferQuota(77L, 1, 0, 1));
            assertEquals(48L, buckets.sumQuota(77L));
            assertFalse(buckets.transferQuota(77L, 1, 0, 1));

            doThrow(new IllegalStateException("redis hold unknown"))
                    .when(holds).reserveBatch(anyList(), anyInt(), anyLong());
            var failBatch = List.of(new Request(808L, "f1", "tf1"), new Request(816L, "f2", "tf2"));
            assertThrows(IllegalStateException.class, () -> ledger.acceptBucketBatch(77L, 0, failBatch));
            assertEquals(40L, buckets.sumIssued(77L));
            assertEquals(40, jdbc.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE template_id=77", Integer.class));
        } finally {
            registry.close();
        }
    }

    @Test
    void skewedTrafficAutoBorrowsAcrossBucketsAndConfirmsBucketAccountingExactly() throws Exception {
        var db = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;LOCK_TIMEOUT=5000", "sa", "");
        var registry = new SimpleMeterRegistry();
        try (var keeper = db.getConnection(); var ddl = keeper.createStatement()) {
            ddl.execute("CREATE TABLE coupon_template(id BIGINT PRIMARY KEY, merchant_id BIGINT, total INT, received INT, status INT,"
                    + "per_user_limit INT, valid_days INT, start_time TIMESTAMP, end_time TIMESTAMP, update_time TIMESTAMP)");
            ddl.execute("CREATE TABLE coupon_claim_issue(claim_id BIGINT PRIMARY KEY, template_id BIGINT, user_id BIGINT,"
                    + "merchant_id BIGINT, request_key VARCHAR(64), user_ordinal BIGINT, payload VARCHAR(4096),"
                    + "trace_id VARCHAR(64), attempts INT DEFAULT 0, delivered_at TIMESTAMP, retry_at TIMESTAMP,"
                    + "last_failure VARCHAR(64), accepted_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),"
                    + "UNIQUE(template_id,user_id,request_key), UNIQUE(template_id,user_id,user_ordinal))");
            ddl.execute("CREATE TABLE coupon_template_bucket(template_id BIGINT NOT NULL, bucket_id INT NOT NULL,"
                    + "quota INT NOT NULL, issued INT NOT NULL DEFAULT 0, confirmed INT NOT NULL DEFAULT 0,"
                    + "PRIMARY KEY(template_id, bucket_id),"
                    + "CHECK(bucket_id >= 0 AND quota >= 0 AND issued >= 0 AND confirmed >= 0"
                    + " AND issued <= quota AND confirmed <= issued))");
            var jdbc = new JdbcTemplate(db);
            jdbc.update("INSERT INTO coupon_template VALUES(88, 10, 24, 0, ?, 1, 7, DATEADD('DAY',-1,NOW()), DATEADD('DAY',1,NOW()), NOW())",
                    CouponEnums.TEMPLATE_ACTIVE);

            var counter = new SqlCounter();
            var config = new MybatisConfiguration(new Environment("skew", new SpringManagedTransactionFactory(), db));
            config.setMapUnderscoreToCamelCase(true);
            config.addMapper(CouponTemplateMapper.class);
            config.addMapper(CouponIssueMapper.class);
            config.addMapper(CouponTemplateBucketMapper.class);
            config.addInterceptor(counter);
            var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(config));
            var templates = session.getMapper(CouponTemplateMapper.class);
            var issues = session.getMapper(CouponIssueMapper.class);
            var bucketMapper = session.getMapper(CouponTemplateBucketMapper.class);
            var tx = new CouponIssueTransactions(new DataSourceTransactionManager(db));
            var buckets = new CouponTemplateBuckets(bucketMapper, templates, issues, tx, 8, true);
            var wallet = mock(CouponIssueWallet.class);
            var holds = mock(CouponIssueHolds.class);
            var ids = mock(IdGenerator.class);
            var seq = new AtomicLong(900);
            when(ids.nextId()).thenAnswer(call -> seq.incrementAndGet());
            doReturn((LongFunction<Integer>) buyer -> Math.floorMod(buyer, 8)).when(wallet).databases();

            var ledger = new CouponIssueLedger(templates, issues, wallet, holds,
                    new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules()),
                    tx, ids, new CouponIssueMetrics(registry), mock(), true);
            ledger.attachTemplateBuckets(buckets);
            assertTrue(buckets.ensureProvisioned(88L));
            assertTrue(ledger.hasStripedBuckets());

            counter.reset();
            var acceptedIssues = new ArrayList<CouponIssue>();
            var firstSkewBatch = new ArrayList<Request>();
            for (int i = 1; i <= 12; i++) {
                long uid = (long) i * 8L;
                firstSkewBatch.add(new Request(uid, "skew-" + i, "ts-" + i));
            }
            var firstOutcomes = ledger.acceptBucketBatch(88L, 0, firstSkewBatch);
            assertEquals(12, firstOutcomes.size());
            for (var outcome : firstOutcomes) {
                assertTrue(outcome.acceptance() != null && outcome.acceptance().created());
                acceptedIssues.add(outcome.acceptance().issue());
            }
            var secondSkewBatch = new ArrayList<Request>();
            for (int i = 13; i <= 25; i++) {
                long uid = (long) i * 8L;
                secondSkewBatch.add(new Request(uid, "skew-" + i, "ts-" + i));
            }
            var secondOutcomes = ledger.acceptBucketBatch(88L, 0, secondSkewBatch);
            assertEquals(13, secondOutcomes.size());
            long createdInSecond = secondOutcomes.stream()
                    .filter(o -> o.acceptance() != null && o.acceptance().created())
                    .peek(o -> acceptedIssues.add(o.acceptance().issue()))
                    .count();
            long soldOutInSecond = secondOutcomes.stream()
                    .filter(o -> o.failure() instanceof BizException biz
                            && biz.getCode() == ResultCode.COUPON_SOLD_OUT.getCode())
                    .count();
            assertEquals(12L, createdInSecond);
            assertEquals(1L, soldOutInSecond);
            assertEquals(0, counter.templateLocks.get());
            assertEquals(0, counter.pendingScans.get());
            assertEquals(24L, buckets.sumQuota(88L));
            assertEquals(24L, buckets.sumIssued(88L));
            assertEquals(24, acceptedIssues.size());

            counter.reset();
            assertEquals(10, ledger.confirmIssues(88L, acceptedIssues.subList(0, 10)));
            assertEquals(0, counter.bucketLocks.get());
            assertEquals(1, counter.bucketUpdates.get());
            assertEquals(10L, buckets.sumConfirmed(88L));
            assertEquals(10, jdbc.queryForObject("SELECT received FROM coupon_template WHERE id=88", Integer.class));

            counter.reset();
            var partialReplay = List.of(acceptedIssues.get(9), acceptedIssues.get(10));
            assertEquals(1, ledger.confirmIssues(88L, partialReplay));
            assertTrue(counter.bucketLocks.get() >= 1);
            assertTrue(counter.bucketUpdates.get() >= 1);
            assertEquals(11L, buckets.sumConfirmed(88L));
            assertEquals(11, jdbc.queryForObject("SELECT received FROM coupon_template WHERE id=88", Integer.class));

            counter.reset();
            assertEquals(13, ledger.confirmIssues(88L, acceptedIssues.subList(11, 24)));
            assertEquals(0, counter.bucketLocks.get());
            assertEquals(1, counter.bucketUpdates.get());
            assertEquals(24L, buckets.sumConfirmed(88L));
            assertEquals(24, jdbc.queryForObject("SELECT received FROM coupon_template WHERE id=88", Integer.class));
        } finally {
            registry.close();
        }
    }

    @Test
    void shardedFixtureRunsParallelStripedBucketsBidirectionalTransfersAndShardedBatchQuota() throws Exception {
        try (var fixture = new IssueShardFixture(false)) {
            fixture.createTemplate(801L, 32);
            var env = new MockEnvironment()
                    .withProperty("mall.coupon.issue.batch-quota-read", "true")
                    .withProperty("mall.coupon.issue.sharding-batch-quota-read", "true");
            env.setActiveProfiles("sharding");
            fixture.ledger.configureBatchQuota(env, fixture.counters);
            assertEquals(1.0, fixture.counters.get("mall.coupon.issue.batch_quota_read").gauge().value());

            var buckets = new CouponTemplateBuckets(fixture.bucketMapper, fixture.templates, fixture.issues, fixture.tx, 8);
            fixture.ledger.attachTemplateBuckets(buckets);
            var batcher = new CouponIssueBatcher(fixture.ledger, fixture.metrics, 32, 128, 2000);
            batcher.configureBucketCount(8);

            var entered = new CountDownLatch(2);
            var release = new CountDownLatch(1);
            doAnswer(inv -> {
                entered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
                return null;
            }).when(fixture.holds).reserve(org.mockito.ArgumentMatchers.any(CouponIssue.class), anyInt(), anyLong());

            var pool = Executors.newFixedThreadPool(4);
            try {
                Future<?> b0 = pool.submit(() -> batcher.accept(801L, 8L, "b0-u8", CouponClaimThrottledException::new));
                Future<?> b1 = pool.submit(() -> batcher.accept(801L, 9L, "b1-u9", CouponClaimThrottledException::new));
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertEquals(2, batcher.activeLaneCount());
                release.countDown();
                b0.get(5, TimeUnit.SECONDS);
                b1.get(5, TimeUnit.SECONDS);
                assertEquals(0, batcher.activeLaneCount());
                assertEquals(2L, buckets.sumIssued(801L));

                var t1 = pool.submit(() -> buckets.transferQuota(801L, 2, 3, 1));
                var t2 = pool.submit(() -> buckets.transferQuota(801L, 3, 2, 1));
                assertTrue(t1.get(5, TimeUnit.SECONDS));
                assertTrue(t2.get(5, TimeUnit.SECONDS));
                assertEquals(32L, buckets.sumQuota(801L));

                var skewB0 = new ArrayList<Request>();
                var skewB1 = new ArrayList<Request>();
                for (int i = 1; i <= 15; i++) {
                    skewB0.add(new Request((long) i * 8L + 80L, "sb0-" + i, "tb0-" + i));
                    skewB1.add(new Request((long) i * 8L + 81L, "sb1-" + i, "tb1-" + i));
                }
                var f0 = pool.submit(() -> fixture.ledger.acceptBucketBatch(801L, 0, skewB0));
                var f1 = pool.submit(() -> fixture.ledger.acceptBucketBatch(801L, 1, skewB1));
                var r0 = f0.get(5, TimeUnit.SECONDS);
                var r1 = f1.get(5, TimeUnit.SECONDS);
                assertTrue(r0.stream().allMatch(o -> o.acceptance() != null && o.acceptance().created()),
                        () -> "r0=" + r0 + " r1=" + r1);
                assertTrue(r1.stream().allMatch(o -> o.acceptance() != null && o.acceptance().created()),
                        () -> "r0=" + r0 + " r1=" + r1);
                assertEquals(32L, buckets.sumQuota(801L));
                assertEquals(32L, buckets.sumIssued(801L));
                var confirmedList = new ArrayList<CouponIssue>();
                r0.forEach(o -> confirmedList.add(o.acceptance().issue()));
                r1.forEach(o -> confirmedList.add(o.acceptance().issue()));
                assertEquals(30, fixture.ledger.confirmIssues(801L, confirmedList));
                assertEquals(30L, buckets.sumConfirmed(801L));
            } finally {
                release.countDown();
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            }

            fixture.createTemplate(802L, 16);
            fixture.ledger.attachTemplateBuckets(null);
            var shardedQuotaBatch = List.of(
                    new Request(1L, "sq-1", "t1"),
                    new Request(5L, "sq-5", "t5"));
            var shardedOutcomes = fixture.ledger.acceptBatch(802L, shardedQuotaBatch);
            assertEquals(2, shardedOutcomes.size());
            assertTrue(shardedOutcomes.stream().allMatch(o -> o.acceptance() != null && o.acceptance().created()));
            assertEquals(1.0, fixture.counters.get("mall.checkout.optimization.hits").tag("path", "batch_quota_read").counter().count());
        }
    }

    @Test
    void multiBucketConfirmUsesSingleBatchSqlAndSlowPathPreservesLockFreeFastPaths() throws Exception {
        var db = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;LOCK_TIMEOUT=5000", "sa", "");
        var registry = new SimpleMeterRegistry();
        try (var keeper = db.getConnection(); var ddl = keeper.createStatement()) {
            ddl.execute("CREATE TABLE coupon_template(id BIGINT PRIMARY KEY, merchant_id BIGINT, total INT, received INT, status INT,"
                    + "per_user_limit INT, valid_days INT, start_time TIMESTAMP, end_time TIMESTAMP, update_time TIMESTAMP)");
            ddl.execute("CREATE TABLE coupon_claim_issue(claim_id BIGINT PRIMARY KEY, template_id BIGINT, user_id BIGINT,"
                    + "merchant_id BIGINT, request_key VARCHAR(64), user_ordinal BIGINT, payload VARCHAR(4096),"
                    + "trace_id VARCHAR(64), attempts INT DEFAULT 0, accepted_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),"
                    + "delivered_at TIMESTAMP, retry_at TIMESTAMP, last_failure VARCHAR(48),"
                    + "UNIQUE(template_id,user_id,request_key), UNIQUE(template_id,user_id,user_ordinal))");
            ddl.execute("CREATE TABLE coupon_template_bucket(template_id BIGINT NOT NULL, bucket_id INT NOT NULL,"
                    + "quota INT NOT NULL, issued INT NOT NULL DEFAULT 0, confirmed INT NOT NULL DEFAULT 0,"
                    + "PRIMARY KEY(template_id, bucket_id),"
                    + "CHECK(bucket_id >= 0 AND quota >= 0 AND issued >= 0 AND confirmed >= 0"
                    + " AND issued <= quota AND confirmed <= issued))");
            var jdbc = new JdbcTemplate(db);
            jdbc.update("INSERT INTO coupon_template VALUES(805, 10, 16, 0, ?, 2, 7, DATEADD('DAY',-1,NOW()), DATEADD('DAY',1,NOW()), NOW())",
                    CouponEnums.TEMPLATE_ACTIVE);

            var counter = new SqlCounter();
            var config = new MybatisConfiguration(new Environment("batch-confirm", new SpringManagedTransactionFactory(), db));
            config.setMapUnderscoreToCamelCase(true);
            config.addInterceptor(counter);
            config.addMapper(CouponTemplateMapper.class);
            config.addMapper(CouponIssueMapper.class);
            config.addMapper(CouponTemplateBucketMapper.class);
            var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(config));
            var templates = session.getMapper(CouponTemplateMapper.class);
            var issues = session.getMapper(CouponIssueMapper.class);
            var bucketMapper = session.getMapper(CouponTemplateBucketMapper.class);
            var tx = new CouponIssueTransactions(new DataSourceTransactionManager(db));
            var buckets = new CouponTemplateBuckets(bucketMapper, templates, issues, tx, 8, true);
            var wallet = mock(CouponIssueWallet.class);
            when(wallet.counts(anyLong(), anyList())).thenReturn(Map.of());
            doReturn((LongFunction<Object>) user -> 0).when(wallet).databases();
            var holds = mock(CouponIssueHolds.class);
            var snapshots = new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules());
            var metrics = new CouponIssueMetrics(registry);
            var seq = new AtomicLong(8_050_000L);
            var ids = mock(IdGenerator.class);
            when(ids.nextId()).thenAnswer(inv -> seq.incrementAndGet());
            var ledger = new CouponIssueLedger(templates, issues, wallet, holds, snapshots, tx, ids, metrics, mock(), true);
            ledger.registerOptimisticConfirmGauge(registry);
            ledger.attachTemplateBuckets(buckets);
            assertTrue(buckets.ensureProvisioned(805L));

            counter.reset();
            var acrossBuckets = new ArrayList<CouponIssue>();
            for (int b = 0; b < 8; b++) {
                var out = ledger.acceptBucketBatch(805L, b, List.of(new Request(8L + b, "b-" + b, "tb-" + b)));
                assertTrue(out.get(0).acceptance().created());
                acrossBuckets.add(out.get(0).acceptance().issue());
            }
            assertEquals(0, counter.bucketLocks.get());
            assertEquals(8, counter.bucketUpdates.get());

            counter.reset();
            assertEquals(8, ledger.confirmIssues(805L, acrossBuckets));
            assertEquals(0, counter.bucketLocks.get());
            assertEquals(1, counter.bucketUpdates.get());
            assertEquals(8L, buckets.sumConfirmed(805L));
            assertEquals(0, ledger.confirmIssues(805L, acrossBuckets));
            assertThrows(IllegalStateException.class,
                    () -> tx.commit(() -> {
                        buckets.confirmByUsers(805L, List.of(8L, 9L));
                        return null;
                    }));

            counter.reset();
            var secondForExisting = ledger.acceptBucketBatch(805L, 0, List.of(new Request(8L, "b-0-second", "tb-0-2")));
            assertTrue(secondForExisting.get(0).acceptance().created());
            assertEquals(2L, secondForExisting.get(0).acceptance().issue().userOrdinal());
            assertEquals(0, counter.bucketLocks.get());

            counter.reset();
            var partialBorrow = ledger.acceptBucketBatch(805L, 0, List.of(
                    new Request(16L, "p2", "t2"),
                    new Request(24L, "p3", "t3")));
            assertTrue(partialBorrow.stream().allMatch(o -> o.acceptance() != null && o.acceptance().created()));
            assertEquals(4, counter.bucketLocks.get());
            assertEquals(11L, buckets.sumIssued(805L));

            jdbc.update("UPDATE coupon_template SET status=0 WHERE id=805");
            counter.reset();
            var closed = ledger.acceptBucketBatch(805L, 0, List.of(
                    new Request(8L, "b-0", "tb-0"),
                    new Request(48L, "p6", "t6")));
            assertFalse(closed.get(0).acceptance().created());
            assertEquals(ResultCode.COUPON_NOT_STARTED.getCode(), ((BizException) closed.get(1).failure()).getCode());
            assertEquals(1, counter.bucketLocks.get());
            assertEquals(11L, buckets.sumIssued(805L));
        } finally {
            registry.close();
        }
    }

    @Test
    void concurrentReplicaAdmissionsOnLastBucketSlotPreserveIdempotencyUserLimitAndNoSpuriousBorrow() throws Exception {
        var db = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;LOCK_TIMEOUT=5000", "sa", "");
        var registry = new SimpleMeterRegistry();
        try (var keeper = db.getConnection(); var ddl = keeper.createStatement()) {
            ddl.execute("CREATE TABLE coupon_template(id BIGINT PRIMARY KEY, merchant_id BIGINT, total INT, received INT, status INT,"
                    + "per_user_limit INT, valid_days INT, start_time TIMESTAMP, end_time TIMESTAMP, update_time TIMESTAMP)");
            ddl.execute("CREATE TABLE coupon_claim_issue(claim_id BIGINT PRIMARY KEY, template_id BIGINT, user_id BIGINT,"
                    + "merchant_id BIGINT, request_key VARCHAR(64), user_ordinal BIGINT, payload VARCHAR(4096),"
                    + "trace_id VARCHAR(64), attempts INT DEFAULT 0, delivered_at TIMESTAMP, retry_at TIMESTAMP,"
                    + "UNIQUE(template_id,user_id,request_key), UNIQUE(template_id,user_id,user_ordinal))");
            ddl.execute("CREATE TABLE coupon_template_bucket(template_id BIGINT NOT NULL, bucket_id INT NOT NULL,"
                    + "quota INT NOT NULL, issued INT NOT NULL DEFAULT 0, confirmed INT NOT NULL DEFAULT 0,"
                    + "PRIMARY KEY(template_id, bucket_id),"
                    + "CHECK(bucket_id >= 0 AND quota >= 0 AND issued >= 0 AND confirmed >= 0"
                    + " AND issued <= quota AND confirmed <= issued))");
            var jdbc = new JdbcTemplate(db);
            jdbc.update("INSERT INTO coupon_template VALUES(91, 10, 8, 0, ?, 1, 7, DATEADD('DAY',-1,NOW()), DATEADD('DAY',1,NOW()), NOW())",
                    CouponEnums.TEMPLATE_ACTIVE);
            jdbc.update("INSERT INTO coupon_template VALUES(92, 10, 24, 0, ?, 3, 7, DATEADD('DAY',-1,NOW()), DATEADD('DAY',1,NOW()), NOW())",
                    CouponEnums.TEMPLATE_ACTIVE);

            var config = new MybatisConfiguration(new Environment("replicas", new SpringManagedTransactionFactory(), db));
            config.setMapUnderscoreToCamelCase(true);
            config.addMapper(CouponTemplateMapper.class);
            config.addMapper(CouponIssueMapper.class);
            config.addMapper(CouponTemplateBucketMapper.class);
            var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(config));
            var templates = session.getMapper(CouponTemplateMapper.class);
            var realIssues = session.getMapper(CouponIssueMapper.class);
            var bucketMapper = session.getMapper(CouponTemplateBucketMapper.class);
            var tx = new CouponIssueTransactions(new DataSourceTransactionManager(db));
            var buckets = new CouponTemplateBuckets(bucketMapper, templates, realIssues, tx, 8, true);
            var wallet = mock(CouponIssueWallet.class);
            when(wallet.counts(anyLong(), anyList())).thenReturn(Map.of());
            doReturn((LongFunction<Object>) user -> 0).when(wallet).databases();
            var holds = mock(CouponIssueHolds.class);
            var snapshots = new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules());
            var metrics = new CouponIssueMetrics(registry);
            var seq = new AtomicLong(9_000_000L);
            var ids = mock(IdGenerator.class);
            when(ids.nextId()).thenAnswer(inv -> seq.incrementAndGet());

            var barrierRef = new AtomicReference<CyclicBarrier>();
            var armed = new AtomicBoolean();
            var issuesProxy = (CouponIssueMapper) Proxy.newProxyInstance(
                    CouponIssueMapper.class.getClassLoader(),
                    new Class<?>[]{CouponIssueMapper.class},
                    (proxy, method, args) -> {
                        Object result;
                        try {
                            result = method.invoke(realIssues, args);
                        } catch (InvocationTargetException wrapped) {
                            throw wrapped.getTargetException();
                        }
                        if ("requests".equals(method.getName()) && armed.get()) {
                            CyclicBarrier b = barrierRef.get();
                            if (b != null) {
                                b.await(5, TimeUnit.SECONDS);
                            }
                        }
                        return result;
                    });

            var replicaA = new CouponIssueLedger(templates, issuesProxy, wallet, holds, snapshots, tx, ids, metrics, null);
            var replicaB = new CouponIssueLedger(templates, issuesProxy, wallet, holds, snapshots, tx, ids, metrics, null);
            var replicaC = new CouponIssueLedger(templates, issuesProxy, wallet, holds, snapshots, tx, ids, metrics, null);
            replicaA.attachTemplateBuckets(buckets);
            replicaB.attachTemplateBuckets(buckets);
            replicaC.attachTemplateBuckets(buckets);
            assertTrue(buckets.ensureProvisioned(91L));
            assertTrue(buckets.ensureProvisioned(92L));

            var pool = Executors.newFixedThreadPool(3);
            try {
                barrierRef.set(new CyclicBarrier(2, () -> armed.set(false)));
                armed.set(true);
                var sameA = pool.submit(() -> replicaA.acceptBucketBatch(91L, 0, List.of(new Request(16L, "dup-key", "t1"))));
                var sameB = pool.submit(() -> replicaB.acceptBucketBatch(91L, 0, List.of(new Request(16L, "dup-key", "t2"))));
                var resSameA = sameA.get(5, TimeUnit.SECONDS).get(0).result();
                var resSameB = sameB.get(5, TimeUnit.SECONDS).get(0).result();
                assertEquals(resSameA.issue().claimId(), resSameB.issue().claimId());
                assertTrue(resSameA.created() != resSameB.created());
                assertEquals(1L, buckets.sumIssued(91L));
                assertEquals(1, buckets.listBuckets(91L).get(0).quota());

                barrierRef.set(new CyclicBarrier(2, () -> armed.set(false)));
                armed.set(true);
                var limA = pool.submit(() -> replicaA.acceptBucketBatch(91L, 1, List.of(new Request(17L, "k1", "t1"))));
                var limB = pool.submit(() -> replicaB.acceptBucketBatch(91L, 1, List.of(new Request(17L, "k2", "t2"))));
                var outLimA = limA.get(5, TimeUnit.SECONDS).get(0);
                var outLimB = limB.get(5, TimeUnit.SECONDS).get(0);
                long okCount = Stream.of(outLimA, outLimB)
                        .filter(o -> o.acceptance() != null && o.acceptance().created()).count();
                long deniedCount = Stream.of(outLimA, outLimB)
                        .filter(o -> o.failure() instanceof BizException biz
                                && biz.getCode() == ResultCode.COUPON_LIMIT_EXCEEDED.getCode()).count();
                assertEquals(1L, okCount);
                assertEquals(1L, deniedCount);
                assertEquals(2L, buckets.sumIssued(91L));
                assertEquals(1, buckets.listBuckets(91L).get(1).quota());

                barrierRef.set(new CyclicBarrier(3, () -> armed.set(false)));
                armed.set(true);
                var threeA = pool.submit(() -> replicaA.acceptBucketBatch(92L, 0, List.of(new Request(24L, "m1", "t1"))));
                var threeB = pool.submit(() -> replicaB.acceptBucketBatch(92L, 0, List.of(new Request(24L, "m2", "t2"))));
                var threeC = pool.submit(() -> replicaC.acceptBucketBatch(92L, 0, List.of(new Request(24L, "m3", "t3"))));
                var resThreeA = threeA.get(5, TimeUnit.SECONDS).get(0).result();
                var resThreeB = threeB.get(5, TimeUnit.SECONDS).get(0).result();
                var resThreeC = threeC.get(5, TimeUnit.SECONDS).get(0).result();
                assertTrue(resThreeA.created() && resThreeB.created() && resThreeC.created());
                assertEquals(Set.of(1L, 2L, 3L),
                        Set.of(resThreeA.issue().userOrdinal(), resThreeB.issue().userOrdinal(), resThreeC.issue().userOrdinal()));
                assertEquals(3L, buckets.sumIssued(92L));
            } finally {
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            }
        } finally {
            registry.close();
        }
    }

    @Test
    void optimisticBucketConfirmationUpdatesIssuesBeforeCreditingBucketAndSkipsBucketOnShortConfirm() {
        var registry = new SimpleMeterRegistry();
        try {
            var templates = mock(CouponTemplateMapper.class);
            var issues = mock(CouponIssueMapper.class);
            var bucketMapper = mock(CouponTemplateBucketMapper.class);
            var tx = mock(CouponIssueTransactions.class);
            when(tx.commit(org.mockito.ArgumentMatchers.any()))
                    .thenAnswer(call -> call.<java.util.function.Supplier<?>>getArgument(0).get());
            var buckets = new CouponTemplateBuckets(bucketMapper, templates, issues, tx, 2);
            var ledger = new CouponIssueLedger(templates, issues, mock(), mock(),
                    new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules()),
                    tx, mock(), new CouponIssueMetrics(registry), mock(), true);
            ledger.attachTemplateBuckets(buckets);
            var template = new com.mall.coupon.domain.entity.CouponTemplate();
            template.setId(55L);
            template.setTotal(10);
            template.setReceived(0);
            when(templates.findForPublish(55L)).thenReturn(template);
            when(bucketMapper.listBuckets(55L)).thenReturn(List.of(
                    new CouponTemplateBucketMapper.BucketRow(55L, 0, 5, 2, 0),
                    new CouponTemplateBucketMapper.BucketRow(55L, 1, 5, 0, 0)));
            when(templates.incrReceivedBy(55L, 2)).thenReturn(1);
            when(issues.confirm(55L, List.of(101L, 102L))).thenReturn(2);
            when(bucketMapper.confirmIssued(55L, 0, 2)).thenReturn(1);

            var pending = List.of(
                    new CouponIssue(101L, 55L, 2L, 1L, "k1", 1L, "{}", "t1", 0, false),
                    new CouponIssue(102L, 55L, 4L, 1L, "k2", 1L, "{}", "t2", 0, false));
            assertEquals(2, ledger.confirmIssues(55L, pending));
            var order = org.mockito.Mockito.inOrder(templates, issues, bucketMapper);
            order.verify(templates).incrReceivedBy(55L, 2);
            order.verify(issues).confirm(55L, List.of(101L, 102L));
            order.verify(bucketMapper).confirmIssued(55L, 0, 2);

            when(issues.confirm(55L, List.of(101L, 102L))).thenReturn(1);
            when(templates.lockForConfirmation(55L)).thenThrow(new IllegalStateException("retry locked"));
            var retry = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                    () -> ledger.confirmIssues(55L, pending));
            assertEquals("retry locked", retry.getMessage());
            order.verify(templates).incrReceivedBy(55L, 2);
            order.verify(issues).confirm(55L, List.of(101L, 102L));
            order.verify(templates).lockForConfirmation(55L);
            org.mockito.Mockito.verify(bucketMapper, org.mockito.Mockito.times(1)).confirmIssued(55L, 0, 2);
        } finally {
            registry.close();
        }
    }
}
