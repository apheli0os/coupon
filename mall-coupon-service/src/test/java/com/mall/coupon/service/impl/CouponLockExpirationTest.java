package com.mall.coupon.service.impl;

import com.mall.common.message.RefundCouponBinding;
import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.exception.GlobalExceptionHandler;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.controller.CouponSettlementInternalController;
import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import org.apache.ibatis.mapping.Environment;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.mall.coupon.domain.enums.CouponEnums.COUPON_EXPIRED;
import static com.mall.coupon.domain.enums.CouponEnums.COUPON_LOCKED;
import static com.mall.coupon.domain.enums.CouponEnums.COUPON_UNUSED;
import static com.mall.coupon.domain.enums.CouponEnums.COUPON_USED;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

public class CouponLockExpirationTest {

    private static final LocalDateTime PAST = LocalDateTime.of(2000, 1, 1, 0, 0);
    private static final LocalDateTime FUTURE = LocalDateTime.of(2099, 1, 1, 0, 0);
    private static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");

    @Test
    void httpTouchChecksOwnerAndMerchantThenCommitsOnlyTheRequestedCoupon() throws Exception {
        var db = new Fixture(h2());
        db.addCoupon(1, 7, PAST);
        db.addCoupon(2, 7, PAST);
        db.addCoupon(3, 8, PAST);
        var http = MockMvcBuilders.standaloneSetup(new CouponSettlementInternalController(db.service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();

        http.perform(lockPost(8, 9))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(ResultCode.COUPON_NOT_OWNED.getCode()));
        http.perform(lockPost(7, 3))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(ResultCode.COUPON_MERCHANT_MISMATCH.getCode()));
        assertEquals(COUPON_UNUSED, db.status(1));
        verifyNoInteractions(db.cache);

        doAnswer(call -> {
            assertEquals(COUPON_EXPIRED, db.status(1));
            return null;
        }).when(db.cache).evictUnusedCoupons(7L);
        for (int i = 0; i < 2; i++) {
            http.perform(lockPost(7, 9))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(ResultCode.COUPON_EXPIRED.getCode()));
        }
        assertEquals(COUPON_EXPIRED, db.status(1));
        assertEquals(COUPON_UNUSED, db.status(2));
        assertEquals(COUPON_UNUSED, db.status(3, 8));
        assertEquals(0, db.settlementCount());
        verify(db.cache).evictUnusedCoupons(7L);
    }

    @ParameterizedTest
    @ValueSource(ints = {COUPON_LOCKED, COUPON_USED})
    void staleUnusedReadCannotOverwriteACompetingWalletTransition(int status) {
        var db = new Fixture(h2());
        db.addCoupon(1, 7, PAST);
        doAnswer(call -> {
            var stale = db.coupons.selectForLock(1L, 7L, call.getArgument(2));
            db.independent.update("UPDATE user_coupon SET status = ?, order_id = 'winning-order' WHERE id = 1", status);
            return stale;
        }).when(db.wallet).selectForLock(eq(1L), eq(7L), any());

        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request("other-order"))).getCode());
        assertEquals(status, db.status(1));
        assertEquals("winning-order", db.coupons.selectByIdAndUser(1L, 7L).getOrderId());
        verify(db.wallet).expireUnusedCoupon(eq(1L), eq(7L), any());
        verifyNoInteractions(db.cache);
        assertEquals(0, db.settlementCount());
    }

    @Test
    void lockMissRollsBackItsSettlementBeforeTouchAndSurvivesCallerRollback() {
        var db = new Fixture(h2());
        db.addCoupon(1, 7, FUTURE);
        doAnswer(call -> {
            assertEquals(1, db.settlementCount());
            db.independent.update("UPDATE user_coupon SET expire_time = ? WHERE id = 1", PAST);
            return db.coupons.lockCoupon(1L, 7L, "late", call.getArgument(3));
        }).when(db.wallet).lockCoupon(eq(1L), eq(7L), eq("late"), any());
        db.transactions.executeWithoutResult(tx -> {
            assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                    assertThrows(BizException.class, () -> db.service.lockCoupon(request("late"))).getCode());
            assertEquals(COUPON_UNUSED, db.independent.queryForObject("SELECT status FROM user_coupon WHERE id = 1", Integer.class));
            verifyNoInteractions(db.cache);
            tx.setRollbackOnly();
        });

        assertEquals(COUPON_EXPIRED, db.status(1));
        assertEquals(0, db.settlementCount());
        assertNull(db.coupons.selectByIdAndUser(1L, 7L).getOrderId());
        verify(db.cache).evictUnusedCoupons(7L);
    }

    @Test
    void successfulLockAndCacheFollowTheOuterTransactionOutcome() {
        verifyOuterLockRollback(new Fixture(h2()));
    }

    @Test
    void preflightTouchWaitsForTheCallerToReleaseItsWalletLock() {
        var db = new Fixture(h2());
        db.addCoupon(1, 7, PAST);
        db.transactions.executeWithoutResult(tx -> {
            db.jdbc.queryForObject("SELECT id FROM user_coupon WHERE id = 1 FOR UPDATE", Long.class);
            assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                    assertThrows(BizException.class, () -> db.service.lockCoupon(request("expired-under-lock"))).getCode());
            assertEquals(COUPON_UNUSED, db.status(1));
            verifyNoInteractions(db.cache);
        });
        assertEquals(COUPON_EXPIRED, db.status(1));
        assertEquals(0, db.settlementCount());
        verify(db.cache).evictUnusedCoupons(7L);
    }

    private static void verifyOuterLockRollback(Fixture db) {
        db.addCoupon(6, 7, FUTURE);
        var request = request("caller-rollback", 6);
        db.transactions.executeWithoutResult(tx -> {
            db.service.lockCoupon(request);
            assertEquals(COUPON_LOCKED, db.status(6));
            assertEquals(1, db.settlementCount());
            verifyNoInteractions(db.cache);
            tx.setRollbackOnly();
        });
        assertEquals(COUPON_UNUSED, db.status(6));
        assertEquals(0, db.settlementCount());
        verifyNoInteractions(db.cache);
        db.transactions.executeWithoutResult(tx -> {
            db.service.lockCoupon(request);
            verifyNoInteractions(db.cache);
        });
        assertEquals(COUPON_LOCKED, db.status(6));
        assertEquals(1, db.settlementCount());
        verify(db.cache).evictUnusedCoupons(7L);
    }

    @Test
    void aPriorLockStillReplaysAndSettlesAfterTheDeadline() {
        var db = new Fixture(h2());
        db.addCoupon(1, 7, FUTURE);
        var original = db.service.lockCoupon(request("already-locked"));
        db.jdbc.update("UPDATE user_coupon SET expire_time = ? WHERE id = 1", PAST);
        assertEquals(original, db.service.lockCoupon(request("already-locked")));
        assertEquals(COUPON_LOCKED, db.status(1));
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request("different"))).getCode());
        db.service.settleByOrder("already-locked", 7L, 1L);
        assertEquals(COUPON_USED, db.status(1));
        assertEquals(original, db.service.lockCoupon(request("already-locked")));
        assertEquals(1, db.settlementCount());
        verify(db.cache, times(2)).evictUnusedCoupons(7L);
    }

    @Test
    void combinedPrefetchReadsMatchingCouponAndSettlementShardsOnReplay() throws Exception {
        var first = h2();
        var second = h2();
        try (var logical = localShards(first, second)) {
            verifyCombinedPrefetch(logical, second, Clock.system(SHANGHAI), true);
            var physical = new JdbcTemplate(second);
            assertEquals(1, physical.queryForObject("""
                    SELECT COUNT(*) FROM user_coupon_3 c JOIN coupon_settlement_3 s
                      ON s.user_coupon_id=c.id AND s.user_id=c.user_id
                    WHERE c.id=101 AND c.user_id=7 AND s.order_id='pf-sharded-new'
                    """, Integer.class));
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MALL_COUPON_EXPIRATION_MYSQL_PORT", matches = "[0-9]+")
    void mysqlTransactionsAndDeadlinesInSingleAndShardedDatabases() throws Exception {
        verifyMysql("127.0.0.1", Integer.parseInt(System.getenv("MALL_COUPON_EXPIRATION_MYSQL_PORT")),
                System.getenv("MALL_COUPON_EXPIRATION_MYSQL_PASSWORD"));
    }

    public static void verifyMysql(String host, int port, String password) throws Exception {
        String url = "jdbc:mysql://" + host + ":" + port + "/";
        String options = "?allowPublicKeyRetrieval=true&sslMode=DISABLED&sessionVariables=time_zone=%27%2B08%3A00%27";
        var admin = new JdbcTemplate(new DriverManagerDataSource(url + "mysql" + options, "root", password));
        String database = "coupon_touch_" + UUID.randomUUID().toString().replace("-", "");
        List<String> names = List.of(database, database + "_a", database + "_b");
        for (var name : names) {
            admin.execute("CREATE DATABASE " + name);
        }
        try {
            var source = new DriverManagerDataSource(url + database + options, "root", password);
            var db = new Fixture(source, source, Clock.system(SHANGHAI), true);
            verifyNativeDeadline(db, false);
            verifyPaidRefundAfterExpiry(db);
            verifyInFlightUpdate(db, database, source);
            verifyClockSkew(new Fixture(source, source, Clock.systemUTC(), false));
            verifyApplicationDeadline(source);
            verifyCombinedPrefetch(source, source, Clock.system(SHANGHAI), false);

            var first = new DriverManagerDataSource(url + names.get(1) + options, "root", password);
            var second = new DriverManagerDataSource(url + names.get(2) + options, "root", password);
            try (var logical = localShards(first, second)) {
                var sharded = new Fixture(logical, second, Clock.system(SHANGHAI), false);
                sharded.addCoupon(1, 8, PAST);
                verifyNativeDeadline(sharded, true);
                verifyShardedReplaysAndRollback(sharded);
                verifyCombinedPrefetch(logical, second, Clock.system(SHANGHAI), true);
                var physical = new JdbcTemplate(second);
                assertEquals(COUPON_EXPIRED, physical.queryForObject(
                        "SELECT status FROM user_coupon_3 WHERE id = 1 AND user_id = 7", Integer.class));
                assertEquals(0, physical.queryForObject(
                        "SELECT COUNT(*) FROM coupon_settlement_3 WHERE order_id = 'boundary'", Integer.class));
                assertEquals(1, physical.queryForObject(
                        "SELECT COUNT(*) FROM coupon_settlement_3 WHERE order_id = 'pf-sharded-new'", Integer.class));
                assertEquals(COUPON_UNUSED, new JdbcTemplate(first).queryForObject(
                        "SELECT status FROM user_coupon_0 WHERE id = 1 AND user_id = 8", Integer.class));
                assertEquals(COUPON_UNUSED, new JdbcTemplate(first).queryForObject(
                        "SELECT status FROM user_coupon_0 WHERE id = 104 AND user_id = 8", Integer.class));
            }
        } finally {
            for (var name : names) {
                admin.execute("DROP DATABASE " + name);
            }
        }
    }

    private static void verifyNativeDeadline(Fixture db, boolean withinCallerTransaction) {
        var deadline = LocalDateTime.now(SHANGHAI).plusSeconds(5).truncatedTo(ChronoUnit.SECONDS);
        db.addCoupon(1, 7, deadline);
        doAnswer(call -> {
            assertEquals(1, db.settlementCount());
            assertFalse(db.coupons.selectForLock(1L, 7L, LocalDateTime.now(SHANGHAI)).isDeadlineReached());
            await().atMost(Duration.ofSeconds(8)).until(() -> !LocalDateTime.now(SHANGHAI).isBefore(deadline));
            if (!withinCallerTransaction) {
                db.jdbc.update("SET timestamp = ?", deadline.atZone(SHANGHAI).toEpochSecond());
                assertEquals(0, db.jdbc.queryForObject(
                        "SELECT TIMESTAMPDIFF(SECOND, NOW(), expire_time) FROM user_coupon WHERE id = 1", Integer.class));
            }
            int affected = db.coupons.lockCoupon(1L, 7L, "boundary", call.getArgument(3));
            assertEquals(0, affected);
            return affected;
        }).when(db.wallet).lockCoupon(eq(1L), eq(7L), eq("boundary"), any());
        doAnswer(call -> {
            assertEquals(0, db.settlementCount());
            LocalDateTime cutoff = call.getArgument(2);
            assertTrue(db.coupons.selectForLock(1L, 7L, cutoff).isDeadlineReached());
            return db.coupons.expireUnusedCoupon(1L, 7L, cutoff);
        }).when(db.wallet).expireUnusedCoupon(eq(1L), eq(7L), any());

        Runnable reject = () -> assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request("boundary"))).getCode());
        if (withinCallerTransaction) {
            db.transactions.executeWithoutResult(tx -> {
                reject.run();
                assertEquals(1, db.settlementCount());
                verifyNoInteractions(db.cache);
                tx.setRollbackOnly();
            });
        } else {
            reject.run();
        }
        assertEquals(COUPON_EXPIRED, db.status(1));
        assertEquals(0, db.settlementCount());
        verify(db.cache).evictUnusedCoupons(7L);
    }

    private static void verifyInFlightUpdate(Fixture db, String database, DataSource source) throws Exception {
        var deadline = LocalDateTime.now(SHANGHAI).plusSeconds(7).truncatedTo(ChronoUnit.SECONDS);
        db.addCoupon(3, 7, deadline);
        var worker = Executors.newSingleThreadExecutor();
        try (var blocker = source.getConnection();
             var lockRow = blocker.prepareStatement("SELECT id FROM user_coupon WHERE id = 3 FOR UPDATE")) {
            blocker.setAutoCommit(false);
            try (var lockedRow = lockRow.executeQuery()) {
                assertTrue(lockedRow.next());
                var result = worker.submit(() -> db.service.lockCoupon(request("issued-before-deadline", 3)));
                await().atMost(Duration.ofSeconds(5)).until(() -> db.jdbc.queryForObject("""
                        SELECT COUNT(*) FROM performance_schema.data_lock_waits waits
                        JOIN performance_schema.data_locks locks ON waits.REQUESTING_ENGINE_LOCK_ID = locks.ENGINE_LOCK_ID
                        WHERE locks.OBJECT_SCHEMA = ? AND locks.OBJECT_NAME = 'user_coupon'
                        """, Integer.class, database) > 0);
                assertTrue(LocalDateTime.now(SHANGHAI).isBefore(deadline));
                await().atMost(Duration.ofSeconds(8)).until(() -> !LocalDateTime.now(SHANGHAI).isBefore(deadline));
                assertFalse(result.isDone());
                blocker.commit();
                assertEquals(3L, result.get(10, TimeUnit.SECONDS).getUserCouponId());
            }
        } finally {
            worker.shutdownNow();
        }
        assertEquals(COUPON_LOCKED, db.status(3));
        assertEquals(3L, db.service.lockCoupon(request("issued-before-deadline", 3)).getUserCouponId());
    }

    private static void verifyClockSkew(Fixture db) {
        assertEquals("+08:00", db.jdbc.queryForObject("SELECT @@time_zone", String.class));
        var utcNow = LocalDateTime.now(Clock.systemUTC());
        db.addCoupon(4, 7, utcNow.plusHours(4));
        db.addCoupon(5, 7, utcNow.minusMinutes(1));
        assertEquals(ResultCode.COUPON_LOCKED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request("ahead-database", 4))).getCode());
        assertEquals(COUPON_UNUSED, db.status(4));
        verify(db.wallet, never()).expireUnusedCoupon(eq(4L), eq(7L), any());
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request("expired-in-utc", 5))).getCode());
        assertEquals(COUPON_EXPIRED, db.status(5));
    }

    private static void verifyApplicationDeadline(DataSource source) {
        ZoneId auckland = ZoneId.of("Pacific/Auckland");
        var deadline = LocalDateTime.now(auckland).plusHours(1).truncatedTo(ChronoUnit.SECONDS);
        Instant cutoff = deadline.atZone(auckland).toInstant();
        var now = new AtomicReference<>(cutoff.minusSeconds(1));
        var clock = mock(Clock.class);
        when(clock.getZone()).thenReturn(auckland);
        when(clock.instant()).thenAnswer(call -> now.get());
        var db = new Fixture(source, source, clock, false);
        db.addCoupon(7, 7, deadline);
        int previousSettlements = db.settlementCount();
        doAnswer(call -> {
            int rows = db.settlementRows.insert(call.getArgument(0, CouponSettlement.class));
            assertEquals(1, rows);
            assertEquals(previousSettlements + 1, db.settlementCount());
            assertEquals(1, db.jdbc.queryForObject(
                    "SELECT expire_time > NOW() FROM user_coupon WHERE id = 7 AND user_id = 7", Integer.class));
            assertEquals(deadline.minusSeconds(1), LocalDateTime.now(clock));
            now.set(cutoff);
            return rows;
        }).when(db.settlementWrites).insert(any(CouponSettlement.class));

        String order = "ahead-application";
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request(order, 7))).getCode());
        verify(db.wallet).lockCoupon(7L, 7L, order, deadline);
        assertEquals(COUPON_EXPIRED, db.status(7));
        assertNull(db.coupons.selectByIdAndUser(7L, 7L).getOrderId());
        assertNull(db.settlementRows.selectByOrderAndCoupon(7L, order, 7L));
        assertEquals(previousSettlements, db.settlementCount());
        verify(db.cache).evictUnusedCoupons(7L);
    }

    private static void verifyShardedReplaysAndRollback(Fixture db) {
        db.addCoupon(6, 7, FUTURE);
        var request = request("sharded-valid", 6);
        db.transactions.executeWithoutResult(tx -> {
            db.service.lockCoupon(request);
            assertEquals(COUPON_LOCKED, db.status(6));
            tx.setRollbackOnly();
        });
        assertEquals(0, db.settlementCount());
        assertEquals(COUPON_UNUSED, db.status(6));
        var locked = db.service.lockCoupon(request);
        db.jdbc.update("UPDATE user_coupon SET expire_time = ? WHERE id = 6 AND user_id = 7", PAST);
        assertEquals(locked, db.service.lockCoupon(request));
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request("another-order", 6))).getCode());
        assertEquals(COUPON_LOCKED, db.status(6));
        assertEquals(1, db.settlementCount());
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request("boundary"))).getCode());
        verify(db.cache, times(2)).evictUnusedCoupons(7L);
    }

    private static ShardingSphereDataSource localShards(DataSource first, DataSource second) throws Exception {
        createShards(first);
        createShards(second);
        String yaml = new ClassPathResource("sharding.yaml").getContentAsString(StandardCharsets.UTF_8);
        String rules = yaml.substring(yaml.indexOf("rules:")).replace("  - !SHARDING",
                "  - !TRANSACTION\n    defaultType: LOCAL\n  - !SHARDING");
        return (ShardingSphereDataSource) YamlShardingSphereDataSourceFactory.createDataSource(
                Map.of("ds0", first, "ds1", second), rules.getBytes(StandardCharsets.UTF_8));
    }

    private static void verifyCombinedPrefetch(
            DataSource source, DataSource independentSource, Clock clock, boolean sharded) {
        var db = new Fixture(source, independentSource, clock, false, true);
        String newOrder = sharded ? "pf-sharded-new" : "PF-SINGLE-NEW";
        String expiredOrder = sharded ? "pf-sharded-expired" : "pf-single-expired";
        String danglingOrder = sharded ? "pf-sharded-dangling" : "pf-single-dangling";
        String outerOrder = sharded ? "pf-sharded-outer" : "pf-single-outer";
        db.addCoupon(101, 7, FUTURE);
        db.addCoupon(102, 7, PAST);
        db.addCoupon(104, 8, FUTURE);
        db.addCoupon(105, 7, FUTURE);
        LocalDateTime now = LocalDateTime.now(clock);
        db.jdbc.update("""
                INSERT INTO coupon_settlement (
                  id, user_id, order_id, user_coupon_id, template_id, issuer_merchant_id, order_merchant_id,
                  status, order_amount, discount_amount, pay_amount, lock_time, create_time, update_time
                ) VALUES (9103, 7, ?, 103, 1, 9, 9, 0, 100.00, 10.00, 90.00, ?, ?, ?)
                """, danglingOrder, now, now, now);

        clearInvocations(db.settlementWrites, db.wallet);
        var locked = db.service.lockCoupon(request(newOrder, 101));
        verify(db.settlementWrites, times(1)).selectLockPrefetch(eq(7L), eq(newOrder), eq(101L), any());
        verify(db.settlementWrites, never()).selectByOrderAndCoupon(7L, newOrder, 101L);
        verify(db.wallet, never()).selectForLock(eq(101L), eq(7L), any());
        verify(db.wallet, never()).selectByIdAndUser(101L, 7L);

        db.jdbc.update("UPDATE user_coupon SET expire_time = ? WHERE id = 101 AND user_id = 7", PAST);
        clearInvocations(db.settlementWrites, db.wallet);
        assertEquals(locked, db.service.lockCoupon(request(newOrder, 101)));
        verify(db.settlementWrites, times(1)).selectLockPrefetch(eq(7L), eq(newOrder), eq(101L), any());
        verify(db.settlementWrites, never()).selectByOrderAndCoupon(7L, newOrder, 101L);
        verify(db.wallet, never()).selectForLock(eq(101L), eq(7L), any());
        verify(db.wallet, never()).selectByIdAndUser(101L, 7L);

        if (!sharded) {
            String lowerOrder = newOrder.toLowerCase(Locale.ROOT);
            clearInvocations(db.settlementWrites, db.wallet);
            assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                    assertThrows(BizException.class, () -> db.service.lockCoupon(request(lowerOrder, 101))).getCode());
            verify(db.settlementWrites, times(1)).selectLockPrefetch(eq(7L), eq(lowerOrder), eq(101L), any());
        }

        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request(expiredOrder, 102))).getCode());
        assertEquals(COUPON_EXPIRED, db.status(102));

        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request(danglingOrder, 103))).getCode());
        assertEquals(ResultCode.COUPON_NOT_OWNED.getCode(),
                assertThrows(BizException.class, () -> db.service.lockCoupon(request("pf-other-owner", 104))).getCode());

        db.transactions.executeWithoutResult(tx -> {
            db.service.lockCoupon(request(outerOrder, 105));
            assertEquals(COUPON_LOCKED, db.status(105));
            tx.setRollbackOnly();
        });
        assertEquals(COUPON_UNUSED, db.status(105));
        assertEquals(0, db.jdbc.queryForObject(
                "SELECT COUNT(*) FROM coupon_settlement WHERE user_id = 7 AND order_id = ?", Integer.class, outerOrder));
        db.transactions.executeWithoutResult(tx -> db.service.lockCoupon(request(outerOrder, 105)));
        assertEquals(COUPON_LOCKED, db.status(105));
        assertEquals(1, db.jdbc.queryForObject(
                "SELECT COUNT(*) FROM coupon_settlement WHERE user_id = 7 AND order_id = ?", Integer.class, outerOrder));
    }

    private static void verifyPaidRefundAfterExpiry(Fixture db) {
        db.addCoupon(2, 7, FUTURE);
        var request = request("paid", 2);
        var locked = db.service.lockCoupon(request);
        db.jdbc.update("UPDATE user_coupon SET expire_time = ? WHERE id = 2", PAST);
        db.service.settleByOrder("paid", 7L, 2L);
        assertEquals(locked, db.service.lockCoupon(request));
        db.service.refundPaidOrder(7L, "paid", "refund", RefundCouponBinding.bound(2L));
        assertEquals(COUPON_EXPIRED, db.status(2));
        assertNull(db.coupons.selectByIdAndUser(2L, 7L).getOrderId());
        verify(db.cache).evictRefundWallet(7L);
    }

    private static DriverManagerDataSource h2() {
        return new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID()
                + ";MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false", "sa", "");
    }

    private static CouponLockRequest request(String order) {
        return request(order, 1);
    }

    private static CouponLockRequest request(String order, long couponId) {
        var request = new CouponLockRequest();
        request.setOrderId(order);
        request.setUserId(7L);
        request.setUserCouponId(couponId);
        request.setMerchantId(9L);
        request.setOrderAmount(new BigDecimal("100.00"));
        return request;
    }

    private static MockHttpServletRequestBuilder lockPost(long user, long merchant) {
        String body = """
                {"orderId":"expired-order","userCouponId":1,"orderAmount":100,"userId":%d,"merchantId":%d}
                """.formatted(user, merchant);
        return post("/api/coupon/internal/settlement/lock").contentType(APPLICATION_JSON).accept(APPLICATION_JSON).content(body);
    }

    private static void createShards(DataSource source) {
        var jdbc = new JdbcTemplate(source);
        for (int shard = 0; shard < 4; shard++) {
            createTables(jdbc, "_" + shard);
        }
        jdbc.execute("CREATE TABLE coupon_template (id BIGINT)");
        jdbc.execute("CREATE TABLE coupon_claim_issue (claim_id BIGINT PRIMARY KEY)");
        jdbc.execute("CREATE TABLE coupon_stock_operation (operation_id VARCHAR(36) PRIMARY KEY)");
        jdbc.execute("CREATE TABLE coupon_template_audit_log (id BIGINT)");
        jdbc.execute("CREATE TABLE coupon_merchant_account (user_id BIGINT)");
    }

    private static void createTables(JdbcTemplate jdbc, String suffix) {
        jdbc.execute("""
                CREATE TABLE user_coupon%s (
                  id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, template_id BIGINT NOT NULL, merchant_id BIGINT,
                  coupon_name VARCHAR(128), type INT, discount_value DECIMAL(12,2), max_discount_amount DECIMAL(12,2),
                  threshold DECIMAL(12,2), target INT, product_code VARCHAR(64), status INT NOT NULL,
                  order_id VARCHAR(64), use_time DATETIME, expire_time DATETIME NOT NULL, create_time DATETIME, update_time DATETIME
                )
                """.formatted(suffix));
        jdbc.execute("""
                CREATE TABLE coupon_settlement%s (
                  id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, order_id VARCHAR(64) NOT NULL,
                  user_coupon_id BIGINT NOT NULL, template_id BIGINT NOT NULL,
                  issuer_merchant_id BIGINT, order_merchant_id BIGINT, status INT NOT NULL, refund_id VARCHAR(96),
                  order_amount DECIMAL(12,2), discount_amount DECIMAL(12,2), pay_amount DECIMAL(12,2),
                  lock_time DATETIME, settle_time DATETIME, create_time DATETIME, update_time DATETIME,
                  UNIQUE (order_id, user_coupon_id)
                )
                """.formatted(suffix));
    }

    private static final class Fixture {
        private final JdbcTemplate jdbc;
        private final JdbcTemplate independent;
        private final TransactionTemplate transactions;
        private final UserCouponMapper coupons;
        private final UserCouponMapper wallet;
        private final CouponSettlementMapper settlementRows;
        private final CouponSettlementMapper settlementWrites;
        private final UserCouponCacheService cache = mock(UserCouponCacheService.class);
        private final CouponSettlementServiceImpl service;

        Fixture(DriverManagerDataSource source) {
            this(source, new DriverManagerDataSource(source.getUrl(), source.getUsername(), source.getPassword()),
                    Clock.systemDefaultZone(), true);
        }

        Fixture(DataSource source, DataSource independentSource, Clock clock, boolean initializeTables) {
            this(source, independentSource, clock, initializeTables, false);
        }

        Fixture(DataSource source, DataSource independentSource, Clock clock,
                boolean initializeTables, boolean combinedPrefetchEnabled) {
            jdbc = new JdbcTemplate(source);
            independent = new JdbcTemplate(independentSource);
            if (initializeTables) {
                createTables(jdbc, "");
            }
            var configuration = new MybatisConfiguration(new Environment("lock", new SpringManagedTransactionFactory(), source));
            configuration.setMapUnderscoreToCamelCase(true);
            configuration.addMapper(UserCouponMapper.class);
            configuration.addMapper(CouponSettlementMapper.class);
            var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(configuration));
            coupons = session.getMapper(UserCouponMapper.class);
            wallet = mock(UserCouponMapper.class, delegatesTo(coupons));
            settlementRows = session.getMapper(CouponSettlementMapper.class);
            settlementWrites = mock(CouponSettlementMapper.class, delegatesTo(settlementRows));
            transactions = new TransactionTemplate(new DataSourceTransactionManager(source));
            var ids = mock(IdGenerator.class);
            var nextId = new AtomicLong(shardedOrBaseId(combinedPrefetchEnabled));
            when(ids.nextId()).thenAnswer(call -> nextId.incrementAndGet());
            service = new CouponSettlementServiceImpl(settlementWrites, wallet, ids, transactions,
                    mock(OrderFeignClient.class), cache, clock, null, combinedPrefetchEnabled);
        }

        private static long shardedOrBaseId(boolean combinedPrefetchEnabled) {
            return combinedPrefetchEnabled ? 10000L : 0L;
        }

        void addCoupon(long id, long user, LocalDateTime deadline) {
            jdbc.update("""
                    INSERT INTO user_coupon (id,user_id,template_id,merchant_id,type,discount_value,status,expire_time)
                    VALUES (?, ?, 1, 9, 1, 10, 0, ?)
                    """, id, user, deadline);
        }

        int status(long id) {
            return status(id, 7);
        }

        int status(long id, long user) {
            return jdbc.queryForObject("SELECT status FROM user_coupon WHERE id = ? AND user_id = ?", Integer.class, id, user);
        }

        int settlementCount() {
            return jdbc.queryForObject("SELECT COUNT(*) FROM coupon_settlement WHERE user_id = 7", Integer.class);
        }
    }
}
