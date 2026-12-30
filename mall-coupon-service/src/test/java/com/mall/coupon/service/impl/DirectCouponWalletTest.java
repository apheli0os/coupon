package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import com.mall.coupon.service.impl.CouponIssueLedger.Outcome;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class DirectCouponWalletTest {
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final UserCouponCacheService cache = mock();
    private final IdGenerator ids = mock();
    private final HikariDataSource source = mock();
    private final AtomicLong sequence = new AtomicLong(100);
    private final JdbcTemplate jdbc = new JdbcTemplate(source);
    private final DriverManagerDataSource database = new DriverManagerDataSource(
            "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_UPPER=false;LOCK_TIMEOUT=5000", "sa", "");
    private final CouponIssueTransactions transactions = new CouponIssueTransactions(new DataSourceTransactionManager(source));
    private final LocalDateTime now = LocalDateTime.now().withNano(0);
    private Connection keeper;
    private DirectCouponWallet wallet;

    @BeforeEach
    void createDatabase() throws SQLException {
        keeper = database.getConnection();
        when(source.getConnection()).thenAnswer(call -> database.getConnection());
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://127.0.0.1:3306/mall_coupon");
        when(ids.nextId()).thenAnswer(call -> sequence.incrementAndGet());
        jdbc.execute("CREATE TABLE coupon_template(id BIGINT PRIMARY KEY,direct_wallet TINYINT NOT NULL,merchant_id BIGINT,"
                + "name VARCHAR(128),type INT,discount_value DECIMAL(12,2),max_discount_amount DECIMAL(12,2),threshold DECIMAL(12,2),"
                + "target INT,product_code VARCHAR(64),total INT,received INT,per_user_limit INT,valid_days INT,"
                + "start_time TIMESTAMP,end_time TIMESTAMP,status INT,update_time TIMESTAMP)");
        jdbc.execute("CREATE TABLE user_coupon(id BIGINT PRIMARY KEY,user_id BIGINT NOT NULL,template_id BIGINT NOT NULL,"
                + "merchant_id BIGINT,request_key VARCHAR(64) NOT NULL,coupon_name VARCHAR(128),type INT,discount_value DECIMAL(12,2),"
                + "max_discount_amount DECIMAL(12,2),threshold DECIMAL(12,2),target INT,product_code VARCHAR(64),status INT,"
                + "expire_time TIMESTAMP,create_time TIMESTAMP,update_time TIMESTAMP,UNIQUE(template_id,user_id,request_key))");
        jdbc.update("INSERT INTO coupon_template VALUES (42,1,91,'sample',2,0.85,18.00,120.00,1,'item',10,0,2,7,?,?,1,?)",
                now.minusDays(1), now.plusDays(2), now);
        wallet = new DirectCouponWallet(source, transactions, ids, cache, meters);
    }

    @AfterEach
    void close() throws SQLException {
        if (keeper != null) {
            keeper.close();
        }
        meters.close();
    }

    @Test
    void mixedBatchConsumesOnlyNewIdentitiesAndReplaysAfterClosure() {
        var requests = LongStream.rangeClosed(1, 10).mapToObj(user -> req(user, "K1")).toList();
        wallet.accept(42L, requests.subList(0, 3));
        var batch = wallet.accept(42L, requests);
        assertEquals(7, batch.stream().filter(o -> o.result().created()).count());
        for (int i = 0; i < requests.size(); i++) {
            var result = batch.get(i).result();
            assertEquals(i >= 3, result.created());
            assertEquals(101L + i, result.issue().claimId());
            assertEquals(i + 1L, result.issue().userId());
            assertEquals(CouponClaimReceipt.of(101L + i, true), result.issue().receipt());
        }
        jdbc.update("UPDATE coupon_template SET status=2");
        assertTrue(wallet.accept(42L, requests).stream().noneMatch(o -> o.result().created()));
        assertFailure(ResultCode.COUPON_ENDED, single(req(12, "K1")));
        checkDatabase(10);
        assertMeters(10, 2);
        verify(cache).evictIssuedWallets(List.of(1L, 2L, 3L));
        verify(cache).evictIssuedWallets(List.of(4L, 5L, 6L, 7L, 8L, 9L, 10L));
    }

    @Test
    void duplicateKeysShareOneGrantAndUsedOrExpiredCouponsStillCount() {
        var request = req(7, "ab");
        var batch = wallet.accept(42L, List.of(request, req(7, "ab"), req(7, "AB"), req(7, "third")));
        assertTrue(batch.get(0).result().created());
        assertEquals(batch.get(0).result().issue().claimId(), batch.get(1).result().issue().claimId());
        assertFalse(batch.get(1).result().created());
        assertTrue(batch.get(2).result().created());
        assertFailure(ResultCode.COUPON_LIMIT_EXCEEDED, batch.get(3));
        verify(cache).evictIssuedWallets(List.of(7L));
        jdbc.update("UPDATE user_coupon SET status=CASE WHEN request_key='ab' THEN 1 ELSE 2 END");
        assertFalse(single(request).result().created());
        assertFailure(ResultCode.COUPON_LIMIT_EXCEEDED, single(req(7, "third")));
        assertEquals(CouponClaimReceipt.of(101, true), wallet.lookup(42, 7, "ab"));
        assertEquals(CouponClaimReceipt.of(102, true), wallet.lookup(42, 7, "AB"));
        assertNull(wallet.lookup(43, 7, "ab"));
        assertNull(wallet.lookup(42, 8, "ab"));
        assertNull(wallet.lookup(42, 7, "third"));
        checkDatabase(2);
        assertMeters(2, 1);
    }

    @Test
    void templateSnapshotAndExpirySurviveTheCommitAndInvalidationFailure() {
        doAnswer(call -> {
            assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
            checkDatabase(1);
            throw new IllegalStateException("cache unavailable");
        }).when(cache).evictIssuedWallets(List.of(1L));
        var first = single(req(1, "test")).result();
        assertTrue(first.created());
        assertTrue(first.issue().delivered());
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM user_coupon WHERE id=101 AND template_id=42 AND user_id=1 "
                + "AND merchant_id=91 AND coupon_name='sample' AND type=2 AND discount_value=? AND max_discount_amount=18 "
                + "AND threshold=120 AND target=1 AND product_code='item' AND status=0 AND expire_time=? AND create_time=update_time",
                Integer.class, new BigDecimal("0.85"), now.plusDays(2)));
        assertEquals(1, meters.counter("mall.coupon.direct.wallet.eviction.failures").count());
        assertFalse(single(req(1, "test")).result().created());
        assertMeters(1, 1);
    }

    @Test
    void partialTailAndRollbackKeepCountsAndCacheAligned() {
        jdbc.update("UPDATE coupon_template SET total=2");
        when(ids.nextId()).thenReturn(10L, 10L, 11L, 12L);
        var requests = List.of(req(11, "K"), req(12, "K"), req(13, "K"));
        assertThrows(DataIntegrityViolationException.class, () -> wallet.accept(42L, requests));
        checkDatabase(0);
        assertMeters(0, 0);
        verifyNoInteractions(cache);
        var outcomes = wallet.accept(42L, requests);
        assertEquals(11L, outcomes.get(0).result().issue().claimId());
        assertEquals(12L, outcomes.get(1).result().issue().claimId());
        assertFailure(ResultCode.COUPON_SOLD_OUT, outcomes.get(2));
        assertFalse(single(requests.get(1)).result().created());
        checkDatabase(2);
        assertMeters(2, 1);
    }

    @Test
    void failedCommitAcknowledgementIsRecoveredFromTheOriginalWalletRow() {
        var uncertain = new DataSourceTransactionManager(source) {
            @Override
            protected void doCommit(DefaultTransactionStatus status) {
                super.doCommit(status);
                throw new TransactionSystemException("commit reply lost");
            }
        };
        var initial = new DirectCouponWallet(source, new CouponIssueTransactions(uncertain), ids, cache, meters);
        var request = req(1, "K");
        assertThrows(TransactionSystemException.class, () -> initial.accept(42, List.of(request)));
        assertEquals(CouponClaimReceipt.of(101, true), wallet.lookup(42, 1, "K"));
        assertFalse(single(request).result().created());
        checkDatabase(1);
        assertMeters(0, 0);
    }

    @Test
    void competingTransactionsRespectTheKeyBuyerLimitAndLastSlot() throws Exception {
        jdbc.update("UPDATE coupon_template SET total=3,per_user_limit=1");
        var first = race(req(1, "k"), req(1, "k"));
        assertEquals(first.get(0).result().issue().claimId(), first.get(1).result().issue().claimId());
        assertEquals(1, first.stream().map(Outcome::result).filter(Acceptance::created).count());
        var concurrent = race(req(2, "x"), req(2, "y"));
        assertEquals(1, concurrent.stream().filter(x -> x.acceptance() != null).count());
        assertFailure(ResultCode.COUPON_LIMIT_EXCEEDED, concurrent.stream().filter(x -> x.failure() != null).findFirst().orElseThrow());
        var last = race(req(3, "x"), req(4, "y"));
        assertEquals(1, last.stream().filter(x -> x.acceptance() != null).count());
        assertFailure(ResultCode.COUPON_SOLD_OUT, last.stream().filter(x -> x.failure() != null).findFirst().orElseThrow());
        checkDatabase(3);
        assertMeters(3, 3);
    }

    @Test
    void rejectsUnavailableTemplatesAndNonlocalConnections() {
        assertEquals(List.of(), wallet.accept(42, List.of()));
        jdbc.update("UPDATE coupon_template SET start_time=?", now.plusHours(1));
        assertFailure(ResultCode.COUPON_NOT_STARTED, single(req(1, "k")));
        jdbc.update("UPDATE coupon_template SET status=1, start_time=?,end_time=?", now.minusDays(2), now.minusDays(1));
        assertFailure(ResultCode.COUPON_ENDED, single(req(1, "k")));
        jdbc.update("UPDATE coupon_template SET direct_wallet=0");
        var refused = assertThrows(BizException.class, () -> single(req(1, "k")));
        assertEquals(ResultCode.COUPON_TEMPLATE_NOT_FOUND.getCode(), refused.getCode());
        var other = new CouponIssueTransactions(new DataSourceTransactionManager(database));
        var detached = new DirectCouponWallet(source, other, ids, cache, meters);
        assertThrows(IllegalStateException.class, () -> detached.accept(42, List.of(req(1, "k"))));
        assertThrows(IllegalArgumentException.class, () -> new DirectCouponWallet(database, transactions, ids, cache, meters));
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://db1,db2/mall_coupon");
        assertThrows(IllegalArgumentException.class, () -> new DirectCouponWallet(source, transactions, ids, cache, meters));
        checkDatabase(0);
        verifyNoInteractions(cache);
    }

    private List<Outcome> race(Request one, Request two) throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        var ready = new CyclicBarrier(2);
        try {
            var a = pool.submit(() -> {
                ready.await(5, TimeUnit.SECONDS);
                return single(one);
            });
            var b = pool.submit(() -> {
                ready.await(5, TimeUnit.SECONDS);
                return single(two);
            });
            return List.of(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    private static Request req(long buyer, String key) {
        return new Request(buyer, key, "claim");
    }

    private Outcome single(Request request) {
        return wallet.accept(42, List.of(request)).get(0);
    }

    private static void assertFailure(ResultCode code, Outcome outcome) {
        var error = assertThrows(BizException.class, outcome::result);
        assertEquals(code.getCode(), error.getCode());
    }

    private void checkDatabase(int expected) {
        assertEquals(expected, jdbc.queryForObject("SELECT received FROM coupon_template WHERE id=42", Integer.class));
        assertEquals(expected, jdbc.queryForObject("SELECT COUNT(*) FROM user_coupon WHERE template_id=42", Integer.class));
    }

    private void assertMeters(int rows, int batches) {
        assertEquals(rows, meters.counter("mall.coupon.direct.wallet.rows").count());
        assertEquals(batches, meters.counter("mall.coupon.direct.wallet.batches").count());
    }
}
