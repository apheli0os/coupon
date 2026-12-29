package com.mall.coupon.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.CouponLockBatchRequest;
import com.mall.common.message.CouponLockBatchResult;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponUnlockRequest;
import com.mall.common.message.RefundCouponBinding;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.session.SqlSessionFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

public final class GroupedCouponLocksMysqlFixture {
    private static final long TEMPLATE = 997300L;
    private static final String ENDPOINT = "/api/coupon/internal/settlement/lock-batch";
    private final ApplicationContext context;
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final MockEnvironment options = new MockEnvironment().withProperty("mall.coupon.lock.grouped-write", "true");
    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;
    private final CouponSettlementMapper mapper;
    private final UserCouponMapper wallets;
    private final TransactionTemplate transactions;
    private final CouponSettlementServiceImpl service;

    private GroupedCouponLocksMysqlFixture(ApplicationContext context) {
        this.context = context;
        jdbc = context.getBean(JdbcTemplate.class);
        redis = context.getBean(StringRedisTemplate.class);
        mapper = context.getBean(CouponSettlementMapper.class);
        wallets = context.getBean(UserCouponMapper.class);
        transactions = context.getBean(TransactionTemplate.class);
        service = new CouponSettlementServiceImpl(mapper, wallets, context.getBean(IdGenerator.class), transactions,
                context.getBean(OrderFeignClient.class), context.getBean(UserCouponCacheService.class),
                context.getBeanProvider(DataSource.class), null);
        service.configureGroupedLocks(context.getBeanProvider(SqlSessionFactory.class), options, meters);
    }

    public static void verify(ApplicationContext context) throws Exception {
        var fixture = new GroupedCouponLocksMysqlFixture(context);
        try {
            var grouped = fixture.verifyEndpointAndLifecycle();
            fixture.raceDifferentOrders();
            fixture.expireWhileWaitingForWallet();
            fixture.expireAtApplicationClock();
            fixture.compareSingleLock(grouped);
        } finally {
            fixture.jdbc.update("DELETE FROM coupon_settlement WHERE template_id=?", TEMPLATE);
            fixture.jdbc.update("DELETE FROM user_coupon WHERE template_id=?", TEMPLATE);
            for (long user = TEMPLATE + 1; user <= TEMPLATE + 24; user++) {
                fixture.redis.delete(RedisKey.userUnusedCouponZSet(user));
                fixture.redis.delete(RedisKey.userUnusedCouponEpoch(user));
            }
            fixture.meters.close();
        }
    }

    private CouponLockRequest seed(int index) {
        long id = TEMPLATE * 100 + index;
        long user = TEMPLATE + index;
        jdbc.update("""
                INSERT INTO user_coupon (id,user_id,template_id,merchant_id,type,discount_value,threshold,max_discount_amount,
                    target,product_code,status,expire_time,create_time,update_time)
                VALUES(?,?,?,9,2,0.75,50.00,25.00,1,'SKU',0,DATE_ADD(NOW(), INTERVAL 2 DAY),NOW(),NOW())
                """, id, user, TEMPLATE);
        redis.opsForZSet().add(RedisKey.userUnusedCouponZSet(user), Long.toString(id), 1);
        return request(index, "grouped-" + index);
    }

    private static CouponLockRequest request(int index, String order) {
        var request = new CouponLockRequest();
        request.setOrderId(order);
        request.setMerchantId(9L);
        request.setUserCouponId(TEMPLATE * 100 + index);
        request.setUserId(TEMPLATE + index);
        request.setOrderAmount(new BigDecimal("110.01"));
        request.setProductCode("SKU");
        return request;
    }

    private CouponLockBatchResult verifyEndpointAndLifecycle() throws Exception {
        var requests = new ArrayList<CouponLockRequest>();
        for (int index = 16; index > 0; index--) {
            requests.add(seed(index));
        }
        var batch = new CouponLockBatchRequest(requests);
        var http = context.getBean(MockMvc.class);
        var json = context.getBean(ObjectMapper.class);
        var key = context.getBean(InternalServiceKey.class).value();
        var body = json.writeValueAsBytes(batch);
        http.perform(post(ENDPOINT).contentType(APPLICATION_JSON).content(body))
                .andExpect(status().isForbidden());
        http.perform(post(ENDPOINT).header(CommonConstant.INTERNAL_AUTH_HEADER, key)
                        .contentType(APPLICATION_JSON).content(json.writeValueAsBytes(new CouponLockBatchRequest(List.of(requests.get(0))))))
                .andExpect(jsonPath("$.code").value(ResultCode.PARAM_ERROR.getCode()));
        var invalid = request(1, "invalid");
        invalid.setOrderAmount(BigDecimal.ZERO);
        var malformed = new CouponLockBatchRequest(List.of(requests.get(0), invalid));
        http.perform(post(ENDPOINT).header(CommonConstant.INTERNAL_AUTH_HEADER, key)
                        .contentType(APPLICATION_JSON).content(json.writeValueAsBytes(malformed)))
                .andExpect(jsonPath("$.code").value(ResultCode.PARAM_ERROR.getCode()));
        http.perform(post(ENDPOINT).header(CommonConstant.INTERNAL_AUTH_HEADER, key).contentType(APPLICATION_JSON).content(body))
                .andExpect(status().isOk()).andExpect(jsonPath("$.data.status").value("RETRY_INDIVIDUALLY"))
                .andExpect(jsonPath("$.data.entries").isEmpty());
        assertEquals(0, countSettlements());
        assertEquals(1, meters.get("mall.coupon.lock.grouped.enabled").gauge().value());
        var result = service.lockBatch(batch);
        assertEquals(CouponLockBatchResult.Status.LOCKED, result.status());
        assertEquals(16, result.entries().size());
        for (int index = 0; index < requests.size(); index++) {
            var input = requests.get(index);
            var entry = result.entries().get(index);
            assertEquals(input.getOrderId(), entry.orderId());
            assertEquals(input.getUserId(), entry.userId());
            assertEquals(input.getUserCouponId(), entry.userCouponId());
            assertEquals(input.getUserCouponId(), entry.result().getUserCouponId());
            assertEquals(new BigDecimal("85.01"), entry.result().getPayAmount());
            assertEquals(new BigDecimal("25.00"), entry.result().getDiscountAmount());
            verifyLocked(input);
            assertFalse(redis.hasKey(RedisKey.userUnusedCouponZSet(input.getUserId())));
        }
        assertEquals(CouponLockBatchResult.retryIndividually(), service.lockBatch(batch));
        assertEquals(16, countSettlements());
        assertEquals(1, meters.get("mall.coupon.lock.grouped.batches").counter().count());
        assertEquals(16, meters.get("mall.coupon.lock.grouped.rows").counter().count());
        assertEquals(1, meters.get("mall.coupon.lock.grouped.fallbacks").counter().count());
        var first = requests.get(0);
        assertEquals(result.entries().get(0).result(), service.lockCoupon(first));
        var release = new CouponUnlockRequest();
        release.setUserId(first.getUserId());
        release.setUserCouponId(first.getUserCouponId());
        release.setOrderId(first.getOrderId());
        service.unlockCoupon(release);
        var other = requests.get(1);
        service.settleByOrder(other.getOrderId(), other.getUserId(), other.getUserCouponId());
        service.refundPaidOrder(other.getUserId(), other.getOrderId(), "grouped-refund", RefundCouponBinding.bound(other.getUserCouponId()));
        assertEquals(CouponLockBatchResult.retryIndividually(), service.lockBatch(new CouponLockBatchRequest(List.of(first, other))));
        assertEquals(CouponEnums.COUPON_UNUSED, wallets.selectById(first.getUserCouponId()).getStatus());
        assertEquals(CouponEnums.COUPON_UNUSED, wallets.selectById(other.getUserCouponId()).getStatus());
        assertEquals(16, countSettlements());
        return result;
    }

    private GroupedCouponLocks locks(CouponSettlementMapper observed, Clock clock) {
        return new GroupedCouponLocks(context.getBean(DataSource.class), transactions, context.getBeanProvider(SqlSessionFactory.class),
                options, meters, observed, context.getBean(IdGenerator.class), clock, context.getBean(UserCouponCacheService.class));
    }

    private void raceDifferentOrders() throws Exception {
        var left = new CouponLockBatchRequest(List.of(seed(17), seed(18)));
        var right = new CouponLockBatchRequest(List.of(seed(19), request(17, "other-order")));
        var read = new CyclicBarrier(2);
        var observed = mock(CouponSettlementMapper.class, delegatesTo(mapper));
        doAnswer(call -> {
            var rows = mapper.readGroupWallets(call.getArgument(0));
            read.await(5, TimeUnit.SECONDS);
            return rows;
        }).when(observed).readGroupWallets(anyList());
        var locks = locks(observed, Clock.systemDefaultZone());
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> locks.lock(left));
            var second = pool.submit(() -> locks.lock(right));
            var a = first.get(15, TimeUnit.SECONDS);
            var b = second.get(15, TimeUnit.SECONDS);
            boolean won = a.status() == CouponLockBatchResult.Status.LOCKED;
            assertEquals(CouponLockBatchResult.retryIndividually(), won ? b : a);
            assertEquals(2, (won ? a : b).entries().size());
            for (var row : (won ? left : right).items()) {
                verifyLocked(row);
            }
            var unused = won ? right.items().get(0) : left.items().get(1);
            assertEquals(CouponEnums.COUPON_UNUSED, wallets.selectById(unused.getUserCouponId()).getStatus());
            assertTrue(redis.hasKey(RedisKey.userUnusedCouponZSet(unused.getUserId())));
            assertEquals(18, countSettlements());
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private void expireWhileWaitingForWallet() throws Exception {
        var blocked = seed(20);
        var companion = seed(21);
        var batch = new CouponLockBatchRequest(List.of(blocked, companion));
        var waiting = new CountDownLatch(1);
        var observed = mock(CouponSettlementMapper.class, delegatesTo(mapper));
        doAnswer(call -> {
            waiting.countDown();
            return mapper.lockGroupWallets(call.getArgument(0));
        }).when(observed).lockGroupWallets(anyList());
        var dbNow = jdbc.queryForObject("SELECT NOW()", LocalDateTime.class);
        assertNotNull(dbNow);
        var locks = locks(observed, Clock.fixed(dbNow.minusHours(1).toInstant(ZoneOffset.UTC), ZoneOffset.UTC));
        var pool = Executors.newSingleThreadExecutor();
        try {
            Long id = blocked.getUserCouponId();
            jdbc.update("UPDATE user_coupon SET expire_time=DATE_ADD(NOW(), INTERVAL 4 SECOND) WHERE id=?", id);
            var attempt = transactions.execute(status -> {
                assertEquals(id, jdbc.queryForObject("SELECT id FROM user_coupon WHERE id=? FOR UPDATE", Long.class, id));
                var future = pool.submit(() -> locks.lock(batch));
                await().atMost(5, TimeUnit.SECONDS).until(() -> waiting.getCount() == 0 || future.isDone());
                assertFalse(future.isDone());
                assertEquals(1, jdbc.queryForObject("SELECT expire_time>NOW(6) FROM user_coupon WHERE id=?", Integer.class, id));
                await().atMost(6, TimeUnit.SECONDS).until(() ->
                        jdbc.queryForObject("SELECT expire_time<=NOW(6) FROM user_coupon WHERE id=?", Integer.class, id) == 1);
                assertFalse(future.isDone());
                return future;
            });
            assertNotNull(attempt);
            assertEquals(CouponLockBatchResult.retryIndividually(), attempt.get(10, TimeUnit.SECONDS));
            assertEquals(18, countSettlements());
            for (var row : batch.items()) {
                assertEquals(CouponEnums.COUPON_UNUSED, wallets.selectById(row.getUserCouponId()).getStatus());
                assertTrue(redis.hasKey(RedisKey.userUnusedCouponZSet(row.getUserId())));
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private int countSettlements() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM coupon_settlement WHERE template_id=?", Integer.class, TEMPLATE);
    }

    private void expireAtApplicationClock() {
        var batch = new CouponLockBatchRequest(List.of(seed(22), seed(23)));
        var now = jdbc.queryForObject("SELECT NOW()", LocalDateTime.class);
        assertNotNull(now);
        var clock = mock(Clock.class);
        when(clock.getZone()).thenReturn(ZoneOffset.UTC);
        when(clock.instant()).thenReturn(now.toInstant(ZoneOffset.UTC), now.plusDays(3).toInstant(ZoneOffset.UTC));
        assertEquals(CouponLockBatchResult.retryIndividually(), locks(mapper, clock).lock(batch));
        assertEquals(18, countSettlements());
        for (var row : batch.items()) {
            assertEquals(CouponEnums.COUPON_UNUSED, wallets.selectById(row.getUserCouponId()).getStatus());
            assertTrue(redis.hasKey(RedisKey.userUnusedCouponZSet(row.getUserId())));
        }
    }

    private void compareSingleLock(CouponLockBatchResult grouped) {
        var single = seed(24);
        var locked = service.lockCoupon(single);
        verifyLocked(single);
        assertFalse(redis.hasKey(RedisKey.userUnusedCouponZSet(single.getUserId())));
        var first = grouped.entries().get(0).result();
        assertEquals(single.getUserCouponId(), locked.getUserCouponId());
        assertEquals(first.getMerchantId(), locked.getMerchantId());
        assertEquals(first.getType(), locked.getType());
        assertEquals(first.getDiscountValue(), locked.getDiscountValue());
        assertEquals(first.getMaxDiscountAmount(), locked.getMaxDiscountAmount());
        assertEquals(first.getThreshold(), locked.getThreshold());
        assertEquals(first.getTarget(), locked.getTarget());
        assertEquals(first.getProductCode(), locked.getProductCode());
        assertEquals(first.getDiscountAmount(), locked.getDiscountAmount());
        assertEquals(first.getPayAmount(), locked.getPayAmount());
    }

    private void verifyLocked(CouponLockRequest request) {
        var row = mapper.selectByOrderAndCoupon(request.getUserId(), request.getOrderId(), request.getUserCouponId());
        assertEquals(request.getUserId(), row.getUserId());
        assertEquals(request.getUserCouponId(), row.getUserCouponId());
        assertEquals(request.getOrderId(), row.getOrderId());
        assertEquals(TEMPLATE, row.getTemplateId());
        assertEquals(CouponEnums.SETTLEMENT_LOCKED, row.getStatus());
        assertEquals(new BigDecimal("25.00"), row.getDiscountAmount());
        assertEquals(new BigDecimal("85.01"), row.getPayAmount());
        assertEquals(request.getOrderAmount(), row.getOrderAmount());
        assertEquals(request.getMerchantId(), row.getIssuerMerchantId());
        assertEquals(request.getMerchantId(), row.getOrderMerchantId());
        var coupon = wallets.selectById(request.getUserCouponId());
        assertEquals(request.getUserId(), coupon.getUserId());
        assertEquals(TEMPLATE, coupon.getTemplateId());
        assertEquals(CouponEnums.COUPON_LOCKED, coupon.getStatus());
        assertEquals(request.getOrderId(), coupon.getOrderId());
    }
}
