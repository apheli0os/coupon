package com.mall.coupon.service.impl;

import com.mall.common.constants.RedisKey;
import com.mall.common.message.OrderPaidMessage;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.consumer.OrderPaidCouponSettleConsumer;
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
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class GuardedRedemptionMysqlFixture {
    private static final long TEMPLATE = 997200L;
    private static final long BUYER = 997201L;
    private static final String METRIC = "mall.coupon.settlement.guarded.";
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;
    private final OrderPaidCouponSettleConsumer consumer;

    private GuardedRedemptionMysqlFixture(ApplicationContext context) {
        jdbc = context.getBean(JdbcTemplate.class);
        redis = context.getBean(StringRedisTemplate.class);
        var transactions = context.getBean(TransactionTemplate.class);
        var options = new MockEnvironment().withProperty("mall.coupon.settlement.guarded-redemption", "true");
        var guard = new GuardedCouponRedemption(context.getBean(DataSource.class), transactions,
                context.getBeanProvider(SqlSessionFactory.class), options, meters);
        var service = new CouponSettlementServiceImpl(context.getBean(CouponSettlementMapper.class),
                context.getBean(UserCouponMapper.class), context.getBean(IdGenerator.class), transactions,
                context.getBean(OrderFeignClient.class), context.getBean(UserCouponCacheService.class),
                context.getBeanProvider(DataSource.class), null);
        service.configureRedemption(guard);
        consumer = new OrderPaidCouponSettleConsumer(service, guard, meters);
    }

    public static void verify(ApplicationContext context) throws Exception {
        var fixture = new GuardedRedemptionMysqlFixture(context);
        try {
            fixture.verifyRedemption();
        } finally {
            fixture.jdbc.update("DELETE FROM coupon_settlement WHERE template_id=?", TEMPLATE);
            fixture.jdbc.update("DELETE FROM user_coupon WHERE template_id=?", TEMPLATE);
            fixture.redis.delete(RedisKey.userUnusedCouponZSet(BUYER));
            fixture.redis.delete(RedisKey.userUnusedCouponEpoch(BUYER));
            fixture.meters.close();
        }
    }

    private OrderPaidMessage seed(int index, int status) {
        long id = TEMPLATE * 100 + index;
        String order = "Paid-" + index;
        boolean locked = status == CouponEnums.SETTLEMENT_LOCKED;
        jdbc.update("""
                INSERT INTO user_coupon (id,user_id,template_id,type,discount_value,status,order_id,expire_time,create_time,update_time)
                VALUES(?,?,?,1,0.10,?,?,DATE_SUB(NOW(), INTERVAL 1 DAY),NOW(),NOW())
                """, id, BUYER, TEMPLATE, locked ? CouponEnums.COUPON_LOCKED : CouponEnums.COUPON_EXPIRED, locked ? order : null);
        jdbc.update("""
                INSERT INTO coupon_settlement (id,user_id,order_id,user_coupon_id,template_id,status,
                    order_amount,discount_amount,pay_amount,lock_time,create_time,update_time)
                VALUES(?,?,?,?,?,?,1.00,0.10,0.90,NOW(),NOW(),NOW())
                """, id, BUYER, order, id, TEMPLATE, status);
        var event = new OrderPaidMessage();
        event.setUserId(BUYER);
        event.setCouponId(id);
        event.setOrderId(order);
        event.setPayTime(LocalDateTime.now());
        return event;
    }

    private void verifyRedemption() throws Exception {
        assertEquals(1, meters.get(METRIC + "enabled").gauge().value());
        var first = seed(1, CouponEnums.SETTLEMENT_LOCKED);
        var second = seed(2, CouponEnums.SETTLEMENT_LOCKED);
        first.setOrderId("  " + first.getOrderId() + "  ");
        String index = RedisKey.userUnusedCouponZSet(BUYER);
        redis.opsForZSet().add(index, "old", 1);
        consumer.onOrderPaid(List.of(first, second));
        assertFalse(redis.hasKey(index));
        check(first, CouponEnums.SETTLEMENT_SETTLED, CouponEnums.COUPON_USED);
        check(second, CouponEnums.SETTLEMENT_SETTLED, CouponEnums.COUPON_USED);
        consumer.onOrderPaid(List.of(first, second));
        assertEquals(2, meters.get("mall.coupon.settlement.redemption.duration").timer().count());
        assertCounts(1, 2, 1);

        var cancelled = seed(3, CouponEnums.SETTLEMENT_CANCELLED);
        var returned = seed(4, CouponEnums.SETTLEMENT_REFUNDED);
        var third = seed(5, CouponEnums.SETTLEMENT_LOCKED);
        consumer.onOrderPaid(List.of(first, cancelled, returned, third));
        check(cancelled, CouponEnums.SETTLEMENT_CANCELLED, CouponEnums.COUPON_EXPIRED);
        check(returned, CouponEnums.SETTLEMENT_REFUNDED, CouponEnums.COUPON_EXPIRED);
        check(third, CouponEnums.SETTLEMENT_SETTLED, CouponEnums.COUPON_USED);
        assertCounts(1, 2, 2);

        var wrong = seed(6, CouponEnums.SETTLEMENT_LOCKED);
        wrong.setUserId(BUYER + 1);
        consumer.onOrderPaid(List.of(wrong));
        wrong.setUserId(BUYER);
        wrong.setCouponId(wrong.getCouponId() + 900);
        consumer.onOrderPaid(List.of(wrong));
        wrong.setCouponId(wrong.getCouponId() - 900);
        check(wrong, CouponEnums.SETTLEMENT_LOCKED, CouponEnums.COUPON_LOCKED);
        consumer.onOrderPaid(List.of(wrong, wrong));
        check(wrong, CouponEnums.SETTLEMENT_SETTLED, CouponEnums.COUPON_USED);
        assertCounts(1, 2, 4);

        var mismatched = seed(7, CouponEnums.SETTLEMENT_LOCKED);
        jdbc.update("UPDATE user_coupon SET order_id='paid-7' WHERE id=?", mismatched.getCouponId());
        redis.opsForZSet().add(index, "old", 1);
        assertThrows(IllegalStateException.class, () -> consumer.onOrderPaid(List.of(mismatched)));
        assertTrue(redis.hasKey(index));
        check(mismatched, CouponEnums.SETTLEMENT_LOCKED, CouponEnums.COUPON_LOCKED);
        var valid = seed(8, CouponEnums.SETTLEMENT_LOCKED);
        assertThrows(IllegalStateException.class, () -> consumer.onOrderPaid(List.of(valid, mismatched)));
        check(mismatched, CouponEnums.SETTLEMENT_LOCKED, CouponEnums.COUPON_LOCKED);
        check(valid, CouponEnums.SETTLEMENT_SETTLED, CouponEnums.COUPON_USED);
        assertCounts(1, 2, 6);
        var raced = seed(9, CouponEnums.SETTLEMENT_LOCKED);
        race(raced);
        check(raced, CouponEnums.SETTLEMENT_SETTLED, CouponEnums.COUPON_USED);
        assertCounts(2, 3, 7);
    }

    private void race(OrderPaidMessage paid) throws Exception {
        var barrier = new CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var attempts = List.of(1, 2).stream().map(index -> pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                consumer.onOrderPaid(List.of(paid));
                return true;
            })).toList();
            for (var attempt : attempts) {
                assertTrue(attempt.get(15, TimeUnit.SECONDS));
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private void check(OrderPaidMessage event, int ledger, int wallet) {
        assertEquals(1, jdbc.queryForObject("""
                SELECT COUNT(*) FROM coupon_settlement s JOIN user_coupon w ON s.user_coupon_id=w.id
                    AND s.user_id=w.user_id AND s.template_id=w.template_id
                WHERE s.user_id=? AND s.user_coupon_id=? AND s.status=? AND w.status=?
                    AND s.order_amount=1.00 AND s.discount_amount=0.10 AND s.pay_amount=0.90
                    AND (s.settle_time IS NOT NULL)=(s.status=1) AND (w.use_time IS NOT NULL)=(w.status=1)
                """, Integer.class, BUYER, event.getCouponId(), ledger, wallet));
    }

    private void assertCounts(int batches, int rows, int fallbacks) {
        assertEquals(batches, meters.get(METRIC + "batches").counter().count());
        assertEquals(rows, meters.get(METRIC + "rows").counter().count());
        assertEquals(fallbacks, meters.get(METRIC + "fallbacks").counter().count());
    }
}
