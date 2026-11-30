package com.mall.coupon;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.impl.CouponSettlementServiceImpl;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.redisson.api.RedissonClient;
import org.springframework.cloud.openfeign.FeignClientBuilder;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class CouponSettlementSweepFixture {
    private static final int TAIL = 2001;
    private static final long TEMPLATE_ID = 7_010_000_000L;
    private static final long ROW_BASE = 7_020_000_000L;
    private static final long USER_BASE = 7_030_000_000L;
    private static final Pattern ORDER_PATH = Pattern.compile("/api/orders/internal/(sweep-(\\d{1,4}))");

    private CouponSettlementSweepFixture() {
    }

    static void verify(ApplicationContext context) throws IOException, InterruptedException {
        var jdbc = context.getBean(JdbcTemplate.class);
        var settlements = context.getBean(CouponSettlementMapper.class);
        var coupons = context.getBean(UserCouponMapper.class);
        var jobLock = context.getBean(RedissonClient.class).getLock(RedisKey.couponSettlementSweepJobLock());
        String internalKey = context.getBean(InternalServiceKey.class).value();
        try (var orders = new OrderStatusStub(context.getBean(ObjectMapper.class), internalKey)) {
            var feign = new FeignClientBuilder(context).forType(OrderFeignClient.class, "mall-order-service")
                    .url(orders.url()).path("/api/orders").build();
            var service = new CouponSettlementServiceImpl(settlements, coupons, context.getBean(IdGenerator.class),
                    context.getBean(TransactionTemplate.class), feign, context.getBean(UserCouponCacheService.class));
            assertTrue(jobLock.tryLock(5, TimeUnit.SECONDS));
            try {
                populate(jdbc);
                assertEquals(0, service.sweepExpiredLocks());
                assertEquals(TAIL - 1, orders.requests.get());
                assertEquals(1, orders.firstRequest.get());
                assertLockedCount(jdbc, TAIL);

                orders.firstRequest.set(0);
                assertEquals(1, service.sweepExpiredLocks());
                assertEquals(TAIL, orders.requests.get());
                assertEquals(TAIL, orders.firstRequest.get());
                assertReleased(settlements, coupons, TAIL);
                assertLockedCount(jdbc, TAIL - 1);

                orders.firstRequest.set(0);
                orders.firstAvailable.set(true);
                assertEquals(1, service.sweepExpiredLocks());
                assertEquals(2 * TAIL - 1, orders.requests.get());
                assertEquals(1, orders.firstRequest.get());
                assertReleased(settlements, coupons, 1);
                assertLockedCount(jdbc, TAIL - 2);
                assertEquals(0, orders.invalidRequests.get());
            } finally {
                try {
                    jdbc.update("DELETE FROM coupon_settlement WHERE template_id = ?", TEMPLATE_ID);
                    jdbc.update("DELETE FROM user_coupon WHERE template_id = ?", TEMPLATE_ID);
                    jdbc.update("DELETE FROM coupon_template WHERE id = ?", TEMPLATE_ID);
                    context.getBean(StringRedisTemplate.class).delete(List.of(
                            RedisKey.userUnusedCouponZSet(USER_BASE + 1), RedisKey.userUnusedCouponEpoch(USER_BASE + 1),
                            RedisKey.userUnusedCouponZSet(USER_BASE + TAIL), RedisKey.userUnusedCouponEpoch(USER_BASE + TAIL)));
                } finally {
                    jobLock.unlock();
                }
            }
        }
    }

    private static void populate(JdbcTemplate jdbc) {
        LocalDateTime lockedAt = LocalDateTime.of(2025, 1, 1, 0, 0);
        LocalDateTime expiresAt = LocalDateTime.now().plusDays(1);
        jdbc.update("""
                INSERT INTO coupon_template
                    (id,name,type,discount_value,total,received,per_user_limit,valid_days,status,
                     start_time,end_time,create_time,update_time)
                VALUES (?, 'Sweep fixture', 1, 1, ?, ?, 1, 7, 2, ?, ?, ?, ?)
                """, TEMPLATE_ID, TAIL, TAIL, lockedAt.minusDays(1), lockedAt.plusHours(1), lockedAt, lockedAt);
        jdbc.batchUpdate("""
                INSERT INTO user_coupon
                    (id,user_id,template_id,status,order_id,expire_time,create_time,update_time)
                VALUES (?,?,?,?,?,?,?,?)
                """, IntStream.rangeClosed(1, TAIL).mapToObj(n -> new Object[]{ROW_BASE + n, USER_BASE + n,
                TEMPLATE_ID, CouponEnums.COUPON_LOCKED, "sweep-" + n, expiresAt, lockedAt, lockedAt}).toList());
        jdbc.batchUpdate("""
                INSERT INTO coupon_settlement
                    (id,user_id,order_id,user_coupon_id,template_id,status,order_amount,discount_amount,pay_amount,
                     lock_time,create_time,update_time)
                VALUES (?,?,?,?,?,?,10,1,9,?,?,?)
                """, IntStream.rangeClosed(1, TAIL).mapToObj(n -> new Object[]{ROW_BASE + n, USER_BASE + n, "sweep-" + n,
                ROW_BASE + n, TEMPLATE_ID, CouponEnums.SETTLEMENT_LOCKED, lockedAt, lockedAt, lockedAt}).toList());
    }

    private static void assertLockedCount(JdbcTemplate jdbc, int expected) {
        assertEquals(expected, jdbc.queryForObject(
                "SELECT COUNT(*) FROM coupon_settlement WHERE template_id = ? AND status = ?",
                Integer.class, TEMPLATE_ID, CouponEnums.SETTLEMENT_LOCKED));
        assertEquals(expected, jdbc.queryForObject(
                "SELECT COUNT(*) FROM user_coupon WHERE template_id = ? AND status = ? AND order_id IS NOT NULL",
                Integer.class, TEMPLATE_ID, CouponEnums.COUPON_LOCKED));
    }

    private static void assertReleased(CouponSettlementMapper settlements, UserCouponMapper coupons, int ordinal) {
        long id = ROW_BASE + ordinal;
        long user = USER_BASE + ordinal;
        assertEquals(CouponEnums.SETTLEMENT_CANCELLED,
                settlements.selectByOrderAndCoupon(user, "sweep-" + ordinal, id).getStatus());
        var coupon = coupons.selectByIdAndUser(id, user);
        assertEquals(CouponEnums.COUPON_UNUSED, coupon.getStatus());
        assertNull(coupon.getOrderId());
    }

    private static final class OrderStatusStub implements AutoCloseable {
        private final HttpServer server;
        private final ObjectMapper json;
        private final String internalKey;
        private final byte[] unavailable;
        private final AtomicBoolean firstAvailable = new AtomicBoolean();
        private final AtomicInteger requests = new AtomicInteger();
        private final AtomicInteger firstRequest = new AtomicInteger();
        private final AtomicInteger invalidRequests = new AtomicInteger();

        private OrderStatusStub(ObjectMapper json, String internalKey) throws IOException {
            this.json = json;
            this.internalKey = internalKey;
            unavailable = json.writeValueAsBytes(R.fail(ResultCode.SYSTEM_ERROR));
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/api/orders/internal/", this::respond);
            server.start();
        }

        private String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        private void respond(HttpExchange exchange) throws IOException {
            try (exchange) {
                var path = ORDER_PATH.matcher(exchange.getRequestURI().getPath());
                int ordinal = path.matches() ? Integer.parseInt(path.group(2)) : 0;
                long user = USER_BASE + ordinal;
                byte[] body = unavailable;
                if ("GET".equals(exchange.getRequestMethod()) && ordinal >= 1 && ordinal <= TAIL
                        && ("userId=" + user).equals(exchange.getRequestURI().getRawQuery())
                        && internalKey.equals(exchange.getRequestHeaders().getFirst(CommonConstant.INTERNAL_AUTH_HEADER))) {
                    firstRequest.compareAndSet(0, ordinal);
                    requests.incrementAndGet();
                    if (ordinal == TAIL || ordinal == 1 && firstAvailable.get()) {
                        var order = new OrderQueryResult();
                        order.setOrderId(path.group(1));
                        order.setUserId(user);
                        order.setCouponId(ROW_BASE + ordinal);
                        order.setStatus(2);
                        body = json.writeValueAsBytes(R.ok(order));
                    }
                } else {
                    invalidRequests.incrementAndGet();
                }
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.getResponseHeaders().set("Connection", "close");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
