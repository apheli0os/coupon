package com.mall.coupon;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.vo.CouponStockReceipt;
import com.mall.coupon.domain.vo.CouponStockReceipt.State;
import com.mall.coupon.job.CouponStockReconcileJob;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper.Work;
import com.mall.coupon.mapper.CouponTemplateAuditLogMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.CouponMerchantAccess;
import com.mall.coupon.service.CouponStockOperations;
import com.mall.coupon.service.CouponTemplateService;
import io.micrometer.core.instrument.MeterRegistry;
import org.redisson.api.RedissonClient;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.context.WebApplicationContext;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

final class CouponStockOperationFixture {
    private static final String KEY = "grant-A";
    private final ApplicationContext context;
    private final CouponTemplateService templates;
    private final CouponStockOperationMapper operations;
    private final CouponStockOperations stock;
    private final StringRedisTemplate redis;
    private final RedissonClient redisson;
    private final JdbcTemplate jdbc;
    private final MockMvc http;
    private final ObjectMapper json;

    CouponStockOperationFixture(ApplicationContext context) {
        this.context = context;
        templates = context.getBean(CouponTemplateService.class);
        operations = context.getBean(CouponStockOperationMapper.class);
        stock = context.getBean(CouponStockOperations.class);
        redis = context.getBean(StringRedisTemplate.class);
        redisson = context.getBean(RedissonClient.class);
        jdbc = context.getBean(JdbcTemplate.class);
        http = context.getBeanProvider(MockMvc.class)
                .getIfAvailable(() -> MockMvcBuilders.webAppContextSetup((WebApplicationContext) context).build());
        json = context.getBean(ObjectMapper.class);
    }

    void verify(String token, String otherAdmin) throws Exception {
        long id = create();
        try {
            templates.publish(id);
            verifyInterruptedBinding(id);
            String original = concurrentIncrease(id, token);
            assertEquals(409, postIncrease(id, token, KEY, 6).path("code").asInt(-1));
            assertEquals(409, postIncrease(id, otherAdmin, KEY, 5).path("code").asInt(-1));
            assertStock(id, 13);
            verifyRecovery(id);
            var replay = postIncrease(id, token, KEY, 5, true).path("data");
            assertEquals(original, replay.path("operationId").asText());
            assertEquals(13, replay.path("total").asInt());
            assertEquals("APPLIED", replay.path("state").asText());
            assertEquals(0, postIncrease(id, token, null, 1).path("code").asInt(-1));
            assertStock(id, 28);
            assertEquals(6L, jdbc.queryForObject("SELECT COUNT(*) FROM coupon_stock_operation WHERE template_id=? AND state='APPLIED'",
                    Long.class, id));
            assertEquals(6L, jdbc.queryForObject("SELECT COUNT(*) FROM coupon_template_audit_log WHERE template_id=? AND action='INCREASE_STOCK'",
                    Long.class, id));
        } finally {
            UserContext.clear();
            jdbc.update("DELETE FROM coupon_stock_operation WHERE template_id=?", id);
            jdbc.update("DELETE FROM coupon_template_audit_log WHERE template_id=?", id);
            jdbc.update("DELETE FROM coupon_template WHERE id=?", id);
            redis.delete(List.of(RedisKey.couponStock(id), RedisKey.couponStockTotal(id), RedisKey.couponStatus(id),
                    RedisKey.couponTemplateCache(id), RedisKey.couponReconcilePending(id)));
        }
    }

    private long create() {
        var dto = new CouponTemplateCreateDTO();
        dto.setName("Stock projection recovery");
        dto.setType(CouponEnums.TYPE_FIXED);
        dto.setDiscountValue(BigDecimal.ONE);
        dto.setTotal(8);
        dto.setStartTime(LocalDateTime.now().minusHours(1));
        dto.setEndTime(LocalDateTime.now().plusDays(1));
        return templates.create(dto);
    }

    private void verifyInterruptedBinding(long id) throws InterruptedException {
        var lock = redisson.getLock(RedisKey.couponTemplateLock(id));
        assertTrue(lock.tryLock(3, TimeUnit.SECONDS));
        try {
            UserContext.set(740021L, CommonConstant.ROLE_ADMIN);
            assertTrue(redis.delete(RedisKey.couponStockTotal(id)));
            assertThrows(RedisConnectionFailureException.class, () -> interruptedProjection(false).increase(id, 5, KEY));
            assertNull(redis.opsForValue().get(RedisKey.couponStockTotal(id)));
            assertEquals("8", redis.opsForValue().get(RedisKey.couponStock(id)));
            assertNull(operations.byRequest(id, KEY));
            assertThrows(RedisConnectionFailureException.class, () -> interruptedProjection(true).increase(id, 5, KEY));
            assertStock(id, 8);
            assertNull(operations.byRequest(id, KEY));
            assertEquals(0L, jdbc.queryForObject("SELECT COUNT(*) FROM coupon_template_audit_log WHERE template_id=? AND action='INCREASE_STOCK'",
                    Long.class, id));
        } finally {
            UserContext.clear();
            lock.unlock();
        }
    }

    private String concurrentIncrease(long id, String token) throws Exception {
        var pool = Executors.newFixedThreadPool(4);
        var start = new CountDownLatch(1);
        var futures = new ArrayList<Future<String>>();
        try {
            for (int i = 0; i < 4; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    var reply = postIncrease(id, token, KEY, 5);
                    assertEquals(0, reply.path("code").asInt(-1));
                    var receipt = reply.path("data");
                    assertEquals(13, receipt.path("total").asInt());
                    assertTrue(receipt.path("total").isIntegralNumber());
                    assertTrue(List.of("APPLIED", "PENDING").contains(receipt.path("state").asText()));
                    return receipt.path("operationId").asText();
                }));
            }
            start.countDown();
            String original = futures.get(0).get(20, TimeUnit.SECONDS);
            assertFalse(original.isBlank());
            for (var future : futures) {
                assertEquals(original, future.get(20, TimeUnit.SECONDS));
            }
            return original;
        } finally {
            start.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS));
        }
    }

    private JsonNode postIncrease(long id, String token, String key, int delta) throws Exception {
        return postIncrease(id, token, key, delta, key == null);
    }

    private JsonNode postIncrease(long id, String token, String key, int delta, boolean legacy) throws Exception {
        String path = legacy ? "/increase-stock" : "/stock-operations";
        var request = post("/api/coupon/templates/" + id + path)
                .header("Authorization", "Bearer " + token).contentType("application/json")
                .content("{\"delta\":" + delta + "}");
        if (key != null) {
            request.header("Idempotency-Key", key);
            request.param("receiptVersion", "2");
        }
        var bytes = http.perform(request).andExpect(status().isOk()).andReturn().getResponse().getContentAsByteArray();
        var body = json.readTree(bytes);
        if (key != null) {
            assertFalse(body.toString().contains(key));
        } else {
            assertFalse(body.hasNonNull("data"));
        }
        return body;
    }

    private void verifyRecovery(long id) throws InterruptedException {
        var lock = redisson.getLock(RedisKey.couponTemplateLock(id));
        assertTrue(lock.tryLock(3, TimeUnit.SECONDS));
        try {
            UserContext.set(740021L, CommonConstant.ROLE_ADMIN);
            var lostReply = interruptedProjection(true).increase(id, 4, "grant-a");
            var disconnected = interruptedProjection(false);
            var first = disconnected.increase(id, 3, "B");
            var second = disconnected.increase(id, 5, "C");
            assertEquals(new CouponStockReceipt(lostReply.operationId(), 17, State.PENDING), lostReply);
            assertEquals(new CouponStockReceipt(first.operationId(), 20, State.PENDING), first);
            assertEquals(new CouponStockReceipt(second.operationId(), 25, State.PENDING), second);
            assertTrue(operations.backlog().pending() >= 3);
            assertEquals("17", redis.opsForValue().get(RedisKey.couponStock(id)));
            retry(id, second, State.PENDING);
            retry(id, first, State.APPLIED);
            retry(id, second, State.APPLIED);
            retry(id, lostReply, State.APPLIED);
            retry(id, lostReply, State.APPLIED);
            assertStock(id, 25);
            redis.delete(RedisKey.couponStockTotal(id));
            var missing = stock.increase(id, 2, "D");
            assertEquals(State.PENDING, missing.state());
            assertEquals("25", redis.opsForValue().get(RedisKey.couponStock(id)));
            assertEquals(RedisKey.STATUS_RECONCILE, redis.opsForValue().get(RedisKey.couponStatus(id)));
            assertEquals(27L, context.getBean(CouponStockReconcileJob.class).prepareReviewedStock(id));
            retry(id, missing, State.APPLIED);
            assertStock(id, 27);
        } finally {
            UserContext.clear();
            lock.unlock();
        }
    }

    private CouponStockOperations interruptedProjection(boolean applyBeforeFailure) {
        var intercept = new LuaScriptExecutor(redis) {
            @Override
            public List<Long> execute(String scriptPath, List<String> keys, Object... args) {
                if (applyBeforeFailure) {
                    super.execute(scriptPath, keys, args);
                }
                throw new RedisConnectionFailureException("Injected projection interruption");
            }
        };
        return new CouponStockOperations(operations, context.getBean(CouponIssueMapper.class), context.getBean(CouponTemplateMapper.class),
                context.getBean(CouponTemplateAuditLogMapper.class), context.getBean(CouponMerchantAccess.class),
                context.getBean(IdGenerator.class), redisson, context.getBean(TransactionTemplate.class),
                intercept, context.getBean(MultiLevelCache.class), context.getBean(MeterRegistry.class));
    }

    private void retry(long id, CouponStockReceipt receipt, State expected) {
        stock.recover(new Work(receipt.operationId(), id));
        assertEquals(expected, operations.byId(receipt.operationId()).state());
    }

    private void assertStock(long id, int total) {
        assertEquals(total, jdbc.queryForObject("SELECT total FROM coupon_template WHERE id=?", Integer.class, id));
        assertEquals(String.valueOf(total), redis.opsForValue().get(RedisKey.couponStockTotal(id)));
        assertEquals(String.valueOf(total), redis.opsForValue().get(RedisKey.couponStock(id)));
    }
}
