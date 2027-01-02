package com.mall.coupon.service.impl;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.R;
import com.mall.common.cache.CacheReadMetrics;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.exception.GlobalExceptionHandler;
import com.mall.common.interceptor.UserContextInterceptor;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.RedisWalletTask;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.JwtUtil;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.CouponTemplateBloomFilter;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.controller.CouponController;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.job.CouponStockReconcileJob;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponMerchantAccess;
import com.mall.coupon.service.CouponSettlementService;
import com.mall.coupon.service.CouponStockOperations;
import com.mall.coupon.service.CouponTemplateAuditService;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import com.mall.coupon.service.impl.RedisCouponGrants.Grant;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.TopicPartition;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationContext;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

public final class RedisCouponWalletFixture {
    private static final long BUYER = 681001;
    private static final long KAFKA_BUYER = 681101;
    private static final long MERCHANT = 681004;
    private final ApplicationContext context;
    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;
    private final CouponTemplateMapper mapper;
    private final RedisCouponGrants grants;
    private final RedisCouponWalletRows rows;
    private final CouponTemplateServiceImpl templates;
    private final List<Long> created = new ArrayList<>();

    public RedisCouponWalletFixture(ApplicationContext context) {
        this.context = context;
        jdbc = context.getBean(JdbcTemplate.class);
        redis = context.getBean(StringRedisTemplate.class);
        mapper = context.getBean(CouponTemplateMapper.class);
        var ids = context.getBean(IdGenerator.class);
        grants = new RedisCouponGrants(context.getBean(LuaScriptExecutor.class), ids);
        grants.pinSeedEpoch(redis.execute((RedisCallback<String>) connection -> {
            var server = connection.serverCommands();
            return server.info("server").getProperty("run_id") + ":" + server.info("replication").getProperty("master_replid");
        }));
        rows = new RedisCouponWalletRows(context.getBean(DataSource.class), context.getBean(CouponIssueTransactions.class));
        templates = new CouponTemplateServiceImpl(mapper, redis, context.getBean(RedissonClient.class), ids,
                context.getBean(MultiLevelCache.class), context.getBean(TransactionTemplate.class), context.getBean(LuaScriptExecutor.class),
                context.getBean(CouponTemplateBloomFilter.class), context.getBean(CouponTemplateAuditService.class),
                context.getBean(CouponMerchantAccess.class), context.getBean(CouponStockOperations.class));
    }

    public void exercise(KafkaTemplate<String, Object> producer) throws Exception {
        jdbc.execute("ALTER TABLE coupon_template ADD COLUMN redis_issue_epoch VARCHAR(81) CHARACTER SET ascii COLLATE ascii_bin NULL");
        try {
            jdbc.execute("""
                    ALTER TABLE user_coupon ADD COLUMN request_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
                    ADD UNIQUE KEY uk_wallet_request (template_id,user_id,request_key)
                    """);
            var registry = new SimpleMeterRegistry();
            try {
                var wallet = wallet(grants, rows, registry);
                templates.configureRedisWallet(wallet);
                verifyKafka(producer, registry);
                verifyBatches(wallet, registry);
                verifyCompetingDelivery(wallet, registry);
                verifyRecovery(wallet, registry);
                verifyExpiredRecovery(wallet, registry);
                verifySharedLastGrant();
            } finally {
                registry.close();
                cleanup();
                jdbc.execute("ALTER TABLE user_coupon DROP INDEX uk_wallet_request, DROP COLUMN request_key");
            }
        } finally {
            jdbc.execute("ALTER TABLE coupon_template DROP COLUMN redis_issue_epoch");
        }
    }

    private void verifySharedLastGrant() throws Exception {
        long template = create(1, 1);
        templates.publish(template);
        var allocator = spy(grants);
        var ready = new CountDownLatch(2);
        doAnswer(invocation -> {
            ready.countDown();
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(allocator).allocate(any(), anyList());
        var pool = Executors.newFixedThreadPool(2);
        var registry = new SimpleMeterRegistry();
        try {
            var wallet = wallet(allocator, rows, registry);
            wallet.forClaim(template);
            var batcher = new CouponIssueBatcher(context.getBean(CouponIssueLedger.class),
                    new CouponIssueMetrics(registry), 16, 32, 2000);
            ReflectionTestUtils.setField(batcher, "redisWallet", wallet);
            batcher.configureRedisAdmissionLanes(2, registry);
            var replies = pool.invokeAll(List.<Callable<CouponClaimReceipt>>of(
                    () -> claimLastGrant(batcher, template, BUYER),
                    () -> claimLastGrant(batcher, template, BUYER + 1)), 15, TimeUnit.SECONDS);
            var first = replies.get(0).get();
            var second = replies.get(1).get();
            boolean firstWins = first.state() == CouponClaimReceipt.State.DELIVERED;
            var winner = firstWins ? first : second;
            assertEquals(CouponClaimReceipt.State.DELIVERED, winner.state());
            assertEquals(CouponClaimReceipt.rejected(1004), firstWins ? second : first);
            assertEquals(1.0, registry.get("mall.coupon.redis.wallet.admission.secondary").counter().count());
            assertEquals(winner, claimLastGrant(batcher, template, firstWins ? BUYER : BUYER + 1));
            assertEquals(0, batcher.activeLaneCount());
            assertEquals("0", redis.opsForHash().get(hash(template), "remaining"));
            assertAccounts(template, 1);
        } finally {
            pool.shutdownNow();
            registry.close();
        }
    }

    private static CouponClaimReceipt claimLastGrant(CouponIssueBatcher batcher, long template, long buyer) {
        return batcher.accept(template, buyer, "last-grant", () -> {
            throw new AssertionError("Unexpected admission rejection");
        }).walletReceipt();
    }

    private void verifyKafka(KafkaTemplate<String, Object> producer, SimpleMeterRegistry registry) {
        context.getBean(KafkaAdmin.class).createOrModifyTopics(RedisWalletKafka.redisWalletTopic(1, 1));
        long id = create(3, 3);
        templates.publish(id);
        var wallet = wallet(grants, rows, registry);
        var template = wallet.selected(id);
        ObjectProvider<RedisCouponWallet> provider = mock();
        when(provider.getObject()).thenReturn(wallet);
        KafkaListenerEndpointRegistry listeners = mock();
        MessageListenerContainer container = mock();
        when(listeners.getListenerContainer(RedisWalletKafka.LISTENER)).thenReturn(container);
        when(container.isRunning()).thenReturn(true);
        when(container.getAssignedPartitions()).thenReturn(List.of(new TopicPartition(RedisWalletKafka.TOPIC, 0)));
        var kafka = new RedisWalletKafka(producer, provider, registry, listeners);
        wallet.configureKafka(mock());
        var lost = wallet.accept(template, List.of(request(KAFKA_BUYER, "unsent"))).get(0).result().walletReceipt();
        assertEquals(CouponClaimReceipt.State.PENDING, lost.state());
        wallet.configureKafka(kafka);
        makeRecoveryDue(id, KAFKA_BUYER, "unsent");
        wallet.recover();
        var replies = wallet.accept(template, List.of(request(KAFKA_BUYER, "green"), request(KAFKA_BUYER, "regular")));
        assertAccounts(id, 0);
        var accelerated = wallet.expedite(template, KAFKA_BUYER, "green", true, message -> assertEquals(id, message.getTemplateId()));
        assertEquals(replies.get(0).result().walletReceipt().claimId(), accelerated.claimId());
        assertEquals(CouponClaimReceipt.State.DELIVERED, accelerated.state());
        var regular = replies.get(1).result().walletReceipt();
        var original = grants.grant(KAFKA_BUYER, "regular", grants.lookup(template, KAFKA_BUYER, "regular"));
        rows.persist(template, List.of(original));
        kafka.onTasks(List.of(new RedisWalletTask(id, KAFKA_BUYER, "unsent", original.id())));
        assertAccounts(id, 2);
        var tasks = readTasks(id);
        var blocked = spy(grants);
        var notices = new CouponDeliverySignals(registry);
        ObjectProvider<CouponDeliverySignals> local = mock();
        when(local.getIfAvailable()).thenReturn(notices);
        doAnswer(call -> {
            List<Grant> batch = call.getArgument(1);
            for (var grant : batch) {
                assertTrue(notices.confirmed(id, grant.buyer(), grant.id(), grant.key()));
                assertEquals(Long.toString(grant.id()), rows.lookup(template, grant.buyer(), grant.key()).claimId());
            }
            throw new IllegalStateException("pending cleanup unavailable");
        }).when(blocked).acknowledge(any(), anyList());
        when(provider.getObject()).thenReturn(new RedisCouponWallet(mapper, blocked, rows, local, registry));
        kafka.onTasks(tasks);
        assertAccounts(id, 3);
        assertTrue(notices.confirmed(id, KAFKA_BUYER, Long.parseLong(lost.claimId()), "unsent"));
        assertTrue(notices.confirmed(id, KAFKA_BUYER, original.id(), "regular"));
        assertEquals(2L, redis.opsForZSet().zCard(hash(id) + ":pending"));
        when(provider.getObject()).thenReturn(wallet);
        kafka.onTasks(tasks);
        assertEquals(lost.claimId(), wallet.lookup(template, KAFKA_BUYER, "unsent").claimId());
        assertEquals(regular.claimId(), wallet.lookup(template, KAFKA_BUYER, "regular").claimId());
        assertEquals(0L, redis.opsForZSet().zCard(hash(id) + ":pending"));
        assertEquals("0", redis.opsForHash().get(hash(id), "remaining"));
        new RedisWalletKafka(producer, provider, registry, listeners).onTasks(readTasks(id));
        assertAccounts(id, 3);
    }

    private List<RedisWalletTask> readTasks(long template) {
        ConsumerFactory<?, ?> factory = context.getBean(ConsumerFactory.class);
        var partition = new TopicPartition(RedisWalletKafka.TOPIC, 0);
        var tasks = new ArrayList<RedisWalletTask>();
        try (var reader = factory.createConsumer("wallet-replay-it", "wallet-replay", "1")) {
            reader.assign(List.of(partition));
            reader.seekToBeginning(List.of(partition));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (tasks.size() < 3 && System.nanoTime() < deadline) {
                for (var record : reader.poll(Duration.ofMillis(250))) {
                    var task = (RedisWalletTask) record.value();
                    if (task.templateId() == template) {
                        assertEquals(Long.toString(KAFKA_BUYER), record.key());
                        tasks.add(task);
                    }
                }
            }
        }
        assertEquals(3, tasks.size());
        return tasks;
    }

    private void verifyBatches(RedisCouponWallet wallet, SimpleMeterRegistry registry) throws Exception {
        long id = create(4, 2);
        String path = path(id);
        var first = http(wallet, null, registry);
        var second = http(wallet(grants, rows, registry), null, registry);
        first.perform(post(path + "/requests").header("Idempotency-Key", "missing-token")).andExpect(jsonPath("$.code").value(401));
        assertEquals(1002, call(first, post(path + "/requests"), BUYER, "Case").path("code").asInt());
        assertEquals(400, call(first, post(path), BUYER, "legacy").path("code").asInt());
        wallet.open(wallet.selected(id));
        assertEquals(1002, call(first, post(path + "/requests"), BUYER, "Case").path("code").asInt());
        assertEquals("4", redis.opsForHash().get(hash(id), "remaining"));
        templates.publish(id);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var replies = pool.invokeAll(List.<Callable<JsonNode>>of(
                    () -> data(first, post(path + "/requests"), BUYER, "Case"),
                    () -> data(second, post(path + "/requests"), BUYER, "Case")), 15, TimeUnit.SECONDS);
            assertEquals("DELIVERED", replies.get(0).get().path("state").asText());
            assertEquals(replies.get(0).get(), replies.get(1).get());
        } finally {
            pool.shutdownNow();
        }
        assertFalse(call(first, get(path + "/receipt"), BUYER + 1, "Case").hasNonNull("data"));
        redis.opsForZSet().add(RedisKey.userUnusedCouponZSet(BUYER), "-1", 9999999999999.0);
        assertEquals(1, data(second, get("/api/coupon/my").param("status", "0"), BUYER, "unused").size());
        var selected = wallet.selected(id);
        var allocator = spy(grants);
        var writer = spy(rows);
        var observedAllocation = new AtomicReference<List<?>>();
        doAnswer(call -> {
            var allocation = (List<?>) call.callRealMethod();
            observedAllocation.set(allocation);
            return allocation;
        }).when(allocator).allocate(eq(selected), anyList());
        var observedWallet = wallet(allocator, writer, registry);
        var grantsByKey = observedWallet.accept(selected, List.of(request(BUYER, "case"), request(BUYER, "case"),
                request(BUYER, "limit"), request(BUYER + 1, "Case"), request(BUYER + 2, "tail"), request(BUYER + 3, "empty")));
        var fresh = grantsByKey.get(0).result().walletReceipt();
        assertEquals(fresh, grantsByKey.get(1).result().walletReceipt());
        assertEquals(CouponClaimReceipt.State.DELIVERED, fresh.state());
        var storedGrant = redis.opsForHash().get(hash(id), "g:" + BUYER + ":case");
        assertTrue(storedGrant instanceof String original && original.startsWith(fresh.claimId() + ":"));
        assertEquals("NEW:" + storedGrant, observedAllocation.get().get(0));
        assertEquals(storedGrant, observedAllocation.get().get(1));
        verify(writer).persist(eq(selected), anyList());
        verifyNoMoreInteractions(writer);

        var replayed = observedWallet.accept(selected, List.of(request(BUYER, "case")));
        assertEquals(fresh, replayed.get(0).result().walletReceipt());
        assertEquals(List.of(storedGrant), observedAllocation.get());
        verify(writer).lookup(selected, List.of(new CouponIssueMapper.RequestKey(BUYER, "case")));
        verifyNoMoreInteractions(writer);

        assertNotEquals(data(first, get(path + "/receipt"), BUYER, "Case"),
                data(first, get(path + "/receipt"), BUYER, "case"));
        assertEquals(CouponClaimReceipt.rejected(1005), grantsByKey.get(2).result().walletReceipt());
        assertEquals(CouponClaimReceipt.State.DELIVERED, grantsByKey.get(4).result().walletReceipt().state());
        assertEquals(CouponClaimReceipt.rejected(1004), grantsByKey.get(5).result().walletReceipt());
        templates.publish(id);
        assertEquals("0", redis.opsForHash().get(hash(id), "remaining"));
        assertLegacyStockBlocked(wallet, id);
        var forgedLegacy = CouponIssueSnapshot.create(selected, BUYER + 5, context.getBean(IdGenerator.class).nextId(),
                LocalDateTime.now().withNano(0));
        forgedLegacy.setReservationTracked(false);
        assertThrows(BizException.class, () -> context.getBean(CouponIssueLedger.class).registerLegacy(id, List.of(forgedLegacy)));
        templates.terminate(id);
        assertEquals("DELIVERED", data(first, post(path + "/requests"), BUYER, "Case").path("state").asText());
        assertEquals(1003, data(first, post(path + "/requests"), BUYER + 5, "closed").path("refusalCode").asInt());
        long couponId = Long.parseLong(data(first, get(path + "/receipt"), BUYER, "Case").path("userCouponId").asText());
        var redemption = new CouponLockRequest();
        redemption.setUserId(BUYER);
        redemption.setUserCouponId(couponId);
        redemption.setOrderId("redis-wallet-" + id);
        redemption.setOrderAmount(BigDecimal.TEN);
        redemption.setMerchantId(MERCHANT);
        var settlement = context.getBean(CouponSettlementService.class);
        settlement.lockCoupon(redemption);
        settlement.settleByOrder(redemption.getOrderId(), BUYER, couponId);
        verifyDelayedWriter(selected, couponId);
        assertEquals(CouponEnums.COUPON_USED, context.getBean(UserCouponMapper.class).selectById(couponId).getStatus());
        assertEquals(Long.toString(couponId), data(second, get(path + "/receipt"), BUYER, "Case").path("userCouponId").asText());
        assertAccounts(id, 4);
    }

    private void verifyDelayedWriter(CouponTemplate template, long couponId) {
        var granted = grants.grant(BUYER, "Case", grants.lookup(template, BUYER, "Case"));
        assertEquals(couponId, granted.id());
        assertThrows(DuplicateKeyException.class, () -> rows.persist(template, List.of(granted)));
        assertEquals(CouponClaimReceipt.of(couponId, true), rows.confirmExpiry(template, granted));
        var ids = context.getBean(IdGenerator.class);
        var other = new Grant(BUYER + 9, "other", ids.nextId(), granted.allocatedAt());
        var differentId = new Grant(BUYER, "Case", ids.nextId(), granted.allocatedAt());
        assertThrows(DataIntegrityViolationException.class, () -> rows.persist(template, List.of(other, differentId)));
        assertNull(rows.lookup(template, other.buyer(), other.key()));
        var differentBuyer = new Grant(BUYER + 9, "other", couponId, granted.allocatedAt());
        assertThrows(DataIntegrityViolationException.class, () -> rows.persist(template, List.of(differentBuyer)));
        var checked = rows.inspect(template, List.of(other, differentId, differentBuyer));
        assertEquals(CouponClaimReceipt.of(other.id(), false), checked.receipt(template, other));
        assertThrows(DataIntegrityViolationException.class, () -> checked.receipt(template, differentId));
        assertThrows(DataIntegrityViolationException.class, () -> checked.receipt(template, differentBuyer));
    }

    private void verifyCompetingDelivery(RedisCouponWallet wallet, SimpleMeterRegistry registry) {
        long id = create(3, 1);
        templates.publish(id);
        var template = wallet.selected(id);
        var writer = spy(rows);
        doAnswer(call -> {
            List<Grant> batch = call.getArgument(1);
            rows.persist(template, List.of(batch.get(1)));
            return call.callRealMethod();
        }).when(writer).persist(eq(template), argThat(batch -> batch.size() == 3));
        var replies = wallet(grants, writer, registry).accept(template, List.of(
                request(BUYER, "first"), request(BUYER + 1, "second"), request(BUYER + 2, "third")));
        for (var reply : replies) {
            assertEquals(CouponClaimReceipt.State.DELIVERED, reply.result().walletReceipt().state());
        }
        verify(writer).inspect(eq(template), argThat(batch -> batch.size() == 3));
        verify(writer).persist(eq(template), argThat(batch -> batch.size() == 2 && batch.get(0).buyer() == BUYER
                && batch.get(1).buyer() == BUYER + 2));
        assertEquals(0L, redis.opsForZSet().zCard(hash(id) + ":pending"));
        assertEquals("0", redis.opsForHash().get(hash(id), "remaining"));
        assertAccounts(id, 3);
    }

    private void assertLegacyStockBlocked(RedisCouponWallet wallet, long id) {
        var cleanup = new CouponStockReconcileJob(mapper, context.getBean(UserCouponMapper.class), redis,
                context.getBean(RedissonClient.class), context.getBean(LuaScriptExecutor.class),
                context.getBean(BusinessMetrics.class), context.getBean(CouponIssueMapper.class), 50);
        ReflectionTestUtils.setField(cleanup, "redisWallet", wallet);
        UserContext.set(BUYER, CommonConstant.ROLE_ADMIN);
        try {
            assertEquals(400, assertThrows(BizException.class, () -> templates.increaseStock(id, 1, "legacy-increase")).getCode());
            assertEquals(400, assertThrows(BizException.class, () -> cleanup.prepareReviewedStock(id)).getCode());
        } finally {
            UserContext.clear();
        }
    }

    private void verifyRecovery(RedisCouponWallet wallet, SimpleMeterRegistry registry) throws Exception {
        long id = create(4, 4);
        String path = path(id);
        templates.publish(id);
        var lostReply = spy(grants);
        doAnswer(call -> {
            call.callRealMethod();
            throw new IllegalStateException("allocation reply lost");
        }).when(lostReply).allocate(any(), anyList());
        var fault = http(wallet(lostReply, rows, registry), null, registry);
        assertEquals("UNKNOWN", data(fault, post(path + "/requests"), BUYER, "redis-lost").path("state").asText());
        var restarted = wallet(grants, rows, registry);
        var reader = http(restarted, null, registry);
        var pending = data(reader, get(path + "/receipt"), BUYER, "redis-lost");
        assertEquals("PENDING", pending.path("state").asText());
        makeRecoveryDue(id, "redis-lost");
        restarted.recover();
        var recovered = data(reader, get(path + "/receipt"), BUYER, "redis-lost");
        assertEquals("DELIVERED", recovered.path("state").asText());
        assertEquals(pending.path("claimId"), recovered.path("claimId"));

        var offline = spy(rows);
        doThrow(new TransactionSystemException("wallet offline")).when(offline).persist(any(), anyList());
        var waiting = data(http(wallet(grants, offline, registry), null, registry),
                post(path + "/requests"), BUYER, "wallet-offline");
        assertEquals("PENDING", waiting.path("state").asText());
        assertNull(rows.lookup(wallet.selected(id), BUYER, "wallet-offline"));
        var expediteRows = spy(rows);
        var expeditedWallet = wallet(grants, expediteRows, registry);
        try (var expedite = expedite(expeditedWallet, registry)) {
            var green = http(expeditedWallet, expedite, registry);
            assertEquals(404, call(green, post(path + "/expedite").param("orderId", "owned-order"),
                    BUYER, "never-granted").path("code").asInt());
            assertEquals("2", redis.opsForHash().get(hash(id), "remaining"));
            var delivered = data(green, post(path + "/expedite").param("orderId", "owned-order"), BUYER, "wallet-offline");
            assertEquals("DELIVERED", delivered.path("state").asText());
            assertEquals(waiting.path("claimId"), delivered.path("userCouponId"));
            verify(expediteRows).lookup(any(), eq(BUYER), eq("wallet-offline"));
            verify(expediteRows, never()).lookup(any(), anyList());
        }

        var commitReplyLost = spy(rows);
        doAnswer(call -> {
            call.callRealMethod();
            throw new TransactionSystemException("commit reply lost");
        }).when(commitReplyLost).persist(any(), anyList());
        var committed = data(http(wallet(grants, commitReplyLost, registry), null, registry),
                post(path + "/requests"), BUYER, "commit-lost");
        assertEquals("DELIVERED", committed.path("state").asText());
        var own = data(reader, get(path + "/receipt"), BUYER, "commit-lost");
        assertEquals("DELIVERED", own.path("state").asText());
        assertEquals(committed.path("claimId"), own.path("claimId"));

        String staleEpoch = "1".repeat(40) + ":" + "2".repeat(40);
        jdbc.update("UPDATE coupon_template SET redis_issue_epoch=? WHERE id=?", staleEpoch, id);
        redis.opsForHash().put(hash(id), "epoch", staleEpoch);
        assertEquals("UNKNOWN", data(reader, post(path + "/requests"), BUYER, "fenced").path("state").asText());
        assertEquals("1", redis.opsForHash().get(hash(id), "remaining"));
        assertEquals(own, data(reader, post(path + "/requests"), BUYER, "commit-lost"));
        assertAccounts(id, 3);
    }

    private void verifyExpiredRecovery(RedisCouponWallet wallet, SimpleMeterRegistry registry) throws Exception {
        long id = create(2, 2);
        templates.publish(id);
        var http = http(wallet, null, registry);
        var delivered = data(http, post(path(id) + "/requests"), BUYER, "delivered");
        var selected = wallet.selected(id);
        var allocation = grants.allocate(selected, List.of(request(BUYER, "expired"))).get(0);
        var stored = grants.lookup(selected, BUYER, "expired");
        assertEquals("NEW:" + stored, allocation);
        var grant = grants.grant(BUYER, "expired", stored);
        var end = LocalDateTime.now().minusMinutes(1).withNano(0);
        long allocated = end.minusMinutes(1).atZone(ZoneId.systemDefault()).toEpochSecond();
        jdbc.update("UPDATE coupon_template SET end_time=? WHERE id=?", end, id);
        redis.opsForHash().put(hash(id), "g:" + BUYER + ":expired", grant.id() + ":" + allocated);
        makeRecoveryDue(id, "expired");
        wallet.recover();
        var expired = data(http, get(path(id) + "/receipt"), BUYER, "expired");
        assertEquals("EXPIRED_UNDELIVERED", expired.path("state").asText());
        assertEquals(Long.toString(grant.id()), expired.path("claimId").asText());
        assertEquals(expired, data(http, post(path(id) + "/requests"), BUYER, "expired"));
        assertEquals(delivered, data(http, get(path(id) + "/receipt"), BUYER, "delivered"));
        assertEquals(0L, redis.opsForZSet().zCard(hash(id) + ":pending"));
        assertEquals(1L, context.getBean(UserCouponMapper.class).countByTemplate(id));
        assertEquals("0", redis.opsForHash().get(hash(id), "remaining"));
    }

    private void makeRecoveryDue(long id, String key) {
        makeRecoveryDue(id, BUYER, key);
    }

    private void makeRecoveryDue(long id, long buyer, String key) {
        redis.opsForZSet().add(hash(id) + ":pending", buyer + ":" + key, 0);
        redis.opsForZSet().add("coupon:redis-wallet:recovery", Long.toString(id), 0);
    }

    private RedisCouponWallet wallet(RedisCouponGrants allocator, RedisCouponWalletRows writer, SimpleMeterRegistry registry) {
        return new RedisCouponWallet(mapper, allocator, writer, context.getBeanProvider(CouponDeliverySignals.class), registry);
    }

    private MockMvc http(RedisCouponWallet wallet, CouponIssueExpediteService expedite, SimpleMeterRegistry registry) {
        var ledger = context.getBean(CouponIssueLedger.class);
        var metrics = new CouponIssueMetrics(registry);
        var batcher = new CouponIssueBatcher(ledger, metrics, 16, 32, 2000);
        ReflectionTestUtils.setField(batcher, "redisWallet", wallet);
        var requests = new CouponIssueRequests(ledger, context.getBean(CouponIssueSnapshot.class), metrics,
                context.getBean(BusinessMetrics.class), mock(), batcher);
        var mapper = context.getBean(UserCouponMapper.class);
        var walletCache = new UserCouponCacheService(redis, mapper, context.getBean(CacheReadMetrics.class));
        ReflectionTestUtils.setField(walletCache, "directWalletReads", true);
        var coupons = new CouponServiceImpl(requests, mapper, context.getBean(OrderFeignClient.class),
                walletCache, context.getBean(DataSource.class));
        return MockMvcBuilders.standaloneSetup(new CouponController(coupons, requests, expedite))
                .setMessageConverters(new MappingJackson2HttpMessageConverter(context.getBean(ObjectMapper.class)))
                .setControllerAdvice(new GlobalExceptionHandler())
                .addInterceptors(context.getBean(UserContextInterceptor.class)).build();
    }

    private CouponIssueExpediteService expedite(RedisCouponWallet wallet, SimpleMeterRegistry registry) {
        var orderClient = mock(OrderFeignClient.class);
        var order = new OrderQueryResult();
        order.setUserId(BUYER);
        order.setOrderId("owned-order");
        order.setTotalAmount(BigDecimal.TEN);
        order.setMerchantId(MERCHANT);
        order.setStatus(0);
        when(orderClient.getOrder("owned-order", BUYER)).thenReturn(R.ok(order));
        var service = new CouponIssueExpediteService(context.getBean(CouponIssueMapper.class),
                context.getBean(CouponIssueSnapshot.class), context.getBean(CouponIssueDelivery.class),
                orderClient, registry, true, 2, 4, 1000, 4);
        service.configureRedisWallet(wallet);
        return service;
    }

    private long create(int total, int limit) {
        var dto = new CouponTemplateCreateDTO();
        dto.setRedisIssuance(true);
        dto.setName("Redis wallet sample");
        dto.setType(1);
        dto.setDiscountValue(BigDecimal.ONE);
        dto.setTotal(total);
        dto.setPerUserLimit(limit);
        dto.setStartTime(LocalDateTime.now().minusHours(1));
        dto.setEndTime(LocalDateTime.now().plusDays(2));
        long id = templates.create(dto, MERCHANT);
        created.add(id);
        return id;
    }

    private void assertAccounts(long id, int count) {
        assertEquals((long) count, context.getBean(UserCouponMapper.class).countByTemplate(id));
        assertEquals(0, mapper.findReadOnly(id).getReceived());
        assertEquals(0L, context.getBean(CouponIssueMapper.class).pending(id));
        assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponStock(id))));
        assertEquals(count, jdbc.queryForObject("SELECT COUNT(*) FROM user_coupon WHERE template_id=? AND merchant_id=? "
                + "AND request_key IS NOT NULL AND expire_time>create_time", Integer.class, id, MERCHANT));
    }

    private void cleanup() {
        redis.delete(RedisKey.userUnusedCouponZSet(BUYER));
        redis.delete(RedisKey.userUnusedCouponZSet(KAFKA_BUYER));
        for (long id : created) {
            jdbc.update("DELETE FROM coupon_settlement WHERE template_id=?", id);
            jdbc.update("DELETE FROM user_coupon WHERE template_id=?", id);
            jdbc.update("DELETE FROM coupon_template_audit_log WHERE template_id=?", id);
            jdbc.update("DELETE FROM coupon_template WHERE id=?", id);
            redis.delete(List.of(hash(id), hash(id) + ":pending", RedisKey.couponTemplateCache(id)));
            redis.opsForZSet().remove("coupon:redis-wallet:recovery", Long.toString(id));
        }
    }

    private JsonNode data(MockMvc http, MockHttpServletRequestBuilder request, long buyer, String key) throws Exception {
        var body = call(http, request, buyer, key);
        assertEquals(0, body.path("code").asInt(), body.toString());
        return body.path("data");
    }

    private JsonNode call(MockMvc http, MockHttpServletRequestBuilder request, long buyer, String key) throws Exception {
        var token = context.getBean(JwtUtil.class).generateToken(buyer, "redis-buyer");
        var reply = http.perform(request.header("Authorization", "Bearer " + token).header("Idempotency-Key", key))
                .andExpect(status().isOk()).andReturn().getResponse();
        return context.getBean(ObjectMapper.class).readTree(reply.getContentAsString());
    }

    private static Request request(long buyer, String key) {
        return new Request(buyer, key, "redis-wallet-fixture");
    }

    private static String path(long template) {
        return "/api/coupon/claim/" + template;
    }

    private static String hash(long template) {
        return "coupon:redis-wallet:{" + template + "}";
    }
}
