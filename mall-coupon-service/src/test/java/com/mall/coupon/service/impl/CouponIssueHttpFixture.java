package com.mall.coupon.service.impl;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.JwtUtil;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.CouponTemplateService;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.ApplicationContext;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

public final class CouponIssueHttpFixture {
    private final ApplicationContext context;
    private final MockMvc http;
    private final ObjectMapper json;
    private final StringRedisTemplate redis;
    private final CouponTemplateService templates;
    private final CouponIssueMapper issues;
    private final UserCouponMapper wallets;
    private final CouponTemplateMapper totals;
    private final JdbcTemplate jdbc;
    private final Map<Long, String> tokens;

    public CouponIssueHttpFixture(ApplicationContext context) {
        this.context = context;
        http = context.getBean(MockMvc.class);
        json = context.getBean(ObjectMapper.class);
        redis = context.getBean(StringRedisTemplate.class);
        templates = context.getBean(CouponTemplateService.class);
        issues = context.getBean(CouponIssueMapper.class);
        wallets = context.getBean(UserCouponMapper.class);
        totals = context.getBean(CouponTemplateMapper.class);
        jdbc = context.getBean(JdbcTemplate.class);
        var jwt = context.getBean(JwtUtil.class);
        tokens = Map.of(13013L, jwt.generateToken(13013L, "claim-first"), 13014L, jwt.generateToken(13014L, "claim-second"),
                13015L, jwt.generateToken(13015L, "claim-third"));
    }

    public void exercise() throws Exception {
        var data = new CouponTemplateCreateDTO();
        data.setName("Issued receipt sample");
        data.setType(1);
        data.setDiscountValue(new BigDecimal("1.50"));
        data.setTotal(3);
        data.setPerUserLimit(2);
        data.setStartTime(LocalDateTime.now().minusHours(2));
        data.setEndTime(LocalDateTime.now().plusDays(2));
        for (boolean keyedFirst : List.of(true, false)) {
            data.setTotal(1);
            verifyStaleReplicaCannotSupplyAnotherGrant(data, keyedFirst);
        }
        data.setTotal(4);
        verifyBatchRefusal(data);
        data.setTotal(3);
        verifyCommittedHold(data);
        long template = templates.create(data);
        try {
            templates.publish(template);
            String claim = "/api/coupon/claim/" + template;
            assertFalse(call(get(claim + "/receipt"), 13013, "A", 0).hasNonNull("data"));
            call(post(claim + "/requests"), 13013, null, 400);
            call(post(claim + "/requests"), 13013, "key with blanks", 400);
            verifyOrphanRecovery(template);
            String original = simultaneousRetries(claim);
            var row = issues.request(template, 13013, "A");
            assertEquals(original, Long.toString(row.claimId()));
            assertEquals("2", redis.opsForValue().get(RedisKey.couponStock(template)));
            assertEquals("1", redis.opsForHash().get(RedisKey.couponClaimHash(template), "13013"));
            assertFalse(call(get(claim + "/receipt"), 13014, "A", 0).hasNonNull("data"));
            var second = call(post(claim + "/requests"), 13013, "a", 0).path("data");
            assertFalse(original.equals(second.path("claimId").asText()));
            call(post(claim + "/requests"), 13013, "third", 1005);
            call(post(claim + "/requests"), 13014, "A", 0);
            call(post(claim + "/requests"), 13015, "A", 1004);
            await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
                assertEquals(0L, issues.pending(template));
                assertEquals(3, totals.selectById(template).getReceived());
                assertEquals(2, wallets.countByUserAndTemplate(13013L, template));
                assertEquals(1, wallets.countByUserAndTemplate(13014L, template));
                assertEquals("0", redis.opsForValue().get(RedisKey.couponStock(template)));
                assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponClaimPayloads(template))));
                assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponClaimsDue(template))));
                assertFalse(Boolean.TRUE.equals(redis.hasKey("coupon:{" + template + "}:claim:requests")));
            });
            assertEquals(13013L, wallets.selectById(row.claimId()).getUserId());
            templates.terminate(template);
            var previous = call(post(claim), 13013, "A", 0).path("data");
            assertEquals("DELIVERED", previous.path("state").asText());
            assertEquals(original, previous.path("userCouponId").asText());
            assertEquals(previous, call(get(claim + "/receipt"), 13013, "A", 0).path("data"));
            call(post(claim + "/requests"), 13015, "new", 1003);
        } finally {
            cleanup(template);
        }
    }

    private void verifyStaleReplicaCannotSupplyAnotherGrant(CouponTemplateCreateDTO data, boolean keyedFirst) throws Exception {
        long template = templates.create(data);
        try {
            templates.publish(template);
            String path = "/api/coupon/claim/" + template;
            if (keyedFirst) {
                call(post(path + "/requests"), 13013, "only", 0);
            } else {
                assertEquals(0, legacy(path, 13013).get("code").asInt());
            }
            await().atMost(Duration.ofSeconds(45)).until(() -> totals.selectById(template).getReceived() == 1);
            redis.opsForValue().set(RedisKey.couponStock(template), "1", Duration.ofHours(1));
            if (keyedFirst) {
                assertEquals(1004, legacy(path, 13014).get("code").asInt());
            } else {
                call(post(path + "/requests"), 13014, "other", 1004);
            }
            assertEquals(1L, wallets.countByTemplate(template));
            assertEquals(0L, issues.pending(template));
        } finally {
            cleanup(template);
        }
    }

    public void verifyPreparedLedger() {
        verifyPreparedLedger(false);
    }

    public void verifyPreparedLedger(boolean combined) {
        verifyPreparedLedger(combined, false);
    }

    public void verifyPreparedLedger(boolean combined, boolean preflight) {
        var data = new CouponTemplateCreateDTO();
        data.setName("Bound issue keys");
        data.setType(1);
        data.setDiscountValue(new BigDecimal("1.50"));
        data.setTotal(combined ? 4 : 3);
        data.setPerUserLimit(2);
        data.setStartTime(LocalDateTime.now().minusHours(2));
        data.setEndTime(LocalDateTime.now().plusDays(2));
        long template = templates.create(data);
        var registry = new SimpleMeterRegistry();
        try {
            templates.publish(template);
            var store = new CouponIssueBatchStore(context.getBean(javax.sql.DataSource.class), registry);
            assertTrue(store.enabled());
            var ids = context.getBean(IdGenerator.class);
            var prior = new CouponIssue(ids.nextId(), template, 13013, null, "q", 1, "{}", "rollback", 0, false);
            var single = List.of(new RequestKey(13013, "q"));
            new TransactionTemplate(context.getBean(PlatformTransactionManager.class)).executeWithoutResult(status -> {
                assertEquals(1, store.insert(List.of(prior)));
                assertEquals(List.of(prior), store.find(template, single));
                status.setRollbackOnly();
            });
            assertTrue(store.find(template, single).isEmpty());
            var ledger = new CouponIssueLedger(totals, issues, context.getBean(CouponIssueWallet.class),
                    context.getBean(CouponIssueHolds.class), context.getBean(CouponIssueSnapshot.class),
                    context.getBean(CouponIssueTransactions.class), ids, context.getBean(CouponIssueMetrics.class),
                    context.getBean(CouponClaimReservations.class), combined);
            ledger.attachBatchStore(store);
            ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read",
                    Boolean.toString(combined)).withProperty("mall.coupon.issue.combined-preflight",
                    Boolean.toString(preflight)).withProperty("mall.coupon.issue.single-preflight",
                    Boolean.toString(preflight)).withProperty("mall.coupon.issue.reuse-created-dispatch",
                    Boolean.toString(preflight)), registry);
            var batch = List.of(new Request(13013, "q", "first"), new Request(13013, "Q", "case"),
                    new Request(13014, "q", "other"), new Request(13013, "q", "repeat"));
            var answers = ledger.acceptBatch(template, batch);
            if (preflight) {
                var tx = context.getBean(CouponIssueTransactions.class);
                assertTrue(tx.commit(() -> store.bucketView(template, List.of(13015L, 13013L))).history());
                assertFalse(tx.commit(() -> store.bucketView(template, List.of(13015L))).history());
            }
            assertEquals(preflight ? 3 : 0,
                    registry.get("mall.coupon.issue.preflight.requests").tag("outcome", "fresh").counter().count());
            if (preflight) {
                var snapshots = context.getBean(CouponIssueSnapshot.class);
                for (var answer : answers) {
                    var event = answer.result().takeCreated();
                    if (answer.result().created()) {
                        var row = answer.result().issue();
                        var stored = issues.request(template, row.userId(), row.requestKey());
                        CouponIssueSnapshot.verify(event, snapshots.decode(stored));
                        assertEquals(stored.traceId(), event.getOriginTraceId());
                    } else {
                        assertNull(event);
                    }
                    assertNull(answer.result().takeCreated());
                }
                assertTrue(store.freshWallet(template, List.of(13013L, 13015L)).isEmpty());
                assertEquals(Map.of(), store.freshWallet(template, List.of(13015L)).orElseThrow());
            }
            var created = answers.stream().map(CouponIssueLedger.Outcome::result)
                    .filter(CouponIssueLedger.Acceptance::created).map(CouponIssueLedger.Acceptance::issue).toList();
            assertEquals(3, created.size());
            assertEquals(created.get(0), answers.get(3).result().issue());
            assertEquals(1, store.find(template, List.of(new RequestKey(13013, "Q"), new RequestKey(13014, "Q"))).size());
            assertEquals(created.get(0).claimId(), issues.request(template, 13013, "q").claimId());
            if (combined) {
                var delivery = new CouponIssueDelivery(ledger, context.getBean(CouponIssueWallet.class),
                        context.getBean(CouponIssueSnapshot.class), context.getBean(CouponIssueHolds.class),
                        context.getBean(CouponClaimReservations.class), context.getBean(UserCouponCacheService.class),
                        redis, issues, context.getBean(CouponIssueMetrics.class), context.getBean(CouponIssueShardExecutor.class));
                delivery.recover(List.of(created.get(0)));
                assertEquals(1, totals.selectById(template).getReceived());
                var summary = context.getBean(CouponIssueTransactions.class)
                        .commit(() -> store.quota(template, List.of(13013L, 13014L)));
                assertTrue(summary.contains(new CouponIssueMapper.BatchQuota(null, null, 2L)));
                assertTrue(summary.contains(new CouponIssueMapper.BatchQuota(13013L, 2L, null)));
                delivery.recover(created);
                assertEquals(2, registry.get("mall.coupon.issue.ledger.summaries").counter().count());
                assertEquals(2, registry.get("mall.coupon.issue.ledger.confirmations").counter().count());
            } else {
                context.getBean(CouponIssueDelivery.class).recover(created);
            }
            var replay = ledger.acceptBatch(template, batch);
            assertEquals(preflight ? 3 : 0,
                    registry.get("mall.coupon.issue.preflight.requests").tag("outcome", "history").counter().count());
            assertEquals(0, registry.get("mall.coupon.issue.preflight.requests").tag("outcome", "failed").counter().count());
            for (int index = 0; index < replay.size(); index++) {
                var response = replay.get(index).result();
                assertFalse(response.created());
                assertTrue(response.issue().delivered());
                assertEquals(answers.get(index).result().issue().claimId(), response.issue().claimId());
            }
            assertEquals(3, totals.selectById(template).getReceived());
            assertEquals(3, wallets.countByTemplate(template));
            assertEquals(0L, issues.pending(template));
            assertEquals(combined ? "1" : "0", redis.opsForValue().get(RedisKey.couponStock(template)));
            if (preflight) {
                var last = ledger.accept(template, 13015L, "last");
                var retried = ledger.accept(template, 13015L, "last");
                assertTrue(last.created());
                assertFalse(retried.created());
                assertEquals(last.issue().claimId(), retried.issue().claimId());
                assertEquals(1, registry.get("mall.coupon.issue.single.preflight.hits").counter().count());
                assertEquals(4, registry.get("mall.coupon.issue.preflight.requests").tag("outcome", "history").counter().count());
                context.getBean(CouponIssueDelivery.class).recover(List.of(last.issue()));
                assertEquals(4, totals.selectById(template).getReceived());
                assertEquals(4, wallets.countByTemplate(template));
                assertEquals(0L, issues.pending(template));
                assertEquals("0", redis.opsForValue().get(RedisKey.couponStock(template)));
            }
        } finally {
            registry.close();
            cleanup(template);
        }
    }

    public void verifyPreparedWallet() {
        var data = new CouponTemplateCreateDTO();
        data.setName("Prepared wallet verification");
        data.setType(1);
        data.setDiscountValue(new BigDecimal("1.50"));
        data.setTotal(3);
        data.setPerUserLimit(1);
        data.setStartTime(LocalDateTime.now().minusHours(2));
        data.setEndTime(LocalDateTime.now().plusDays(2));
        long template = templates.create(data);
        var registry = new SimpleMeterRegistry();
        try {
            templates.publish(template);
            var source = context.getBean(javax.sql.DataSource.class);
            var writer = new CouponWalletBatchWriter(source, registry);
            assertTrue(writer.enabled());
            var wallet = new CouponIssueWallet(wallets, context.getBean(CouponIssueTransactions.class), source);
            wallet.configureWriter(writer);
            var ids = context.getBean(IdGenerator.class);
            var current = totals.selectById(template);
            var now = LocalDateTime.now().withNano(0);
            var first = CouponIssueSnapshot.create(current, 13013, ids.nextId(), now);
            var second = CouponIssueSnapshot.create(current, 13014, ids.nextId(), now);
            var third = CouponIssueSnapshot.create(current, 13015, ids.nextId(), now);
            wallet.materialize(List.of(first));
            wallet.materialize(List.of(first, second));
            wallet.materialize(List.of(first, second));
            assertEquals(2, wallets.countByTemplate(template));
            var preflight = new CouponIssueBatchStore(source, registry);
            assertTrue(preflight.sharesWallet(wallet));
            var transactions = context.getBean(CouponIssueTransactions.class);
            var view = transactions.commit(() -> preflight.bucketView(template, List.of(13013L, 13014L, 13015L)));
            assertEquals(current, view.template());
            assertFalse(view.history());
            assertEquals(Map.of(13013L, 1L, 13014L, 1L),
                    preflight.freshWallet(template, List.of(13013L, 13014L, 13015L)).orElseThrow());
            CouponIssueSnapshot.verify(first, wallets.selectById(first.getId()));
            CouponIssueSnapshot.verify(second, wallets.selectById(second.getId()));
            var conflict = CouponIssueSnapshot.create(current, 13015, second.getId(), now);
            assertThrows(DataIntegrityViolationException.class, () -> wallet.materialize(List.of(third, conflict)));
            assertNull(wallets.selectById(third.getId()));
            assertEquals(2, wallets.countByTemplate(template));
            CouponIssueSnapshot.verify(second, wallets.selectById(second.getId()));
            assertEquals(7, registry.get("mall.coupon.issue.wallet.bound").counter().count());
            data.setName("Second wallet template");
            long other = templates.create(data);
            try {
                templates.publish(other);
                var another = totals.selectById(other);
                var mismatched = CouponIssueSnapshot.create(another, 13014, second.getId(), now);
                assertThrows(DataIntegrityViolationException.class,
                        () -> wallet.materializeTogether("single", List.of(third, mismatched)));
                assertNull(wallets.selectById(third.getId()));
                var independent = CouponIssueSnapshot.create(another, 13015, ids.nextId(), now);
                wallet.materializeTogether("single", List.of(third, independent));
                wallet.materializeTogether("single", List.of(independent, third));
                CouponIssueSnapshot.verify(third, wallets.selectById(third.getId()));
                CouponIssueSnapshot.verify(independent, wallets.selectById(independent.getId()));
                assertEquals(3, wallets.countByTemplate(template));
                assertEquals(1, wallets.countByTemplate(other));
            } finally {
                cleanup(other);
            }
        } finally {
            registry.close();
            cleanup(template);
        }
    }

    public void recoverAsyncAdmissionWithoutFirstSend() throws Exception {
        var data = new CouponTemplateCreateDTO();
        data.setName("Asynchronous coupon acceptance recovery");
        data.setType(1);
        data.setDiscountValue(new BigDecimal("1.50"));
        data.setTotal(1);
        data.setPerUserLimit(1);
        data.setStartTime(LocalDateTime.now().minusHours(2));
        data.setEndTime(LocalDateTime.now().plusDays(2));
        long template = templates.create(data);
        String key = "worker-retry";
        String topic = CommonConstant.MQ_TOPIC_COUPON_ISSUE;
        try {
            templates.publish(template);
            KafkaTemplate<String, Object> sender = mock();
            when(sender.send(eq(topic), anyString(), any(CouponClaimMessage.class)))
                    .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("offline")));
            String id;
            var registry = new SimpleMeterRegistry();
            try (var workers = new CouponAdmissionWorkers(2, 8, registry)) {
                var ledger = context.getBean(CouponIssueLedger.class);
                var metrics = new CouponIssueMetrics(registry);
                var batcher = new CouponIssueBatcher(ledger, metrics, 4, 8, 5000);
                batcher.configureWorkers(workers);
                var requests = new CouponIssueRequests(ledger, context.getBean(CouponIssueSnapshot.class),
                        metrics, mock(BusinessMetrics.class), sender, batcher);
                UserContext.set(13015L);
                try {
                    id = requests.acceptAsync(template, key).toCompletableFuture().get(15, TimeUnit.SECONDS).claimId();
                } finally {
                    UserContext.clear();
                }
                assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "dispatch_failed").counter().count());
                verify(sender).send(eq(topic), eq(id), any(CouponClaimMessage.class));
            } finally {
                registry.close();
            }
            var recorded = issues.request(template, 13015, key);
            assertEquals(id, Long.toString(recorded.claimId()));
            var recovery = context.getBean(CouponIssueDelivery.class);
            recovery.recover(List.of(recorded));
            recovery.recover(List.of(recorded));
            var receipt = call(post("/api/coupon/claim/" + template + "/requests"), 13015, key, 0).path("data");
            assertEquals(id, receipt.path("claimId").asText());
            assertEquals("DELIVERED", receipt.path("state").asText());
            assertEquals(13015L, wallets.selectById(recorded.claimId()).getUserId());
            assertEquals(1, wallets.countByTemplate(template));
            assertEquals(1, totals.selectById(template).getReceived());
            assertEquals(0L, issues.pending(template));
            assertEquals("0", redis.opsForValue().get(RedisKey.couponStock(template)));
        } finally {
            cleanup(template);
        }
    }

    public void recoverWithoutKafkaConsumer(String brokers) throws Exception {
        var listener = context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers().stream()
                .filter(item -> CommonConstant.MQ_GROUP_COUPON_ISSUE.equals(item.getGroupId()))
                .findFirst().orElseThrow();
        var partition = new TopicPartition(CommonConstant.MQ_TOPIC_COUPON_ISSUE, 0);
        var data = new CouponTemplateCreateDTO();
        data.setName("SQL recovery before Kafka replay");
        data.setType(1);
        data.setDiscountValue(new BigDecimal("1.50"));
        data.setTotal(1);
        data.setPerUserLimit(1);
        data.setStartTime(LocalDateTime.now().minusHours(2));
        data.setEndTime(LocalDateTime.now().plusDays(2));
        long template = templates.create(data);
        try (var admin = Admin.create(Map.of("bootstrap.servers", brokers))) {
            listener.stop();
            assertFalse(listener.isRunning());
            templates.publish(template);
            long before = highWatermark(admin, partition);
            String path = "/api/coupon/claim/" + template;
            String key = "suspended-listener";
            var original = call(post(path + "/requests"), 13015, key, 0).path("data");
            assertEquals("PENDING", original.path("state").asText());
            String id = original.path("claimId").asText();
            await().atMost(Duration.ofSeconds(20)).until(() -> highWatermark(admin, partition) == before + 1);
            await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
                var row = issues.request(template, 13015, key);
                assertTrue(row.delivered() && row.attempts() > 0);
                assertEquals(id, Long.toString(row.claimId()));
                assertEquals(1, totals.selectById(template).getReceived());
                assertEquals(1, wallets.countByTemplate(template));
                assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponClaimsDue(template))));
            });
            assertFalse(listener.isRunning());
            assertEquals("DELIVERED", call(get(path + "/receipt"), 13015, key, 0).path("data").path("state").asText());
            listener.start();
            await().atMost(Duration.ofSeconds(45)).until(() -> {
                var committed = admin.listConsumerGroupOffsets(CommonConstant.MQ_GROUP_COUPON_ISSUE)
                        .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(partition);
                return committed != null && committed.offset() > before;
            });
            assertEquals(id, call(post(path + "/requests"), 13015, key, 0).path("data").path("claimId").asText());
            assertEquals(1, wallets.countByTemplate(template));
            assertEquals(1, totals.selectById(template).getReceived());
            assertEquals(0, issues.pending(template));
            assertEquals("0", redis.opsForValue().get(RedisKey.couponStock(template)));
        } finally {
            if (!listener.isRunning()) {
                listener.start();
            }
            cleanup(template);
        }
    }

    private long highWatermark(Admin admin, TopicPartition partition) throws Exception {
        return admin.listOffsets(Map.of(partition, OffsetSpec.latest())).all().get(5, TimeUnit.SECONDS).get(partition).offset();
    }

    private JsonNode legacy(String path, long user) throws Exception {
        var response = http.perform(post(path).header("Authorization", "Bearer " + tokens.get(user))).andReturn().getResponse();
        assertEquals(200, response.getStatus());
        var result = json.readTree(response.getContentAsByteArray());
        assertFalse(result.hasNonNull("data"));
        return result;
    }

    private void cleanup(long template) {
        jdbc.update("DELETE FROM user_coupon WHERE template_id=?", template);
        jdbc.update("DELETE FROM coupon_claim_issue WHERE template_id=?", template);
        jdbc.update("DELETE FROM coupon_template_audit_log WHERE template_id=?", template);
        jdbc.update("DELETE FROM coupon_template WHERE id=?", template);
        redis.delete(List.of(RedisKey.couponStock(template), RedisKey.couponStockTotal(template), RedisKey.couponStatus(template),
                RedisKey.couponClaimHash(template), RedisKey.couponTemplateCache(template), RedisKey.couponClaimRevision(template),
                RedisKey.couponClaimPayloads(template), RedisKey.couponClaimsDue(template), RedisKey.couponClaimRequests(template)));
    }

    private String simultaneousRetries(String path) throws Exception {
        var pool = Executors.newFixedThreadPool(4);
        try {
            Callable<String> claim = () -> call(post(path + "/requests"), 13013, "A", 0).path("data").path("claimId").textValue();
            var pending = pool.invokeAll(List.of(claim, claim, claim, claim), 20, TimeUnit.SECONDS);
            String original = call(get(path + "/receipt"), 13013, "A", 0).path("data").path("claimId").textValue();
            assertTrue(original != null && original.matches("[0-9]{16,19}"));
            for (var answer : pending) {
                assertEquals(original, answer.get());
            }
            return original;
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private void verifyBatchRefusal(CouponTemplateCreateDTO data) {
        long template = templates.create(data);
        try {
            templates.publish(template);
            var holds = context.getBean(CouponIssueHolds.class);
            var ids = context.getBean(IdGenerator.class);
            var first = new CouponIssue(ids.nextId(), template, 13014, null, "old-1", 1, "{}", "old", 0, false);
            var second = new CouponIssue(ids.nextId(), template, 13014, null, "old-2", 2, "{}", "old", 0, false);
            holds.reserve(first, 2, 4);
            holds.reserve(second, 2, 3);
            var ledger = context.getBean(CouponIssueLedger.class);
            var requests = List.of(new Request(13013, "A", "batch-first"), new Request(13014, "B", "batch-refused"),
                    new Request(13015, "C", "batch-last"), new Request(13013, "A", "batch-duplicate"));
            var results = ledger.acceptBatch(template, requests);
            var prefix = results.get(0).result();
            var tail = results.get(2).result();
            assertTrue(prefix.created() && tail.created());
            assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), assertThrows(BizException.class, results.get(1)::result).getCode());
            assertNull(issues.request(template, 13014, "B"));
            assertEquals(prefix.issue(), results.get(3).result().issue());
            assertFalse(results.get(3).result().created());
            assertEquals("0", redis.opsForValue().get(RedisKey.couponStock(template)));
            assertEquals("1", redis.opsForHash().get(RedisKey.couponClaimHash(template), "13013"));
            assertTrue(holds.recover(template, Long.toString(first.claimId())));
            assertTrue(holds.recover(template, Long.toString(second.claimId())));
            context.getBean(CouponIssueDelivery.class).recover(List.of(prefix.issue(), tail.issue()));
            assertEquals(2, totals.selectById(template).getReceived());
            assertEquals(2, wallets.countByTemplate(template));
            assertEquals(0, issues.pending(template));
            assertEquals("2", redis.opsForValue().get(RedisKey.couponStock(template)));
            assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponClaimPayloads(template))));
            assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponClaimsDue(template))));
            assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponClaimRequests(template))));
        } finally {
            cleanup(template);
        }
    }

    private void verifyCommittedHold(CouponTemplateCreateDTO data) {
        long template = templates.create(data);
        try {
            templates.publish(template);
            var holds = context.getBean(CouponIssueHolds.class);
            var tx = context.getBean(CouponIssueTransactions.class);
            var ids = context.getBean(IdGenerator.class);
            var late = new CouponIssue(ids.nextId(), template, 13013, null, "late", 1, "{}", "fixture", 0, false);
            var owner = context.getBean(CouponIssueLedger.class).accept(template, 13013, "late").issue();
            assertEquals(1, issues.lease(List.of(owner.claimId())));
            String id = Long.toString(owner.claimId());
            String marker = redis.<String, String>opsForHash().get(RedisKey.couponClaimPayloads(template), id);
            String digest = marker.substring(marker.lastIndexOf(':') + 1);
            var keys = List.of(RedisKey.couponStock(template), RedisKey.couponClaimHash(template),
                    RedisKey.couponStatus(template), RedisKey.couponClaimPayloads(template),
                    RedisKey.couponClaimsDue(template), RedisKey.couponClaimRevision(template),
                    RedisKey.couponClaimRequests(template), RedisKey.couponClaimToken(template, late.claimId()),
                    RedisKey.couponClaimTicket(template, late.userId(), digest));
            var scripts = context.getBean(LuaScriptExecutor.class);
            String script = "lua/coupon_issue_hold.lua";
            assertEquals(List.of(-6L, owner.claimId()), scripts.execute(script, keys, "reserve", late.claimId(),
                    late.userId(), digest, 2, 3));
            assertEquals(-5L, scripts.execute(script, keys, "reserve", late.claimId(), late.userId(), digest, 2, 3, ids.nextId()).get(0));
            assertThrows(DataIntegrityViolationException.class, () -> tx.commit(() -> {
                totals.findForPublish(template);
                holds.reserve(late, 2, 2);
                return true;
            }));
            assertFalse(holds.recover(template, Long.toString(late.claimId())));
            assertEquals(id, redis.opsForHash().get(RedisKey.couponClaimRequests(template), marker));
            assertEquals(id, redis.opsForValue().get(RedisKey.couponClaimTicket(template, late.userId(), digest)));
            context.getBean(CouponIssueDelivery.class).recover(List.of(owner));
            assertTrue(issues.find(owner.claimId()).delivered());
            assertEquals(1L, wallets.countByTemplate(template));
            assertEquals(-5L, scripts.execute(script, keys, "reserve", late.claimId(), late.userId(), digest, 2, 3, id).get(0));
            assertEquals("2", redis.opsForValue().get(RedisKey.couponStock(template)));
            assertEquals("1", redis.opsForHash().get(RedisKey.couponClaimHash(template), "13013"));
        } finally {
            cleanup(template);
        }
    }

    private void verifyOrphanRecovery(long template) {
        var holds = context.getBean(CouponIssueHolds.class);
        var ids = context.getBean(IdGenerator.class);
        var first = new CouponIssue(ids.nextId(), template, 13013, null, "rolled-back", 1, "{}", "fixture", 0, false);
        var retry = new CouponIssue(ids.nextId(), template, 13013, null, "rolled-back", 1, "{}", "fixture", 0, false);
        holds.reserve(first, 2, 3);
        redis.delete(RedisKey.couponClaimRequests(template));
        new TransactionTemplate(context.getBean(PlatformTransactionManager.class)).executeWithoutResult(status -> {
            totals.findForPublish(template);
            assertEquals(1, issues.insert(List.of(retry)));
            holds.reserve(retry, 2, 3);
            status.setRollbackOnly();
        });
        assertEquals("2", redis.opsForValue().get(RedisKey.couponStock(template)));
        holds.finish(first);
        assertFalse(holds.recover(template, Long.toString(first.claimId())));
        var reservations = context.getBean(CouponClaimReservations.class);
        String due = RedisKey.couponClaimsDue(template);
        String id = Long.toString(retry.claimId());
        redis.delete(due);
        assertEquals(1, reservations.restoreMissingDeadlines(template, 100));
        Double restored = redis.opsForZSet().score(due, id);
        assertTrue(restored != null && restored > 0);
        assertEquals(0, reservations.restoreMissingDeadlines(template, 100));
        assertEquals(restored, redis.opsForZSet().score(due, id));
        redis.delete(RedisKey.couponClaimPayloads(template));
        assertTrue(holds.recover(template, Long.toString(retry.claimId())));
        assertFalse(holds.recover(template, Long.toString(retry.claimId())));
        assertEquals("3", redis.opsForValue().get(RedisKey.couponStock(template)));
        assertFalse(Boolean.TRUE.equals(redis.hasKey(RedisKey.couponClaimHash(template))));
    }

    private JsonNode call(MockHttpServletRequestBuilder request, long user, String key, int expected) throws Exception {
        request.header("Authorization", "Bearer " + tokens.get(user)).param("receiptVersion", "2");
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        var response = http.perform(request).andReturn().getResponse();
        assertEquals(200, response.getStatus());
        JsonNode body = json.readTree(response.getContentAsByteArray());
        assertEquals(expected, body.path("code").asInt(-1));
        return body;
    }
}
