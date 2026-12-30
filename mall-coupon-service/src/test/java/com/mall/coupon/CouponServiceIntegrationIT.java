package com.mall.coupon;

import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.OrderPaidMessage;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.common.exception.BizException;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.controller.CouponTemplateController;
import com.mall.coupon.consumer.CouponClaimConsumer;
import com.mall.coupon.consumer.OrderCancelCouponRefundConsumer;
import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.CouponTemplateAuditLog;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.dto.CouponTemplateIncreaseStockDTO;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponExpirationFixture;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.CouponTemplateAuditLogMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.job.CouponClaimRecoveryJob;
import com.mall.coupon.job.CouponReconcileRaceFixture;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.CouponService;
import com.mall.coupon.service.CouponTemplateService;
import com.mall.coupon.service.CouponMerchantAccess;
import com.mall.coupon.service.CouponSettlementService;
import com.mall.coupon.service.impl.CouponIssueHolds;
import com.mall.coupon.service.impl.CouponIssueLedger;
import com.mall.coupon.service.impl.CouponIssueMetrics;
import com.mall.coupon.service.impl.CouponIssueSnapshot;
import com.mall.coupon.service.impl.CouponIssueTransactions;
import com.mall.coupon.service.impl.CouponIssueWallet;
import com.mall.coupon.service.impl.CouponLockExpirationTest;
import com.mall.coupon.service.impl.GuardedRedemptionMysqlFixture;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.context.ApplicationContext;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;

@SpringBootTest(classes = CouponServiceApplication.class)
@AutoConfigureMockMvc
@ActiveProfiles("local")
@Tag("container-integration")
class CouponServiceIntegrationIT {

    private static final String ADMIN_ACCESS = java.util.UUID.randomUUID().toString();

    private static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("mall_coupon")
                    .withCreateContainerCmdModifier(command -> command.getHostConfig().withMemory(640L << 20).withMemorySwap(640L << 20))
                    .withTmpFs(Map.of("/var/lib/mysql", "rw,nosuid,size=512m,mode=1777"))
                    .withCommand(
                            "--character-set-server=utf8mb4",
                            "--collation-server=utf8mb4_unicode_ci",
                            "--default-time-zone=+08:00",
                            "--skip-log-bin",
                            "--innodb-flush-log-at-trx-commit=0",
                            "--innodb-doublewrite=0",
                            "--innodb-buffer-pool-size=128M");

    private static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
                    .withExposedPorts(6379)
                    .withCreateContainerCmdModifier(command -> command.getHostConfig().withMemory(96L << 20).withMemorySwap(96L << 20))
                    .withCommand("redis-server", "--save", "", "--appendonly", "no");

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.2"))
                    .withTmpFs(Map.of("/tmp/kraft-combined-logs", "rw,nosuid,size=128m,mode=1777"))
                    .withCreateContainerCmdModifier(command -> command.getHostConfig().withMemory(512L << 20).withMemorySwap(512L << 20))
                    .withEnv("KAFKA_LOG_CLEANER_DEDUPE_BUFFER_SIZE", "4194304")
                    .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx256m");

    static {
        MYSQL.start();
        REDIS.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("mall.demo.admin-key", () -> ADMIN_ACCESS);
        registry.add("spring.cloud.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.config.enabled", () -> "false");
        registry.add("spring.cloud.sentinel.enabled", () -> "false");
        registry.add("spring.cloud.sentinel.eager", () -> "false");
        registry.add("spring.task.scheduling.enabled", () -> "false");
        registry.add("mall.kafka.topic.partitions", () -> "1");
        registry.add("mall.kafka.refund.partitions", () -> "2");
        registry.add("mall.kafka.refund.concurrency", () -> "2");
        registry.add("mall.coupon.issue.fetch-wait-ms", () -> "75");
        registry.add("spring.kafka.listener.concurrency", () -> "1");
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("spring.data.redis.password", () -> "");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    static void registerCreditedProps(DynamicPropertyRegistry registry) {
        registerProps(registry);
        String schema = "coupon_credited_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String base = "jdbc:mysql://" + MYSQL.getHost() + ":" + MYSQL.getMappedPort(3306) + "/";
        String options = "?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&useSSL=false";
        var admin = new JdbcTemplate(new DriverManagerDataSource(base + "mysql" + options, "root", MYSQL.getPassword()));
        admin.execute("CREATE DATABASE " + schema);
        admin.execute("GRANT ALL PRIVILEGES ON " + schema + ".* TO '" + MYSQL.getUsername() + "'@'%'");
        registry.add("spring.datasource.url", () -> base + schema + options);
        registry.add("spring.data.redis.database", () -> "7");
    }

    @Autowired
    private UserCouponMapper userCouponMapper;

    @Autowired
    private CouponTemplateMapper templateMapper;

    @Autowired
    private CouponSettlementMapper settlementMapper;

    @Autowired
    private CouponTemplateAuditLogMapper auditLogMapper;

    @Autowired
    private CouponClaimConsumer claimConsumer;

    @Autowired
    private OrderCancelCouponRefundConsumer refundConsumer;

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private CouponTemplateService templates;

    @Autowired
    private CouponService coupons;

    @Autowired
    private CouponClaimRecoveryJob recovery;

    @Autowired
    private CouponClaimReservations reservations;

    @Autowired
    private KafkaListenerEndpointRegistry listeners;

    @Autowired
    private CouponMerchantAccess merchants;

    @Autowired
    private CouponTemplateController management;

    @Autowired
    private CouponSettlementService settlements;

    @Autowired
    private KafkaTemplate<String, Object> kafka;

    @Autowired
    private MockMvc http;

    @Autowired
    private ObjectMapper json;

    @Autowired
    private ApplicationContext context;

    @SpyBean
    private UserCouponCacheService walletCache;

    @Test
    void expiresCouponsInSingleDatabaseAndAcrossEightShards() throws Exception {
        CouponExpirationFixture.verifyMysql(MYSQL.getHost(), MYSQL.getMappedPort(3306), MYSQL.getPassword(), false);
    }

    @Test
    void lockTouchCommitsAndRollsBackAtTheCorrectBoundaryInMysqlAndLocalShards() throws Exception {
        CouponLockExpirationTest.verifyMysql(MYSQL.getHost(), MYSQL.getMappedPort(3306), MYSQL.getPassword());
    }

    @Test
    void guardedPaidRedemptionRollsBackPartialAndCaseMismatchedRowsBeforeReplay() throws Exception {
        GuardedRedemptionMysqlFixture.verify(context);
    }

    @Test
    void expiredCouponSweepPassesTwoThousandUnavailableOrdersAndWraps() throws Exception {
        CouponSettlementSweepFixture.verify(context);
    }

    @Test
    void stockReceiptsSurviveConcurrentHttpRetriesAndLostRedisReplies() throws Exception {
        new CouponStockOperationFixture(context).verify(tokenAs("740021", "ADMIN"), tokenAs("740022", "ADMIN"));
    }

    @Test
    void reconcilesAcrossIndependentWalletAndRedisPageBoundaries() throws Exception {
        CouponReconcileRaceFixture.verifyBoundPages(context);
    }

    @Test
    void reconciliationRejectsCompletedClaimsAndRestoredStockWithANewerRevision() throws Exception {
        CouponReconcileRaceFixture.verify(context);
    }

    @Test
    void refundOffsetsAndDeadLetterBytesFollowRecordBoundaries() throws Exception {
        try (var refunds = new CouponRefundKafkaFixture(context, KAFKA.getBootstrapServers())) {
            refunds.verifyPoisonRecords();
        }
    }

    @Test
    void refundRecoveryAfterDeadLetterPublishFailureAndCommitLoss() throws Exception {
        try (var refunds = new CouponRefundKafkaFixture(context, KAFKA.getBootstrapServers())) {
            refunds.verifyDeadLetterFailureAndRedelivery();
        }
    }

    @Test
    void refundRecoveryAfterDatabaseFailureAndCommitLoss() throws Exception {
        try (var refunds = new CouponRefundKafkaFixture(context, KAFKA.getBootstrapServers())) {
            refunds.verifyDatabaseFailureAndRedelivery();
        }
    }

    @Test
    void crossPartitionRefundsPreserveExpiryAndAcceptRollingUpgradeRecords() throws Exception {
        try (var refunds = new CouponRefundKafkaFixture(context, KAFKA.getBootstrapServers())) {
            refunds.verifyExpiryAndOrdering();
        }
    }

    @Test
    void refundBindingConflictsReachDlqAndCancelledHistoryAllowsNoCoupon() throws Exception {
        try (var refunds = new CouponRefundKafkaFixture(context, KAFKA.getBootstrapServers())) {
            refunds.verifyBindingConflictsAndCancelledHistory();
        }
    }

    @Test
    void refundOperationsCliDiscoversAndRecoversAgainstTheOriginalKafkaAndMysql(@TempDir Path directory) throws Exception {
        try (var refunds = new CouponRefundKafkaFixture(context, KAFKA.getBootstrapServers())) {
            refunds.verifyOperations(directory, Map.of("host", MYSQL.getHost(), "port", MYSQL.getMappedPort(3306),
                    "database", MYSQL.getDatabaseName(), "user", MYSQL.getUsername(), "password", MYSQL.getPassword()));
        }
    }

    @Test
    void invalidatingColdWalletKeepsItAbsentAndStillRotatesExistingReaderTokens() {
        long cold = 481291L;
        long active = 481292L;
        String coldIndex = RedisKey.userUnusedCouponZSet(cold);
        String coldToken = RedisKey.userUnusedCouponEpoch(cold);
        String activeIndex = RedisKey.userUnusedCouponZSet(active);
        String activeToken = RedisKey.userUnusedCouponEpoch(active);
        var keys = List.of(coldIndex, coldToken, activeIndex, activeToken);
        assertEquals(0L, redis.countExistingKeys(keys));
        try {
            walletCache.evictIssuedWallet(cold);
            walletCache.evictRefundWallet(cold);
            assertEquals(0L, redis.countExistingKeys(keys));
            redis.opsForZSet().add(coldIndex, "-1", 9_999_999_999_999L);
            redis.opsForZSet().add(activeIndex, "-1", 9_999_999_999_999L);
            redis.opsForValue().set(activeToken, "previous");
            walletCache.evictIssuedWallets(List.of(cold, active));
            assertEquals(1L, redis.countExistingKeys(keys));
            String rotated = redis.opsForValue().get(activeToken);
            assertNotNull(rotated);
            assertTrue(!rotated.equals("previous"));
            assertTrue(redis.getExpire(activeToken) > 0);
            walletCache.evictIssuedWallet(active);
            assertTrue(!rotated.equals(redis.opsForValue().get(activeToken)));
            assertEquals(1L, redis.countExistingKeys(keys));
        } finally {
            redis.delete(keys);
        }
    }

    @Test
    void delayedPaymentAndLockCacheActionsPreserveTheOriginalUsersReturnedCoupon() throws Exception {
        try (var refunds = new CouponRefundKafkaFixture(context, KAFKA.getBootstrapServers())) {
            refunds.verifyWalletCacheInterleavings(walletCache);
        }
    }

    @Test
    void fetchWaitIsScopedToTheDurableIssueListener() {
        var byGroup = listeners.getListenerContainers();
        var issue = byGroup.stream().filter(item -> CommonConstant.MQ_GROUP_COUPON_ISSUE.equals(item.getGroupId()))
                .findFirst().orElseThrow().getContainerProperties();
        assertEquals("75", issue.getKafkaConsumerProperties().getProperty("fetch.max.wait.ms"));
        assertEquals(org.springframework.kafka.listener.ContainerProperties.AckMode.BATCH, issue.getAckMode());
        var legacy = byGroup.stream().filter(item -> CommonConstant.MQ_GROUP_COUPON_CLAIM.equals(item.getGroupId()))
                .findFirst().orElseThrow().getContainerProperties();
        assertFalse(legacy.getKafkaConsumerProperties().containsKey("fetch.max.wait.ms"));
    }

    @Test
    void settlementRefundRedeliveryRepairsAnUnconfirmedWalletCacheEviction() throws Exception {
        try (var refunds = new CouponRefundKafkaFixture(context, KAFKA.getBootstrapServers())) {
            refunds.verifySettlementCacheRecovery(walletCache);
        }
    }

    @Test
    void versionedClaimsReturnTheSameReceiptAcrossConcurrentRetriesAndPreserveTheSecondAllowance() throws Exception {
        new com.mall.coupon.service.impl.CouponIssueHttpFixture(context).exercise();
    }

    @Test
    void lockedQuotaAndPartialConfirmationRollbackKeepOnlyThreeWalletCredits() {
        new com.mall.coupon.service.impl.CouponIssueHttpFixture(context).verifyPreparedLedger(true);
    }

    @Test
    void combinedWalletReadRespectsPendingHistoryAndReplaysAfterDelivery() {
        new com.mall.coupon.service.impl.CouponIssueHttpFixture(context).verifyPreparedLedger(true, true);
    }

    @Test
    void preparedIssuerPreservesRequestPairsRollbackAndWalletReplay() {
        new com.mall.coupon.service.impl.CouponIssueHttpFixture(context).verifyPreparedLedger();
    }

    @Test
    void preparedWalletReplaysMixedBatchAndRollsBackNewRowsWhenOneOwnerConflicts() {
        new com.mall.coupon.service.impl.CouponIssueHttpFixture(context).verifyPreparedWallet();
    }

    @Test
    void asynchronousClaimRecoversAfterFirstSendFailsAndWorkerCloses() throws Exception {
        new com.mall.coupon.service.impl.CouponIssueHttpFixture(context).recoverAsyncAdmissionWithoutFirstSend();
    }

    @Test
    void managementEndpointsRequireCurrentMerchantCredentialAndIgnoreClientRoleHeaders() throws Exception {
        String path = "/api/coupon/templates/merchant-accounts/751/91/credentials";
        http.perform(get("/api/auth/token").param("userId", "751").param("role", "MERCHANT"))
                .andExpect(jsonPath("$.code").value(403));
        String user = tokenAs("751", "USER");
        http.perform(post(path).header("Authorization", "Bearer " + user).header("X-User-Role", "ADMIN"))
                .andExpect(jsonPath("$.code").value(403));
        String admin = tokenAs("1", "ADMIN");
        String binding = http.perform(post(path).header("Authorization", "Bearer " + admin))
                .andExpect(jsonPath("$.code").value(0)).andReturn().getResponse().getContentAsString();
        String secret = json.readTree(binding).get("data").asText();
        String credentials = json.writeValueAsString(Map.of("userId", 751, "secret", secret));
        String login = http.perform(post("/api/auth/merchant-token").contentType("application/json").content(credentials))
                .andExpect(jsonPath("$.code").value(0)).andReturn().getResponse().getContentAsString();
        String merchant = json.readTree(login).get("data").asText();
        http.perform(get("/api/coupon/templates/page").header("Authorization", "Bearer " + merchant))
                .andExpect(jsonPath("$.code").value(0)).andExpect(jsonPath("$.data.records").isEmpty());
        http.perform(post(path).header("Authorization", "Bearer " + merchant)).andExpect(jsonPath("$.code").value(403));
        http.perform(post(path).header("Authorization", "Bearer " + admin)).andExpect(jsonPath("$.code").value(0));
        http.perform(get("/api/coupon/templates/page").header("Authorization", "Bearer " + merchant))
                .andExpect(jsonPath("$.code").value(403));
        http.perform(post("/api/auth/merchant-token").contentType("application/json").content(credentials))
                .andExpect(jsonPath("$.code").value(401));
    }

    private String tokenAs(String user, String role) throws Exception {
        var request = get("/api/auth/token").param("userId", user).param("role", role);
        if ("ADMIN".equals(role)) {
            request.header("X-Demo-Admin-Key", ADMIN_ACCESS);
        }
        String reply = http.perform(request).andExpect(jsonPath("$.code").value(0))
                .andReturn().getResponse().getContentAsString();
        return json.readTree(reply).get("data").asText();
    }

    @Test
    void twoMerchantsWithIdenticalOffersCannotManageOrChargeEachOthersCoupon() throws Exception {
        UserContext.set(1L, CommonConstant.ROLE_ADMIN);
        String firstKey = merchants.bind(811L, 81L);
        String secondKey = merchants.bind(822L, 82L);
        var terms = new CouponTemplateCreateDTO();
        terms.setName("同名店铺券");
        terms.setType(CouponEnums.TYPE_FIXED);
        terms.setDiscountValue(BigDecimal.ONE);
        terms.setTotal(3);
        terms.setTarget(CouponEnums.TARGET_PRODUCT);
        terms.setProductCode("same-code");
        terms.setStartTime(LocalDateTime.now().minusHours(1));
        terms.setEndTime(LocalDateTime.now().plusDays(1));
        Long first = null;
        Long second = null;
        try {
            UserContext.set(811L, CommonConstant.ROLE_MERCHANT, merchants.authenticate(811, firstKey));
            first = management.create(terms).getData();
            long firstTemplate = first;
            UserContext.set(822L, CommonConstant.ROLE_MERCHANT, merchants.authenticate(822, secondKey));
            second = management.create(terms).getData();
            assertNull(management.detail(firstTemplate).getData());
            assertThrows(BizException.class, () -> management.publish(firstTemplate));
            var increase = new CouponTemplateIncreaseStockDTO();
            increase.setDelta(1);
            assertThrows(BizException.class, () -> management.increaseStock(firstTemplate, increase));
            assertThrows(BizException.class, () -> management.audits(firstTemplate));
            assertEquals(List.of(second), management.list().getData().stream().map(CouponTemplate::getId).toList());
            UserContext.set(811L, CommonConstant.ROLE_MERCHANT, merchants.authenticate(811, firstKey));
            management.publish(firstTemplate);
            UserContext.set(981L, CommonConstant.ROLE_USER);
            assertNull(management.detail(second).getData());
            coupons.claim(firstTemplate);
            await().atMost(Duration.ofSeconds(45)).until(() -> userCouponMapper.countByUserAndTemplate(981L, firstTemplate) == 1L);
            var held = userCouponMapper.selectOne(new com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper<UserCoupon>()
                    .eq(UserCoupon::getUserId, 981L).eq(UserCoupon::getTemplateId, firstTemplate));
            assertEquals(81L, held.getMerchantId());
            var lock = new CouponLockRequest();
            lock.setUserId(981L);
            lock.setUserCouponId(held.getId());
            lock.setOrderId("merchant-refund-test");
            lock.setOrderAmount(BigDecimal.TEN);
            lock.setProductCode("same-code");
            lock.setMerchantId(82L);
            assertThrows(BizException.class, () -> settlements.lockCoupon(lock));
            lock.setMerchantId(81L);
            assertEquals(81L, settlements.lockCoupon(lock).getMerchantId());
            var paid = new OrderPaidMessage();
            paid.setOrderId(lock.getOrderId());
            paid.setUserId(981L);
            paid.setCouponId(held.getId());
            paid.setPayTime(LocalDateTime.now());
            var refund = new OrderRefundedMessage();
            refund.setUserId(981L);
            refund.setOrderId(lock.getOrderId());
            refund.setRefundId("refund-once");
            refund.setCouponBound(true);
            refund.setCouponId(lock.getUserCouponId());
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
                deliverAndWait(admin, CommonConstant.MQ_TOPIC_ORDER_PAID, CommonConstant.MQ_GROUP_COUPON_ORDER_PAID, lock.getOrderId(), paid);
                assertEquals(CouponEnums.SETTLEMENT_SETTLED, settlementMapper.selectByOrderAndCoupon(981L, lock.getOrderId(), held.getId()).getStatus());
                deliverAndWait(admin, CommonConstant.MQ_TOPIC_ORDER_REFUNDED, CommonConstant.MQ_GROUP_COUPON_ORDER_REFUNDED, lock.getOrderId(), refund);
                deliverAndWait(admin, CommonConstant.MQ_TOPIC_ORDER_PAID, CommonConstant.MQ_GROUP_COUPON_ORDER_PAID, lock.getOrderId(), paid);
                deliverAndWait(admin, CommonConstant.MQ_TOPIC_ORDER_REFUNDED, CommonConstant.MQ_GROUP_COUPON_ORDER_REFUNDED, lock.getOrderId(), refund);
            }
            var row = settlementMapper.selectByOrderAndCoupon(981L, lock.getOrderId(), held.getId());
            assertEquals(CouponEnums.SETTLEMENT_REFUNDED, row.getStatus());
            assertEquals(81L, row.getIssuerMerchantId());
            assertEquals(81L, row.getOrderMerchantId());
            assertEquals("refund-once", row.getRefundId());
            assertEquals(CouponEnums.COUPON_UNUSED, userCouponMapper.selectById(held.getId()).getStatus());
            redis.delete(RedisKey.couponStock(firstTemplate));
            assertThrows(BizException.class, () -> templates.publish(firstTemplate));
            UserContext.set(1L, CommonConstant.ROLE_ADMIN);
            assertEquals(2L, management.recoverStock(firstTemplate).getData());
            templates.publish(firstTemplate);
            assertEquals("2", redis.opsForValue().get(RedisKey.couponStock(firstTemplate)));
            assertEquals("1", redis.opsForHash().get(RedisKey.couponClaimHash(firstTemplate), "981"));
        } finally {
            UserContext.clear();
            if (first != null) {
                templateMapper.deleteById(first);
            }
            if (second != null) {
                templateMapper.deleteById(second);
            }
        }
    }

    private void deliverAndWait(Admin admin, String topic, String group, String orderId, Object message) throws Exception {
        var record = kafka.send(topic, orderId, message).get(10, java.util.concurrent.TimeUnit.SECONDS).getRecordMetadata();
        var partition = new TopicPartition(topic, record.partition());
        await().atMost(Duration.ofSeconds(30)).until(() -> {
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(3, java.util.concurrent.TimeUnit.SECONDS).get(partition);
            return committed != null && committed.offset() > record.offset();
        });
    }

    @Test
    void acceptedClaimSurvivesStoppedConsumerAndLaterBrokerReplay() throws Exception {
        long user = 95109L;
        var template = new CouponTemplateCreateDTO();
        template.setName("领券积压回归");
        template.setType(CouponEnums.TYPE_FIXED);
        template.setDiscountValue(BigDecimal.ONE);
        template.setTotal(1);
        template.setStartTime(LocalDateTime.now().minusHours(1));
        template.setEndTime(LocalDateTime.now().plusDays(2));
        long templateId = templates.create(template);
        var listener = listeners.getListenerContainers().stream()
                .filter(item -> CommonConstant.MQ_GROUP_COUPON_CLAIM.equals(item.getGroupId()))
                .findFirst().orElseThrow();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            listener.stop();
            UserContext.set(user);
            templates.publish(templateId);
            String due = RedisKey.couponClaimsDue(templateId);
            String payloads = RedisKey.couponClaimPayloads(templateId);
            var abandoned = new CouponClaimMessage();
            abandoned.setId(951091L);
            abandoned.setUserId(user);
            abandoned.setTemplateId(templateId);
            abandoned.setReservationTracked(true);
            assertEquals(0L, reservations.reserve(abandoned, 1));
            redis.opsForZSet().add(due, "951091", 0);
            recovery.recover();
            assertNull(userCouponMapper.selectById(abandoned.getId()));
            assertEquals("1", redis.opsForValue().get(RedisKey.couponStock(templateId)));
            com.mall.coupon.service.impl.LegacyCouponClaimProducer.from(context).claim(templateId);
            var partition = new TopicPartition(CommonConstant.MQ_TOPIC_COUPON_CLAIM, 0);
            long acknowledged = admin.listOffsets(Map.of(partition, OffsetSpec.latest())).all().get()
                    .get(partition).offset();
            var ids = redis.opsForZSet().range(due, 0, -1);
            assertNotNull(ids);
            assertEquals(1, ids.size());
            String id = ids.iterator().next();
            String payload = redis.<String, String>opsForHash().get(payloads, id);
            assertNotNull(payload);
            assertNull(userCouponMapper.selectById(Long.valueOf(id)));
            redis.opsForHash().put(payloads, "broken-0", "{");
            for (int n = 0; n < 100; n++) {
                redis.opsForZSet().add(due, "broken-" + n, 0);
            }
            redis.opsForZSet().add(due, id, 1);
            recovery.recover();
            recovery.recover();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                UserCoupon delivered = userCouponMapper.selectById(Long.valueOf(id));
                assertNotNull(delivered);
                assertEquals(user, delivered.getUserId());
                assertNull(redis.opsForZSet().score(due, id));
                assertEquals(100L, redis.opsForZSet().zCard(due));
            });
            assertEquals("{", redis.opsForHash().get(payloads, "broken-0"));
            redis.opsForHash().put(payloads, id, payload);
            redis.opsForValue().set(RedisKey.couponClaimToken(templateId, Long.parseLong(id)), "PROCESSING:" + id);
            redis.opsForZSet().add(due, id, 0);
            recovery.recover();
            assertNull(redis.opsForZSet().score(due, id));
            listener.start();
            await().atMost(Duration.ofSeconds(60)).until(() -> {
                var committed = admin.listConsumerGroupOffsets(CommonConstant.MQ_GROUP_COUPON_CLAIM)
                        .partitionsToOffsetAndMetadata().get().get(partition);
                return committed != null && committed.offset() >= acknowledged;
            });
            assertEquals(1L, userCouponMapper.countByUserAndTemplate(user, templateId));
            assertEquals(1, templateMapper.selectById(templateId).getReceived());
            assertEquals("0", redis.opsForValue().get(RedisKey.couponStock(templateId)));
            assertEquals("1", redis.opsForHash().get(RedisKey.couponClaimHash(templateId), String.valueOf(user)));
        } finally {
            UserContext.clear();
            if (!listener.isRunning()) {
                listener.start();
            }
            redis.delete(List.of(RedisKey.couponClaimsDue(templateId), RedisKey.couponClaimPayloads(templateId)));
            templateMapper.deleteById(templateId);
        }
    }

    @Test
    void replayAfterLegacyGuardExpiryCannotReturnAnotherCouponFromTheSameUser() {
        long template = 88091L;
        long user = 88092L;
        long staleId = 88093L;
        long keptId = 88094L;
        LocalDateTime now = LocalDateTime.now();
        UserCoupon kept = new UserCoupon();
        kept.setId(keptId);
        kept.setUserId(user);
        kept.setTemplateId(template);
        kept.setExpireTime(now.plusDays(1));
        kept.setCreateTime(now);
        kept.setUpdateTime(now);
        assertEquals(1, userCouponMapper.insert(kept));
        String stock = RedisKey.couponStock(template);
        String claims = RedisKey.couponClaimHash(template);
        String expiredGuard = RedisKey.couponRollbackGuard(template, staleId);
        redis.opsForValue().set(stock, "0");
        redis.opsForHash().put(claims, String.valueOf(user), "1");
        redis.opsForValue().set(expiredGuard, "1");
        redis.expireAt(expiredGuard, java.time.Instant.EPOCH);
        assertEquals(false, redis.hasKey(expiredGuard));
        assertEquals(false, redis.hasKey(RedisKey.couponClaimToken(template, staleId)));

        CouponClaimMessage stale = new CouponClaimMessage();
        stale.setTemplateId(template);
        stale.setId(staleId);
        stale.setUserId(user);
        claimConsumer.onMessage(List.of(stale));

        assertNull(userCouponMapper.selectById(staleId));
        assertNotNull(userCouponMapper.selectById(keptId));
        assertEquals("0", redis.opsForValue().get(stock));
        assertEquals("1", redis.opsForHash().get(claims, String.valueOf(user)));
    }

    @Test
    void contextAndMapperSql_shouldWorkAgainstRealMysqlWithFlyway() {
        assertNotNull(claimConsumer);
        assertNotNull(refundConsumer);

        LocalDateTime now = LocalDateTime.now();
        UserCoupon active = new UserCoupon();
        active.setId(90001L);
        active.setUserId(10001L);
        active.setTemplateId(1001L);
        active.setCouponName("Test");
        active.setType(CouponEnums.TYPE_FIXED);
        active.setDiscountValue(new BigDecimal("20.00"));
        active.setThreshold(new BigDecimal("100.00"));
        active.setTarget(CouponEnums.TARGET_ALL);
        active.setStatus(CouponEnums.COUPON_UNUSED);
        active.setExpireTime(now.plusDays(3));
        active.setCreateTime(now);
        active.setUpdateTime(now);

        assertEquals(1, userCouponMapper.batchInsertIgnore(List.of(active)));
        assertEquals(0, userCouponMapper.batchInsertIgnore(List.of(active)));
        assertEquals(1L, userCouponMapper.countByTemplate(1001L));
        assertEquals(1, userCouponMapper.countGroupedByUser(1001L).size());
        assertEquals(1, userCouponMapper.pageClaimCounts(1001L, null, 1).size());
        assertEquals(0, userCouponMapper.pageClaimCounts(1001L, 10001L, 1).size());
        assertEquals(List.of(10001L), userCouponMapper.existingClaimUsers(1001L, List.of(10001L, 10002L)));

        assertEquals(1, userCouponMapper.lockCoupon(90001L, 10001L, "ORD-IT-LOCK", LocalDateTime.now()));
        assertEquals(CouponEnums.COUPON_LOCKED, userCouponMapper.selectById(90001L).getStatus());

        CouponSettlement settlement = new CouponSettlement();
        settlement.setId(91001L);
        settlement.setUserId(10001L);
        settlement.setOrderId("ORD-IT-LOCK");
        settlement.setUserCouponId(90001L);
        settlement.setTemplateId(1001L);
        settlement.setStatus(CouponEnums.SETTLEMENT_LOCKED);
        settlement.setOrderAmount(new BigDecimal("200.00"));
        settlement.setDiscountAmount(new BigDecimal("20.00"));
        settlement.setPayAmount(new BigDecimal("180.00"));
        settlement.setLockTime(now);
        settlement.setCreateTime(now);
        settlement.setUpdateTime(now);
        assertEquals(1, settlementMapper.insert(settlement));
        assertEquals(1, settlementMapper.selectLockedByOrderAndUser(10001L, "ORD-IT-LOCK").size());
        assertEquals(1, settlementMapper.advanceToCancelled(91001L, 10001L));
        assertEquals(1, userCouponMapper.unlockLockedCoupon(90001L, 10001L, "ORD-IT-LOCK"));
        assertEquals(CouponEnums.COUPON_UNUSED, userCouponMapper.selectById(90001L).getStatus());

        assertEquals(1, userCouponMapper.lockCoupon(90001L, 10001L, "ORD-IT-SET", LocalDateTime.now()));
        assertEquals(1, userCouponMapper.settleLockedCoupon(90001L, 10001L, "ORD-IT-SET"));
        assertEquals(CouponEnums.COUPON_USED, userCouponMapper.selectById(90001L).getStatus());
        assertEquals(1, userCouponMapper.refundByOrderAndUser(10001L, "ORD-IT-SET"));
        assertEquals(CouponEnums.COUPON_UNUSED, userCouponMapper.selectById(90001L).getStatus());
        assertNull(userCouponMapper.selectById(90001L).getOrderId());

        UserCoupon usedExpired = new UserCoupon();
        usedExpired.setId(90002L);
        usedExpired.setUserId(10002L);
        usedExpired.setTemplateId(1001L);
        usedExpired.setCouponName("ExpiredTest");
        usedExpired.setType(CouponEnums.TYPE_FIXED);
        usedExpired.setDiscountValue(new BigDecimal("20.00"));
        usedExpired.setThreshold(new BigDecimal("100.00"));
        usedExpired.setTarget(CouponEnums.TARGET_ALL);
        usedExpired.setStatus(CouponEnums.COUPON_USED);
        usedExpired.setOrderId("ORD-IT-EXP");
        usedExpired.setExpireTime(now.minusDays(2));
        usedExpired.setCreateTime(now.minusDays(3));
        usedExpired.setUpdateTime(now);
        assertEquals(1, userCouponMapper.insert(usedExpired));

        assertEquals(List.of(10002L), userCouponMapper.selectUsedUserIdsByOrderId("ORD-IT-EXP"));
        assertEquals(1, userCouponMapper.refundByOrderId("ORD-IT-EXP"));
        UserCoupon refundedExpired = userCouponMapper.selectById(90002L);
        assertEquals(CouponEnums.COUPON_EXPIRED, refundedExpired.getStatus());
        assertNull(refundedExpired.getOrderId());

        UserCoupon lockedExpired = new UserCoupon();
        lockedExpired.setId(90003L);
        lockedExpired.setUserId(10003L);
        lockedExpired.setTemplateId(1001L);
        lockedExpired.setCouponName("LockedExpired");
        lockedExpired.setType(CouponEnums.TYPE_FIXED);
        lockedExpired.setDiscountValue(new BigDecimal("20.00"));
        lockedExpired.setThreshold(new BigDecimal("100.00"));
        lockedExpired.setTarget(CouponEnums.TARGET_ALL);
        lockedExpired.setStatus(CouponEnums.COUPON_LOCKED);
        lockedExpired.setOrderId("ORD-IT-LOCK-EXP");
        lockedExpired.setExpireTime(now.minusDays(1));
        lockedExpired.setCreateTime(now.minusDays(2));
        lockedExpired.setUpdateTime(now);
        assertEquals(1, userCouponMapper.insert(lockedExpired));
        assertEquals(1, userCouponMapper.unlockLockedCoupon(90003L, 10003L, "ORD-IT-LOCK-EXP"));
        assertEquals(CouponEnums.COUPON_EXPIRED, userCouponMapper.selectById(90003L).getStatus());
        assertNull(userCouponMapper.selectById(90003L).getOrderId());

        Page<CouponTemplate> page = templateMapper.selectPage(new Page<>(1, 1), null);
        assertEquals(2L, page.getTotal());
        assertEquals(1, page.getRecords().size());

        assertEquals(1, templateMapper.increaseTotal(1001L, 50));
        assertEquals(1050, templateMapper.selectById(1001L).getTotal());
        assertEquals(1, templateMapper.terminate(1001L));
        assertEquals(0, templateMapper.increaseTotal(1001L, 10));

        assertEquals(1, templateMapper.incrReceivedBy(1002L, 500));
        assertEquals(0, templateMapper.incrReceivedBy(1002L, 1));

        CouponTemplateAuditLog audit = new CouponTemplateAuditLog();
        audit.setId(92001L);
        audit.setTemplateId(1001L);
        audit.setOperatorId(10001L);
        audit.setAction("TERMINATE");
        audit.setDetail("it-check");
        audit.setTraceId("trace-it-1");
        audit.setCreateTime(now);
        assertEquals(1, auditLogMapper.insert(audit));
        assertNotNull(auditLogMapper.selectById(92001L));
    }

    @Test
    void committedWalletSurvivesLostAcknowledgementAndOverlappingIssuerReplays() throws Exception {
        int port = MYSQL.getMappedPort(3306);
        var admin = new JdbcTemplate(new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:mysql://127.0.0.1:" + port + "/mall_coupon?allowPublicKeyRetrieval=true&useSSL=false", "root", MYSQL.getPassword()));
        String serverId = context.getBean(JdbcTemplate.class).queryForObject("SELECT @@server_uuid", String.class);
        assertEquals(serverId, admin.queryForObject("SELECT @@server_uuid", String.class));
        var created = new java.util.ArrayList<String>();
        try {
            for (String name : List.of("coupon_probe_ds0", "coupon_probe_ds1")) {
                admin.execute("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci");
                created.add(name);
                for (int i = 0; i < 4; i++) {
                    admin.execute("CREATE TABLE " + name + ".user_coupon_" + i + " LIKE mall_coupon.user_coupon");
                    admin.execute("CREATE TABLE " + name + ".coupon_settlement_" + i + " LIKE mall_coupon.coupon_settlement");
                }
            }
            for (String table : List.of("coupon_template", "coupon_claim_issue", "coupon_template_bucket",
                    "coupon_stock_operation", "coupon_template_audit_log", "coupon_merchant_account")) {
                admin.execute("CREATE TABLE coupon_probe_ds0." + table + " LIKE mall_coupon." + table);
            }
            com.mall.coupon.service.impl.CouponIssueShardingTest.verifyPhysicalRouting(port, serverId, MYSQL.getPassword());
        } finally {
            for (String name : created) {
                admin.execute("DROP DATABASE " + name);
            }
        }
    }

    @Test
    void optimisticConfirmRollsBackWholeTransactionInMysqlAndPreservesFallbackSemantics() {
        long templateId = 98001L;
        long missingTemplateId = 98999L;
        var jdbc = context.getBean(JdbcTemplate.class);
        var issueMapper = context.getBean(CouponIssueMapper.class);
        var ledger = new CouponIssueLedger(
                templateMapper,
                issueMapper,
                context.getBean(CouponIssueWallet.class),
                context.getBean(CouponIssueHolds.class),
                context.getBean(CouponIssueSnapshot.class),
                context.getBean(CouponIssueTransactions.class),
                context.getBean(IdGenerator.class),
                context.getBean(CouponIssueMetrics.class),
                context.getBean(CouponClaimReservations.class),
                true);
        var now = LocalDateTime.now();
        try {
            jdbc.update(
                    "INSERT INTO coupon_template (id,name,type,discount_value,threshold,target,total,received,"
                            + "per_user_limit,valid_days,start_time,end_time,status,create_time,update_time) "
                            + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    templateId, "optimistic-confirm-it", CouponEnums.TYPE_FIXED, BigDecimal.ONE, BigDecimal.ZERO,
                    CouponEnums.TARGET_ALL, 2, 0, 5, 1, now.minusHours(1), now.plusDays(1),
                    CouponEnums.TEMPLATE_ACTIVE, now, now);
            var row1 = new CouponIssue(98101L, templateId, 98201L, null, "k1", 1L, "{}", "it-opt", 0, false);
            var row2 = new CouponIssue(98102L, templateId, 98202L, null, "k2", 1L, "{}", "it-opt", 0, false);
            assertEquals(2, issueMapper.insert(List.of(row1, row2)));
            var firstBuyer = List.of(row1.userId());
            var admissionQuota = issueMapper.batchQuota(templateId, firstBuyer);
            assertEquals(2, admissionQuota.size());
            assertTrue(admissionQuota.contains(new CouponIssueMapper.BatchQuota(null, null, 2L)));
            assertTrue(admissionQuota.contains(new CouponIssueMapper.BatchQuota(row1.userId(), 1L, null)));
            assertEquals(List.of(new CouponIssueMapper.BatchQuota(null, null, 2L)),
                    issueMapper.batchQuota(templateId, List.of(98299L)));
            jdbc.update("UPDATE coupon_claim_issue SET accepted_at = TIMESTAMPADD(SECOND, -10, CURRENT_TIMESTAMP(3)) "
                    + "WHERE claim_id IN (?, ?)", row1.claimId(), row2.claimId());

            assertEquals(2, ledger.confirm(templateId, List.of(row1.claimId(), row2.claimId())));
            assertEquals(2, templateMapper.selectById(templateId).getReceived());
            assertEquals(true, issueMapper.find(row1.claimId()).delivered());
            assertEquals(true, issueMapper.find(row2.claimId()).delivered());
            var afterConfirmation = issueMapper.batchQuota(templateId, firstBuyer);
            assertEquals(2, afterConfirmation.size());
            assertTrue(afterConfirmation.contains(new CouponIssueMapper.BatchQuota(null, null, 0L)));
            assertTrue(afterConfirmation.contains(new CouponIssueMapper.BatchQuota(row1.userId(), 1L, null)));

            assertEquals(1, templateMapper.increaseTotal(templateId, 2));
            assertEquals(0, ledger.confirm(templateId, List.of(row1.claimId())));
            assertEquals(2, templateMapper.selectById(templateId).getReceived());

            var row3 = new CouponIssue(98103L, templateId, 98203L, null, "k3", 1L, "{}", "it-opt", 0, false);
            assertEquals(1, issueMapper.insert(List.of(row3)));
            jdbc.update("UPDATE coupon_claim_issue SET accepted_at = TIMESTAMPADD(SECOND, -10, CURRENT_TIMESTAMP(3)) "
                    + "WHERE claim_id = ?", row3.claimId());
            assertEquals(1, ledger.confirm(templateId, List.of(row1.claimId(), row3.claimId())));
            assertEquals(3, templateMapper.selectById(templateId).getReceived());
            assertEquals(true, issueMapper.find(row3.claimId()).delivered());

            assertEquals(1, templateMapper.increaseTotal(templateId, 1));
            var row4 = new CouponIssue(98104L, templateId, 98204L, null, "k4", 1L, "{}", "it-opt", 0, false);
            var row5 = new CouponIssue(98105L, templateId, 98205L, null, "k5", 1L, "{}", "it-opt", 0, false);
            assertEquals(2, issueMapper.insert(List.of(row4, row5)));
            jdbc.update("UPDATE coupon_claim_issue SET accepted_at = TIMESTAMPADD(SECOND, -10, CURRENT_TIMESTAMP(3)) "
                    + "WHERE claim_id = ?", row4.claimId());
            jdbc.update("UPDATE coupon_claim_issue SET accepted_at = TIMESTAMPADD(SECOND, 60, CURRENT_TIMESTAMP(3)) "
                    + "WHERE claim_id = ?", row5.claimId());
            assertThrows(TransientDataAccessResourceException.class,
                    () -> ledger.confirm(templateId, List.of(row4.claimId(), row5.claimId())));
            assertEquals(3, templateMapper.selectById(templateId).getReceived());
            assertEquals(false, issueMapper.find(row4.claimId()).delivered());
            assertEquals(false, issueMapper.find(row5.claimId()).delivered());

            assertEquals(1, templateMapper.increaseTotal(templateId, 1));
            assertThrows(DataIntegrityViolationException.class,
                    () -> ledger.confirm(templateId, List.of(row4.claimId(), 98888L)));
            assertEquals(3, templateMapper.selectById(templateId).getReceived());
            assertEquals(false, issueMapper.find(row4.claimId()).delivered());

            jdbc.update("UPDATE coupon_template SET total = ? WHERE id = ?", 3, templateId);
            assertThrows(DataIntegrityViolationException.class,
                    () -> ledger.confirm(templateId, List.of(row4.claimId())));
            assertEquals(3, templateMapper.selectById(templateId).getReceived());
            assertEquals(false, issueMapper.find(row4.claimId()).delivered());

            var orphan = new CouponIssue(98106L, missingTemplateId, 98206L, null, "k6", 1L, "{}", "it-opt", 0, false);
            assertEquals(1, issueMapper.insert(List.of(orphan)));
            var missing = assertThrows(BizException.class,
                    () -> ledger.confirm(missingTemplateId, List.of(orphan.claimId())));
            assertEquals(ResultCode.COUPON_TEMPLATE_NOT_FOUND.getCode(), missing.getCode());
        } finally {
            jdbc.update("DELETE FROM coupon_claim_issue WHERE template_id IN (?, ?)", templateId, missingTemplateId);
            jdbc.update("DELETE FROM coupon_template WHERE id = ?", templateId);
        }
    }

    @Test
    void hotCouponStripedBucketsUniformAndSkewedBorrowReconcileInMysqlAndRedis() throws Exception {
        com.mall.coupon.service.impl.CouponTemplateBucketsMysqlFixture.verifyUniformAndSkewedBorrow(context);
    }
}
