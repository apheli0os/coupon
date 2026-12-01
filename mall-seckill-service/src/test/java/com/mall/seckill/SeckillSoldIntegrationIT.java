package com.mall.seckill;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.seckill.drill.ActivityCursorProbe;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.ResultCode;
import com.mall.seckill.consumer.SeckillSoldConsumer;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.common.context.UserContext;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.AdmissionBacklog;
import com.mall.seckill.service.SeckillService;
import com.mall.seckill.service.SeckillActivityService;
import com.mall.seckill.service.SkuSales;
import com.mall.seckill.domain.dto.SeckillActivityCreateDTO;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterAll;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = {SeckillServiceApplication.class, ActivityCursorProbe.class},
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "server.address=127.0.0.1")
class SeckillSoldIntegrationIT {

    private static final Path TARGET = Path.of(URI.create(SeckillSoldIntegrationIT.class.getProtectionDomain()
            .getCodeSource().getLocation().toExternalForm())).getParent();
    private static final Path ACTIVITY_SPOOL = TARGET.resolve("legacy-list-it-" + UUID.randomUUID());

    private static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("mall_seckill")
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
                    .withCommand("redis-server", "--save", "", "--appendonly", "no");

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.2"))
                    .withTmpFs(Map.of("/tmp/kraft-combined-logs", "rw,nosuid,size=128m,mode=1777"))
                    .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx256m");

    static {
        MYSQL.start();
        REDIS.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        String jwtKey = java.util.UUID.randomUUID().toString();
        registry.add("mall.jwt.secret", () -> jwtKey);
        String internalKey = java.util.UUID.randomUUID().toString();
        registry.add("mall.internal.key", () -> internalKey);
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("spring.cloud.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.config.enabled", () -> "false");
        registry.add("spring.cloud.sentinel.enabled", () -> "false");
        registry.add("spring.cloud.sentinel.eager", () -> "false");
        registry.add("spring.task.scheduling.enabled", () -> "false");
        registry.add("mall.kafka.topic.partitions", () -> "1");
        registry.add("spring.kafka.listener.concurrency", () -> "1");
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("spring.data.redis.password", () -> "");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("mall.seckill.legacy-list.directory", ACTIVITY_SPOOL::toString);
    }

    @AfterAll
    static void removeEmptyActivitySpool() throws IOException {
        Files.deleteIfExists(ACTIVITY_SPOOL);
    }

    @LocalServerPort
    private int port;
    @Autowired
    private ObjectMapper json;

    @Autowired
    private org.springframework.jdbc.core.JdbcTemplate jdbc;

    @Autowired
    private SeckillSoldConsumer soldConsumer;

    @Autowired
    private SeckillActivityMapper activityMapper;

    @Autowired
    private SeckillService purchasing;
    @Autowired
    private SeckillActivityService activities;
    @Autowired
    private AdmissionInventory inventory;
    @Autowired
    private AdmissionBacklog backlog;
    @Autowired
    private com.mall.seckill.service.LegacyAdmissionCutover legacyCutover;
    @Autowired
    private StringRedisTemplate redis;
    @Autowired
    private SkuSales skus;

    @Test
    void legacyActivityHttpListStreamsMysqlAndReleasesTheConnectionBeforeDownload() throws Exception {
        long first = 9_100_000_000_000_002_000L;
        int sampleSize = 256;
        var sameTime = LocalDateTime.of(2061, 1, 1, 0, 0);
        List<Object[]> fixture = new ArrayList<>();
        for (int i = 0; i < sampleSize; i++) {
            fixture.add(new Object[]{first + i, "旧版\"列表\n" + i, sameTime.plusSeconds(i % 3)});
        }
        try {
            jdbc.batchUpdate("""
                    INSERT INTO seckill_activity(id,name,product_code,product_name,seckill_price,original_price,
                    total_stock,sold_count,start_time,end_time,status,create_time,update_time)
                    VALUES (?,?,'legacy-http-it','活动',1.25,19.90,4,0,'2061-01-02','2061-01-03',0,?,'2061-01-01')
                    """, fixture);
            var expected = new HashMap<String, SeckillActivity>();
            activityMapper.selectList(null).forEach(row -> expected.put(row.getId().toString(), row));
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/seckill/activities"))
                    .timeout(Duration.ofSeconds(20)).build();
            var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, response.statusCode());
            assertEquals("streamed-and-released", response.headers().firstValue("X-Test-MySQL-Cursor").orElseThrow());
            assertEquals(response.body().length, response.headers().firstValueAsLong("Content-Length").orElseThrow());
            assertTrue(response.headers().firstValue("Link").orElseThrow().contains("/activities/page"));
            var body = json.readTree(response.body());
            assertEquals(0, body.required("code").intValue());
            assertTrue(body.required("success").booleanValue());
            assertTrue(body.required("data").isArray());
            assertEquals(expected.size(), body.get("data").size());
            var previous = LocalDateTime.MAX;
            int matched = 0;
            var creationTimes = new HashSet<LocalDateTime>();
            for (var item : body.get("data")) {
                assertTrue(item.required("id").isTextual());
                var original = expected.remove(item.get("id").textValue());
                assertNotNull(original);
                assertTrue(previous.compareTo(original.getCreateTime()) >= 0);
                previous = original.getCreateTime();
                if (original.getId() >= first && original.getId() < first + sampleSize) {
                    matched++;
                    creationTimes.add(original.getCreateTime());
                    assertEquals(json.readTree(json.writeValueAsBytes(original)), item);
                }
            }
            assertTrue(expected.isEmpty());
            assertEquals(sampleSize, matched);
            assertEquals(3, creationTimes.size());
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(() -> {
                try (var files = Files.list(ACTIVITY_SPOOL)) { return files.findAny().isEmpty(); }
            });
            String plan = jdbc.queryForObject("EXPLAIN ANALYZE SELECT * FROM seckill_activity ORDER BY create_time DESC", String.class);
            assertNotNull(plan);
            assertTrue(plan.contains("actual time="));
            Path report = Files.createDirectories(TARGET.resolve("failsafe-reports")).resolve("legacy-activity-list-plan.txt");
            Files.writeString(report, "MySQL " + jdbc.queryForObject("SELECT VERSION()", String.class)
                    + "\nFixture rows: " + sampleSize + "\nHTTP rows: " + body.get("data").size() + "\n" + plan + "\n");
            org.slf4j.LoggerFactory.getLogger(getClass()).info("Legacy activity list EXPLAIN ANALYZE: {}", plan);
        } finally {
            jdbc.update("DELETE FROM seckill_activity WHERE product_code='legacy-http-it' AND id BETWEEN ? AND ?", first, first + sampleSize - 1);
        }
    }

    @Test
    @org.springframework.transaction.annotation.Transactional
    void expiryQueriesSeparateLedgerWorkFromUnknownDraftsAndRetireClosedNativeQuotas() {
        long base = 9_000_000_000_000_000_000L;
        var now = java.time.LocalDateTime.now().withNano(0);
        for (int offset = 1; offset <= 8; offset++) {
            int status = offset == 2 ? 1 : 0;
            jdbc.update("""
                    INSERT INTO seckill_activity
                    (id,name,product_code,product_name,seckill_price,original_price,total_stock,sold_count,
                     start_time,end_time,status,create_time,update_time)
                    VALUES (?,'expiry','expiry-it','fixture',1,2,4,?,?,?,?,?,?)
                    """, base + offset, offset == 7 ? 1 : 0, now.minusHours(2),
                    offset == 8 ? now.plusHours(1) : now.minusHours(1), status, now, now);
        }
        jdbc.update("INSERT INTO seckill_admission_inventory(activity_id,remaining) VALUES (?,3)", base + 3);
        for (int offset = 4; offset <= 7; offset++) {
            jdbc.update("""
                    INSERT INTO sku_activity_allocation(activity_id,product_code,quantity,closed,legacy_quota)
                    VALUES (?,'expiry-it',4,?,?)
                    """, base + offset, offset == 6, offset == 5);
        }
        var page = activityMapper.dueExpiries(now, base, base + 8, 2);
        assertEquals(List.of(base + 2, base + 3), page.stream().map(SeckillActivityMapper.ExpiryCandidate::id).toList());
        org.junit.jupiter.api.Assertions.assertTrue(page.stream().allMatch(SeckillActivityMapper.ExpiryCandidate::published));
        assertEquals(List.of(new SeckillActivityMapper.ExpiryCandidate(base + 4, now.minusHours(1), false)),
                activityMapper.dueExpiries(now, base + 3, base + 8, 2));
        var legacy = activityMapper.legacyExpiryProbes(now, base, base + 8, 8);
        assertEquals(List.of(base + 1, base + 5, base + 7),
                legacy.stream().map(SeckillActivityMapper.ExpiryCandidate::id).toList());
        jdbc.update("UPDATE sku_activity_allocation SET closed=TRUE WHERE activity_id=?", base + 4);
        assertEquals(List.of(), activityMapper.dueExpiries(now, base + 3, base + 8, 8));
        assertEquals(legacy, activityMapper.legacyExpiryProbes(now, base, base + 8, 7));
    }

    @Test
    void twoCampaignsAndOrdinaryOrdersShareARegisteredMerchantsStock() {
        String code = "shared-it";
        var price = java.math.BigDecimal.TEN;
        skus.register(code, "Shared", 77L, price, 9);
        var campaign = new SeckillActivityCreateDTO();
        campaign.setName("Shared");
        campaign.setProductCode(code);
        campaign.setProductName("Shared");
        campaign.setSeckillPrice(price);
        campaign.setStartTime(java.time.LocalDateTime.now().minusHours(1));
        campaign.setEndTime(java.time.LocalDateTime.now().plusHours(1));
        campaign.setTotalStock(3);
        long first = activities.create(campaign);
        long second = activities.create(campaign);
        activities.publish(first);
        activities.publish(second);
        assertEquals(3, skus.get(code).available());
        awaitHealthyAdmission();
        String ordinary = skus.buy(code, 3, "A", 41);
        var ordinaryCreated = msg(0L, ordinary);
        ordinaryCreated.setQuantity(3);
        ordinaryCreated.setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
        soldConsumer.onSoldBatch(List.of(ordinaryCreated));
        assertEquals(ordinary, skus.buy(code, 3, "A", 41));
        assertEquals(ResultCode.SECKILL_SOLD_OUT.getCode(),
                org.junit.jupiter.api.Assertions.assertThrows(BizException.class, () -> skus.buy(code, 1, "B", 42)).getCode());
        try {
            UserContext.set(42L);
            String sale = purchaseWithCreatedEvent(first, "first");
            purchaseWithCreatedEvent(second, "second");
            assertEquals("STRING:77", jdbc.queryForObject("""
                    SELECT CONCAT(JSON_TYPE(JSON_EXTRACT(payload,'$.merchantId')),':',JSON_UNQUOTE(JSON_EXTRACT(payload,'$.merchantId')))
                    FROM seckill_admission_receipt WHERE order_id=?
                    """, String.class, sale));
            jdbc.update("UPDATE seckill_activity SET end_time=? WHERE id=?", java.time.LocalDateTime.now().minusSeconds(1), first);
            activities.end(first);
            assertEquals(2, activityMapper.selectById(first).getStatus());
            assertEquals(2, skus.get(code).available());
            inventory.release(first,42,sale);
            inventory.release(first,42,sale);
            confirmCancellation(first, 42, sale);
            assertEquals(0, activityMapper.selectById(first).getSoldCount());
            assertEquals(3, skus.get(code).available());
            skus.releasePurchase(41, ordinary);
            skus.releasePurchase(41, ordinary);
            assertEquals(6, skus.get(code).available());
        } finally {
            UserContext.clear();
        }
    }

    @Test
    void deletedPreheatMarkerCanBeRebuiltOrExpiredFromDurableQuotaOnly() {
        String code = "managed-preheat-it";
        var now = java.time.LocalDateTime.now();
        skus.register(code, "Prepared", 81L, java.math.BigDecimal.TEN, 6);
        var candidate = new SeckillActivityCreateDTO();
        candidate.setName("Future");
        candidate.setProductCode(code);
        candidate.setProductName("Prepared");
        candidate.setSeckillPrice(java.math.BigDecimal.ONE);
        candidate.setStartTime(now.plusHours(1));
        candidate.setEndTime(now.plusHours(2));
        candidate.setTotalStock(3);
        long opens = activities.create(candidate);
        long expires = activities.create(candidate);
        activities.publish(opens);
        activities.publish(expires);
        redis.delete(RedisKey.seckillStatus(opens));
        redis.delete(RedisKey.seckillStockBucket(opens,0));
        jdbc.update("UPDATE seckill_activity SET start_time=? WHERE id=?",now.minusHours(1),opens);
        redis.opsForSet().add(RedisKey.seckillUsers(opens),"older-owner");
        org.junit.jupiter.api.Assertions.assertThrows(BizException.class, () -> activities.activatePreheated(opens));
        assertEquals(0, activityMapper.selectById(opens).getStatus());
        redis.opsForSet().remove(RedisKey.seckillUsers(opens),"older-owner");
        activities.activatePreheated(opens);
        assertEquals(1, activityMapper.selectById(opens).getStatus());
        assertEquals("D:0:3",redis.opsForValue().get(RedisKey.seckillStatus(opens)));
        assertEquals("1",redis.opsForValue().get(RedisKey.seckillStockBucket(opens,0)));
        redis.delete(RedisKey.seckillStatus(expires));
        jdbc.update("UPDATE seckill_activity SET start_time=?,end_time=? WHERE id=?",now.minusHours(2),now.minusHours(1),expires);
        org.junit.jupiter.api.Assertions.assertTrue(activities.reclaimExpiredDraft(expires));
        org.junit.jupiter.api.Assertions.assertFalse(activities.reclaimExpiredDraft(expires));
        assertEquals(3,skus.get(code).available());
        assertEquals(2,activityMapper.selectById(expires).getStatus());
    }

    @Test
    void legacyCancelReturnsExactlyOneUnitBeforeAndAfterTheAuthorityChanges() {
        var activity = new SeckillActivityCreateDTO();
        activity.setName("Old orders");
        activity.setProductCode("migrated-cancel-it");
        activity.setProductName("Old SKU");
        activity.setSeckillPrice(java.math.BigDecimal.ONE);
        activity.setStartTime(java.time.LocalDateTime.now().minusHours(1));
        activity.setEndTime(java.time.LocalDateTime.now().plusHours(1));
        activity.setTotalStock(2);
        long id = activities.create(activity);
        long user = 8821;
        String stock = RedisKey.seckillStockBucket(id, 3);
        redis.opsForValue().set(stock, "0");
        redis.opsForValue().set(RedisKey.seckillStatus(id), "MIGRATING");
        redis.opsForSet().add(RedisKey.seckillUsers(id), Long.toString(user));
        redis.opsForHash().put(RedisKey.seckillReservationOwners(id), Long.toString(user), "old-before");
        org.junit.jupiter.api.Assertions.assertTrue(inventory.releaseLegacy(id, user, "old-before", 3));
        org.junit.jupiter.api.Assertions.assertTrue(inventory.releaseLegacy(id, user, "old-before", 3));
        assertEquals("1", redis.opsForValue().get(stock));

        jdbc.update("UPDATE seckill_activity SET status=1 WHERE id=?", id);
        jdbc.update("INSERT INTO seckill_admission_inventory(activity_id,remaining,frozen,cutover_pending) VALUES (?,1,TRUE,TRUE)", id);
        jdbc.update("INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,payload,retry_at) VALUES (?,?,?,JSON_OBJECT(),NULL)",
                "old-imported", id, user);
        org.junit.jupiter.api.Assertions.assertTrue(inventory.releaseLegacy(id, user, "old-imported", 3));
        assertEquals("MIGRATING", redis.opsForValue().get(RedisKey.seckillStatus(id)));
        inventory.recover(id);
        assertEquals("D:2:2", redis.opsForValue().get(RedisKey.seckillStatus(id)));
        try {
            UserContext.set(user);
            String next = purchaseWithCreatedEvent(id, "after-old-cancel");
            org.junit.jupiter.api.Assertions.assertTrue(inventory.releaseLegacy(id, user, "old-imported", 3));
            org.junit.jupiter.api.Assertions.assertFalse(inventory.releaseLegacy(id, user, "never-imported", 3));
            assertEquals("D:3:1", redis.opsForValue().get(RedisKey.seckillStatus(id)));
            assertEquals(next, jdbc.queryForObject("SELECT order_id FROM seckill_admission_receipt WHERE activity_id=? AND active_user=?",
                    String.class, id, user));
        } finally {
            UserContext.clear();
        }
    }

    @Test
    void staleRedisCannotReplaceACommittedReceiptOrSellTheSameUnitTwice() throws Exception {
        var candidate = new SeckillActivityCreateDTO();
        candidate.setName("Durable");
        candidate.setProductCode("durable-it");
        candidate.setProductName("Durable");
        candidate.setSeckillPrice(java.math.BigDecimal.TEN);
        candidate.setStartTime(java.time.LocalDateTime.now().minusHours(1));
        candidate.setEndTime(java.time.LocalDateTime.now().plusHours(1));
        candidate.setTotalStock(2);
        long id = activities.create(candidate);
        activities.publish(id);
        try {
            UserContext.set(91L);
            awaitHealthyAdmission();
            jdbc.update("UPDATE seckill_activity SET start_time=? WHERE id=?", LocalDateTime.now().plusHours(1), id);
            try {
                assertEquals(ResultCode.SECKILL_NOT_STARTED.getCode(), org.junit.jupiter.api.Assertions.assertThrows(BizException.class,
                        () -> inventory.accept(admissionMessage(id, "durable-it", 92L, "early-attempt"), "early")).getCode());
            } finally {
                jdbc.update("UPDATE seckill_activity SET start_time=? WHERE id=?", candidate.getStartTime(), id);
            }
            assertEquals("2:0", jdbc.queryForObject("SELECT CONCAT(remaining,':',revision) FROM seckill_admission_inventory WHERE activity_id=?",
                    String.class, id));
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_admission_receipt WHERE activity_id=?", Integer.class, id));
            String accepted = concurrentDirectReplay(id, "durable-it", 91L, "same-request");
            soldConsumer.onSoldBatch(List.of(msg(id, accepted)));
            assertEquals("NULL", jdbc.queryForObject(
                    "SELECT JSON_TYPE(JSON_EXTRACT(payload,'$.merchantId')) FROM seckill_admission_receipt WHERE order_id=?",
                    String.class, accepted));
            assertEquals("D:1:1", redis.opsForValue().get(RedisKey.seckillStatus(id)));
            assertEquals("1:1", jdbc.queryForObject(
                    "SELECT CONCAT(remaining,':',revision) FROM seckill_admission_inventory WHERE activity_id=?", String.class, id));
            redis.opsForValue().set(RedisKey.seckillStatus(id), "D:0:2");
            redis.opsForValue().set(RedisKey.seckillStockBucket(id, 1), "1");
            assertEquals(accepted, purchasing.seckill(id, "same-request"));
            UserContext.set(92L);
            org.junit.jupiter.api.Assertions.assertThrows(BizException.class, () -> purchasing.seckill(id, "next"));
            assertEquals("1:1:1", jdbc.queryForObject(
                    "SELECT CONCAT(remaining,':',revision,':',frozen) FROM seckill_admission_inventory WHERE activity_id=?", String.class, id));
            assertEquals(accepted, inventory.accept(admissionMessage(id, "durable-it", 91L, "frozen-replay"), "same-request"));
            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_admission_receipt WHERE activity_id=?", Integer.class, id));
            jdbc.update("UPDATE seckill_admission_inventory SET cutover_pending=TRUE WHERE activity_id=?",id);
            redis.delete(RedisKey.seckillStatus(id));
            redis.opsForList().rightPush(RedisKey.seckillStatus(id),"unreadable");
            org.junit.jupiter.api.Assertions.assertThrows(BizException.class, () -> inventory.recover(id));
            assertEquals("1:1:1",jdbc.queryForObject(
                    "SELECT CONCAT(revision,':',frozen,':',cutover_pending) FROM seckill_admission_inventory WHERE activity_id=?",String.class,id));
            redis.delete(RedisKey.seckillStatus(id));
            inventory.recover(id);
            legacyCutover.migrate(id);
            assertEquals("2:0:0",jdbc.queryForObject(
                    "SELECT CONCAT(revision,':',frozen,':',cutover_pending) FROM seckill_admission_inventory WHERE activity_id=?",String.class,id));
            String second = purchaseWithCreatedEvent(id, "next");
            assertEquals(0, jdbc.queryForObject("SELECT remaining FROM seckill_admission_inventory WHERE activity_id=?", Integer.class, id));
            assertEquals(accepted, inventory.accept(admissionMessage(id, "durable-it", 91L, "sold-out-replay"), "same-request"));
            assertEquals(true, inventory.release(id, 91L, accepted));
            assertEquals(true, inventory.release(id, 91L, accepted));
            confirmCancellation(id, 91L, accepted);
            assertEquals(false, inventory.release(id, 93L, second));
            UserContext.set(91L);
            assertEquals(accepted, purchasing.seckill(id, "same-request"));
            String replacement = purchaseWithCreatedEvent(id, "rebuy");
            org.junit.jupiter.api.Assertions.assertNotEquals(accepted, replacement);
            assertEquals(2, activityMapper.selectById(id).getSoldCount());
            assertEquals(2, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM seckill_admission_receipt WHERE activity_id=? AND active=1", Integer.class, id));
        } finally {
            UserContext.clear();
        }
    }

    private String concurrentDirectReplay(long id, String product, long user, String key) throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        try {
            var results = new ArrayList<java.util.concurrent.Future<String>>();
            for (String order : List.of("direct-replay-1", "direct-replay-2")) {
                results.add(pool.submit(() -> {
                    ready.countDown();
                    if (!start.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Concurrent admission did not start");
                    }
                    return inventory.accept(admissionMessage(id, product, user, order), key);
                }));
            }
            assertTrue(ready.await(10, TimeUnit.SECONDS));
            start.countDown();
            String first = results.get(0).get(10, TimeUnit.SECONDS);
            assertEquals(first, results.get(1).get(10, TimeUnit.SECONDS));
            return first;
        } finally {
            start.countDown();
            pool.shutdownNow();
        }
    }

    private SeckillOrderMessage admissionMessage(long id, String product, long user, String order) {
        var message = msg(id, order);
        message.setUserId(user);
        message.setProductCode(product);
        message.setMerchantId(Long.MAX_VALUE);
        message.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        message.setDurableAdmission(true);
        return message;
    }

    @Test
    void soldConsumer_shouldHandleOutOfOrderCancelAndSoldInRealRedisAndMysql() {
        assertNotNull(soldConsumer);
        assertEquals(0, activityMapper.selectById(2001L).getSoldCount());

        soldConsumer.onCancelBatch(List.of(msg(2001L, "ORD-OOO-IT")));
        soldConsumer.onSoldBatch(List.of(msg(2001L, "ORD-OOO-IT")));
        assertEquals(0, activityMapper.selectById(2001L).getSoldCount());

        soldConsumer.onSoldBatch(List.of(msg(2001L, "ORD-NORM-IT"), msg(2001L, "ORD-NORM-IT")));
        assertEquals(1, activityMapper.selectById(2001L).getSoldCount());

        soldConsumer.onCancelBatch(List.of(msg(2001L, "ORD-NORM-IT")));
        assertEquals(0, activityMapper.selectById(2001L).getSoldCount());
    }

    @Test
    void retryAfterDatabaseFailureMustApplySale() {
        int before = activityMapper.selectById(2001L).getSoldCount();
        var batch = List.of(msg(2001L, "fault-sale"));
        jdbc.execute("CREATE TRIGGER inject_sold_failure BEFORE UPDATE ON seckill_activity "
                + "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected failure'");
        try {
            org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, () -> soldConsumer.onSoldBatch(batch));
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_sold_contribution "
                    + "WHERE order_id='fault-sale'", Integer.class));
        } finally {
            jdbc.execute("DROP TRIGGER inject_sold_failure");
        }
        soldConsumer.onSoldBatch(batch);
        soldConsumer.onSoldBatch(batch);
        assertEquals(before + 1, activityMapper.selectById(2001L).getSoldCount());
        soldConsumer.onCancelBatch(batch);
    }

    @Test
    void overdueReceiptBlocksAdmissionUntilTheCreatedEventIsConfirmed() {
        String orderId = "IT-OVERDUE-RECEIPT";
        awaitHealthyAdmission();
        try {
            jdbc.update("""
                    INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,payload,retry_at,accepted_at)
                    VALUES (?,0,91321,JSON_OBJECT(),CURRENT_TIMESTAMP(3) + INTERVAL 1 HOUR,CURRENT_TIMESTAMP(3) - INTERVAL 2 SECOND)
                    """, orderId);
            backlog.sample();
            assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(),
                    org.junit.jupiter.api.Assertions.assertThrows(BizException.class, backlog::requireCapacity).getCode());
            var confirmed = msg(0L, orderId);
            confirmed.setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
            soldConsumer.onSoldBatch(List.of(confirmed));
            assertEquals(0, jdbc.queryForObject("SELECT delivery_pending FROM seckill_admission_receipt WHERE order_id=?",
                    Integer.class, orderId));
            awaitHealthyAdmission();
        } finally {
            jdbc.update("DELETE FROM seckill_admission_receipt WHERE order_id=?", orderId);
        }
    }

    private String purchaseWithCreatedEvent(long activity, String key) {
        awaitHealthyAdmission();
        String order = purchasing.seckill(activity, key);
        soldConsumer.onSoldBatch(List.of(msg(activity, order)));
        return order;
    }

    private void awaitHealthyAdmission() {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> {
            backlog.sample();
            org.junit.jupiter.api.Assertions.assertDoesNotThrow(backlog::requireCapacity);
        });
    }

    private void confirmCancellation(long activity, long user, String order) {
        var cancelled = msg(activity, order);
        cancelled.setUserId(user);
        soldConsumer.onCancelBatch(List.of(cancelled));
    }

    private SeckillOrderMessage msg(long activityId, String orderId) {
        SeckillOrderMessage m = new SeckillOrderMessage();
        m.setActivityId(activityId);
        m.setOrderId(orderId);
        m.setQuantity(1);
        return m;
    }
}
