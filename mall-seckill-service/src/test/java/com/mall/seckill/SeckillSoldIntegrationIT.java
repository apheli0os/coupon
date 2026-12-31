package com.mall.seckill;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.seckill.drill.ActivityCursorProbe;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.ResultCode;
import com.mall.common.R;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.JwtUtil;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.service.SeckillSoldOutGate;
import com.mall.seckill.service.impl.SeckillActivityServiceImpl;
import com.mall.seckill.consumer.KafkaDurableCancelConsumer;
import com.mall.seckill.service.KafkaDurableAdmissionService;
import com.mall.seckill.service.KafkaDurableMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import com.mall.seckill.consumer.SeckillSoldConsumer;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.job.SeckillActivityActivationJob;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.SoldContribution;
import com.mall.common.context.UserContext;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.AdmissionQueueProbe;
import com.mall.seckill.service.AdmissionBacklog;
import com.mall.seckill.service.SeckillService;
import com.mall.seckill.service.SeckillActivityService;
import com.mall.seckill.service.SkuSales;
import com.mall.seckill.domain.dto.SeckillActivityCreateDTO;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterAll;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.redisson.api.RedissonClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.math.BigDecimal;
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
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.when;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@SpringBootTest(classes = {SeckillServiceApplication.class, ActivityCursorProbe.class},
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "server.address=127.0.0.1")
@Tag("container-integration")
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
        registry.add("mall.seckill.admission.mode", () -> "sql-durable");
        registry.add("mall.seckill.sales.fast-insert", () -> "true");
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
    private JdbcTemplate jdbc;

    @Autowired
    private SeckillSoldConsumer soldConsumer;

    @Autowired
    private SeckillActivityMapper activityMapper;

    @Autowired
    private AdmissionMapper admissionMapper;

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

    @Autowired
    private LuaScriptExecutor lua;
    @Autowired
    private RedissonClient redisson;
    @Autowired
    private IdGenerator ids;
    @Autowired
    private MultiLevelCache cache;
    @Autowired
    private TransactionTemplate transactions;
    @Autowired
    private SeckillSoldOutGate soldOutGate;
    @Autowired
    private SeckillReservationStore reservations;
    @Autowired
    private JwtUtil jwt;
    @MockBean
    private OrderFeignClient orders;

    @Test
    void durableCloseReplaysOriginalRemainderAndLateReturnsSurviveRollback() {
        long id = ids.nextId();
        String code = "kd-" + id;
        var expiry = LocalDateTime.now().minusHours(1);
        jdbc.update("""
                INSERT INTO seckill_activity(id,name,product_code,product_name,seckill_price,original_price,total_stock,
                    start_time,end_time,status,create_time,update_time)
                VALUES (?,'fixture',?,'fixture',1,2,3,?,?,1,?,?)
                """, id, code, expiry.minusHours(1), expiry, expiry, expiry);
        skus.allocate(activityMapper.findForPublish(id));
        var store = new KafkaDurableReservationStore(lua, redis, json);
        var mode = new SeckillAdmissionProperties(SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE);
        var authority = org.mockito.Mockito.mock(KafkaDurableAdmissionService.class);
        when(authority.coversAcceptedAllocations(id, 2)).thenReturn(true);
        when(orders.readyToClose(id, 2, 1)).thenReturn(R.ok(true));
        when(orders.stockReturned(org.mockito.ArgumentMatchers.any())).thenReturn(R.ok(true));
        var service = new SeckillActivityServiceImpl(activityMapper, lua, redisson, ids, cache, transactions,
                admissionMapper, inventory, skus, mode, soldOutGate, store, authority, orders);
        var cancel = new KafkaDurableCancelConsumer(store, soldOutGate,
                new KafkaDurableMetrics(new SimpleMeterRegistry()), skus, orders);
        String run = store.currentServerRunId();
        var ttl = Duration.ofMinutes(10);
        store.publish(id, 3, 1, ttl, true, run);
        var before = durableAllocation(store, id, 1, run, ttl);
        var after = durableAllocation(store, id, 2, run, ttl);
        cancel.onCancel(before);
        transactions.executeWithoutResult(tx -> {
            assertTrue(service.end(id));
            tx.setRollbackOnly();
        });
        assertEquals(0, skus.get(code).available());
        var scan = org.mockito.Mockito.mock(SeckillActivityMapper.class);
        when(scan.highestActivityId()).thenReturn(id);
        when(scan.dueExpiries(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq(id), org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of(new SeckillActivityMapper.ExpiryCandidate(id, expiry, true)));
        new SeckillActivityActivationJob(scan, redis, cache, redisson, service, mode).syncActivityStatus();
        assertEquals("K:2:1", redis.opsForValue().get(RedisKey.seckillStatus(id)));
        assertEquals(2, skus.get(code).available());
        transactions.executeWithoutResult(tx -> {
            cancel.onCancel(after);
            tx.setRollbackOnly();
        });
        assertEquals(2, skus.get(code).available());
        cancel.onCancel(after);
        cancel.onCancel(after);
        cancel.onCancel(before);
        assertFalse(service.end(id));
        assertEquals(3, skus.get(code).available());
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_admission_receipt "
                + "WHERE activity_id=? AND active=FALSE AND retry_at IS NULL", Integer.class, id));
        for (int i = 0; i < RedisKey.SECKILL_STOCK_BUCKETS; i++) {
            assertEquals("0", redis.opsForValue().get(RedisKey.seckillStockBucket(id, i)));
        }
    }

    @Test
    void rolledBackSnapshotCannotMakeTheLastPaidUnitAvailableAgain() {
        long id = ids.nextId();
        String code = "snapshot-" + id;
        var expiry = LocalDateTime.now().minusMinutes(2);
        jdbc.update("""
                INSERT INTO seckill_activity(id,name,product_code,product_name,seckill_price,original_price,total_stock,
                    start_time,end_time,status,create_time,update_time)
                VALUES (?,'fixture',?,'fixture',1,2,1,?,?,1,?,?)
                """, id, code, expiry.minusHours(1), expiry, expiry, expiry);
        skus.allocate(activityMapper.findForPublish(id));
        var store = new KafkaDurableReservationStore(lua, redis, json);
        var mode = new SeckillAdmissionProperties(SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE);
        var authority = org.mockito.Mockito.mock(KafkaDurableAdmissionService.class);
        var service = new SeckillActivityServiceImpl(activityMapper, lua, redisson, ids, cache, transactions,
                admissionMapper, inventory, skus, mode, soldOutGate, store, authority, orders);
        store.publish(id, 1, 1, Duration.ofMinutes(10), true, store.currentServerRunId());
        when(authority.coversAcceptedAllocations(id, 0)).thenReturn(false, true);
        when(orders.readyToClose(id, 0, 0)).thenReturn(R.ok(false));
        assertFalse(service.end(id));
        assertFalse(service.end(id));
        assertEquals(0, skus.get(code).available());
        assertEquals(1, activityMapper.selectById(id).getStatus());
        awaitHealthyAdmission();
        assertEquals(ResultCode.SECKILL_SOLD_OUT.getCode(),
                assertThrows(BizException.class, () -> skus.buy(code, 1, "ordinary", 42)).getCode());
    }

    @Test
    void pausedRestartedAndInconsistentRedisCannotClose() {
        var store = new KafkaDurableReservationStore(lua, redis, json);
        var ttl = Duration.ofMinutes(10);
        long id = ids.nextId();
        String run = store.currentServerRunId();
        store.publish(id, 1, 1, ttl, true, run);
        store.pause(id);
        assertEquals("FROZEN", store.close(id, ttl).status());
        long restarted = ids.nextId();
        store.publish(restarted, 1, 1, ttl, true, "old-run");
        assertEquals("FROZEN", store.close(restarted, ttl).status());
        long corrupt = ids.nextId();
        store.publish(corrupt, 1, 1, ttl, true, run);
        redis.opsForValue().set(RedisKey.seckillStockBucket(corrupt, 0), "0", ttl);
        assertEquals("CORRUPT", store.close(corrupt, ttl).status());
    }

    private SeckillOrderMessage durableAllocation(KafkaDurableReservationStore store, long id, long user, String run,
            Duration ttl) {
        var order = msg(id, ids.nextIdStr());
        order.setUserId(user);
        order.setRequestKey("k" + user);
        var hold = store.reserve(order, order.getRequestKey(), ttl, run, 0);
        assertEquals(KafkaDurableReservationStore.ReserveOutcome.RESERVED, hold.outcome());
        order.setAdmissionEpoch(hold.epoch());
        order.setAllocationSlot(hold.slot());
        order.setAllocationVersion(hold.version());
        order.setStockBucket(hold.bucket());
        assertEquals("OK", store.complete(id, user, order.getRequestKey(), order.getOrderId(),
                hold.epoch(), hold.slot(), hold.version()));
        return order;
    }

    @Test
    @org.springframework.transaction.annotation.Transactional
    void activityInfoReadsAcrossTheFlywayColumnCollations() {
        var collations = jdbc.queryForList("""
                SELECT collation_name FROM information_schema.columns
                WHERE table_schema=DATABASE() AND column_name='product_code'
                  AND table_name IN ('seckill_activity','sku_inventory')
                ORDER BY table_name
                """, String.class);
        assertEquals(List.of("utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci"), collations);

        long id = 9_100_000_000_000_003_001L;
        long missingSkuId = id + 1;
        String code = "admission-collation";
        String missingCode = "admission-collation-missing-sku";
        var start = LocalDateTime.of(2040, 1, 1, 12, 0);
        var end = start.plusHours(1);
        jdbc.update("""
                INSERT INTO sku_inventory(product_code,product_name,merchant_id,price,total_stock,available,verified)
                VALUES (?,'fixture',42,2,4,0,TRUE)
                """, code);
        jdbc.update("""
                INSERT INTO seckill_activity(id,name,product_code,product_name,seckill_price,original_price,total_stock,
                start_time,end_time,status,create_time,update_time)
                VALUES (?,'fixture',?,'fixture',1,2,4,?,?,1,?,?),
                       (?,'fixture',?,'fixture',1,2,4,?,?,1,?,?)
                """, id, code, start, end, start, start, missingSkuId, missingCode, start, end, start, start);
        assertEquals(new AdmissionMapper.ActivityInfo(1, start, end, code, 42L, true), admissionMapper.activityInfo(id));
        assertEquals(new AdmissionMapper.ActivityInfo(1, start, end, missingCode, null, false),
                admissionMapper.activityInfo(missingSkuId));
    }

    @Test
    void cancelledShardedReceiptSurvivesCutoverAndKeyedHttpRetryWithoutCreatingADurableOrder() throws Exception {
        var candidate = new SeckillActivityCreateDTO();
        candidate.setName("Cutover receipt");
        candidate.setProductCode("legacy-cancel-cutover-it");
        candidate.setProductName("Cutover receipt");
        candidate.setSeckillPrice(BigDecimal.TEN);
        candidate.setStartTime(LocalDateTime.now().minusHours(1));
        candidate.setEndTime(LocalDateTime.now().plusHours(1));
        candidate.setTotalStock(2);
        long id = activities.create(candidate);
        var sharded = new SeckillActivityServiceImpl(activityMapper, lua, redisson, ids, cache, transactions,
                admissionMapper, inventory, skus, new SeckillAdmissionProperties(SeckillAdmissionProperties.Mode.REDIS_SHARDED),
                soldOutGate);
        sharded.publish(id);
        assertEquals(RedisKey.STATUS_ACTIVE, redis.opsForValue().get(RedisKey.seckillStatus(id)));

        long user = 91_001L;
        String key = "cancelled-before-cutover";
        var original = msg(id, "legacy-cancel-cutover-order");
        original.setUserId(user);
        original.setReservationTracked(true);
        long[] reserved = reservations.reserve(original, key, Duration.ofHours(2));
        assertEquals(0, reserved[0]);
        int bucket = Math.toIntExact(reserved[1]);
        original.setStockBucket(bucket);
        assertTrue(reservations.claim(original));
        reservations.complete(id, original.getOrderId());
        soldConsumer.onSoldBatch(List.of(original));
        assertEquals(1, activityMapper.selectById(id).getSoldCount());

        assertTrue(inventory.releaseLegacy(id, user, original.getOrderId(), bucket));
        soldConsumer.onCancelBatch(List.of(original));
        assertEquals(0, activityMapper.selectById(id).getSoldCount());
        when(orders.outstandingStockCountForCutover(id)).thenReturn(R.ok(0L));
        legacyCutover.migrate(id);
        assertEquals(original.getOrderId(), admissionMapper.archivedReceipt(id, user, key));
        assertTrue(redis.delete(RedisKey.seckillRequestReceipt(id, user, key)));
        assertFalse(jdbc.queryForObject(
                "SELECT legacy_quota FROM sku_activity_allocation WHERE activity_id=?", Boolean.class, id));
        assertEquals("D:1:2", redis.opsForValue().get(RedisKey.seckillStatus(id)));

        awaitHealthyAdmission();
        var uri = new URI("http", null, "127.0.0.1", port, "/api/seckill/" + id + "/buy", "receiptVersion=2", null);
        var request = HttpRequest.newBuilder(uri)
                .header(JwtUtil.HEADER, JwtUtil.PREFIX + jwt.generateToken(user, "cutover-buyer"))
                .header("Idempotency-Key", key)
                .timeout(Duration.ofSeconds(5))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(202, response.statusCode());
        var receipt = json.readTree(response.body()).path("data");
        assertEquals(original.getOrderId(), receipt.path("orderId").asText());
        assertEquals("PROVISIONAL", receipt.path("state").asText());
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_admission_receipt WHERE activity_id=?", Integer.class, id));
        assertEquals(2, jdbc.queryForObject("SELECT remaining FROM seckill_admission_inventory WHERE activity_id=?", Integer.class, id));
        assertEquals("D:1:2", redis.opsForValue().get(RedisKey.seckillStatus(id)));
    }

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
            assertEquals("77", jdbc.queryForObject("""
                    SELECT JSON_UNQUOTE(JSON_EXTRACT(payload,'$.merchantId')) FROM seckill_admission_receipt WHERE order_id=?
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

    @Autowired
    private TransactionTemplate admissionTransactions;

    @Test
    void coalescesBuyersAndChecksBinaryReceiptsAndOwnerUniquenessUnderTheMysqlLock() throws Exception {
        var candidate = new SeckillActivityCreateDTO();
        candidate.setName("Batch admission");
        candidate.setProductCode("durable-batch-it");
        candidate.setProductName("Batch admission");
        candidate.setSeckillPrice(BigDecimal.TEN);
        candidate.setStartTime(LocalDateTime.now().minusHours(1));
        candidate.setEndTime(LocalDateTime.now().plusHours(1));
        candidate.setTotalStock(4);
        skus.register(candidate.getProductCode(), candidate.getProductName(), 77L, candidate.getSeckillPrice(), 4);
        long id = activities.create(candidate);
        activities.publish(id);
        String key = "a".repeat(64);
        var first = batchPurchase(id, 101, "batch-first", key);
        var replay = batchPurchase(id, 101, "batch-replay", key);
        var sameUser = batchPurchase(id, 101, "batch-duplicate", "A".repeat(64));
        var second = batchPurchase(id, 102, "batch-second", key);
        var third = batchPurchase(id, 103, "batch-third", key);
        try {
            awaitHealthyAdmission();
            var diagnostics = new JdbcTemplate(new DriverManagerDataSource(MYSQL.getJdbcUrl(), "root", MYSQL.getPassword()));
            admissionTransactions.executeWithoutResult(tx -> {
                jdbc.queryForObject("SELECT remaining FROM seckill_admission_inventory WHERE activity_id=? FOR UPDATE", Integer.class, id);
                Long holdingConnection = jdbc.queryForObject("SELECT CONNECTION_ID()", Long.class);
                submit(first);
                await().atMost(Duration.ofSeconds(5)).until(() -> diagnostics.queryForObject("""
                        SELECT COUNT(*) FROM performance_schema.data_lock_waits w
                        JOIN performance_schema.threads th ON th.THREAD_ID=w.BLOCKING_THREAD_ID
                        JOIN performance_schema.data_locks lk ON lk.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
                        WHERE th.PROCESSLIST_ID=? AND lk.OBJECT_SCHEMA=? AND lk.OBJECT_NAME='seckill_admission_inventory'
                        """, Integer.class, holdingConnection, MYSQL.getDatabaseName()) > 0);
                int depth = 0;
                for (var queued : List.of(replay, sameUser, second, third)) {
                    submit(queued);
                    int expected = ++depth;
                    await().atMost(Duration.ofSeconds(5)).until(() -> AdmissionQueueProbe.queued(inventory, id) == expected);
                }
            });

            assertEquals("batch-first", first.get(5, TimeUnit.SECONDS));
            assertEquals("batch-first", replay.get(5, TimeUnit.SECONDS));
            var duplicate = assertThrows(ExecutionException.class, () -> sameUser.get(5, TimeUnit.SECONDS));
            assertEquals(ResultCode.SECKILL_DUPLICATE.getCode(), ((BizException) duplicate.getCause()).getCode());
            assertEquals("batch-second", second.get(5, TimeUnit.SECONDS));
            assertEquals("batch-third", third.get(5, TimeUnit.SECONDS));
            assertEquals("2:1", jdbc.queryForObject(
                    "SELECT CONCAT(revision,':',remaining) FROM seckill_admission_inventory WHERE activity_id=?", String.class, id));
            assertEquals(3, jdbc.queryForObject("""
                    SELECT COUNT(*) FROM seckill_admission_receipt WHERE activity_id=? AND active=TRUE
                    AND OCTET_LENGTH(request_key)=64 AND request_key=CAST(? AS BINARY)
                    """, Integer.class, id, key));
            assertThrows(DuplicateKeyException.class, () -> jdbc.update("""
                    INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,request_key,payload)
                    VALUES ('batch-conflict',?,101,'different',JSON_OBJECT())
                    """, id));
            assertEquals("D:2:1", redis.opsForValue().get(RedisKey.seckillStatus(id)));
            int buckets = IntStream.range(0, RedisKey.SECKILL_STOCK_BUCKETS)
                    .map(bucket -> Integer.parseInt(redis.opsForValue().get(RedisKey.seckillStockBucket(id, bucket)))).sum();
            assertEquals(1, buckets);
        } finally {
            jdbc.update("DELETE FROM seckill_admission_receipt WHERE activity_id=?", id);
        }
    }

    private FutureTask<String> batchPurchase(long id, long user, String order, String key) {
        var message = msg(id, order);
        message.setUserId(user);
        message.setProductCode("durable-batch-it");
        message.setProductName("Batch admission");
        message.setSeckillPrice(BigDecimal.TEN);
        message.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        message.setDurableAdmission(true);
        return new FutureTask<>(() -> inventory.accept(message, key).receipt().orderId());
    }

    private void submit(FutureTask<String> task) {
        var thread = new Thread(task, "admission-it-buyer");
        thread.setDaemon(true);
        thread.start();
    }

    @Test
    void staleRedisCannotReplaceACommittedReceiptOrSellTheSameUnitTwice() {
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
            String accepted = purchaseWithCreatedEvent(id, "same-request");
            redis.opsForValue().set(RedisKey.seckillStatus(id), "D:0:2");
            redis.opsForValue().set(RedisKey.seckillStockBucket(id, 1), "1");
            assertEquals(accepted, purchasing.seckill(id, "same-request"));
            redis.opsForValue().set(RedisKey.seckillStatus(id), RedisKey.STATUS_ACTIVE);
            UserContext.set(92L);
            org.junit.jupiter.api.Assertions.assertThrows(BizException.class, () -> purchasing.seckill(id, "next"));
            assertEquals(0, jdbc.queryForObject("SELECT frozen FROM seckill_admission_inventory WHERE activity_id=?", Integer.class, id));
            assertEquals(RedisKey.STATUS_ACTIVE, redis.opsForValue().get(RedisKey.seckillStatus(id)));
            jdbc.update("UPDATE seckill_admission_inventory SET frozen=TRUE, cutover_pending=TRUE WHERE activity_id=?", id);
            redis.delete(RedisKey.seckillStatus(id));
            redis.opsForList().rightPush(RedisKey.seckillStatus(id), "unreadable");
            org.junit.jupiter.api.Assertions.assertThrows(BizException.class, () -> inventory.recover(id));
            assertEquals("1:1:1", jdbc.queryForObject(
                    "SELECT CONCAT(revision,':',frozen,':',cutover_pending) FROM seckill_admission_inventory WHERE activity_id=?", String.class, id));
            redis.delete(RedisKey.seckillStatus(id));
            inventory.recover(id);
            legacyCutover.migrate(id);
            assertEquals("2:0:0", jdbc.queryForObject(
                    "SELECT CONCAT(revision,':',frozen,':',cutover_pending) FROM seckill_admission_inventory WHERE activity_id=?", String.class, id));
            redis.opsForValue().set(RedisKey.seckillStatus(id), "D:0:2");
            redis.opsForValue().set(RedisKey.seckillStockBucket(id, 1), "1");
            String second = purchaseWithCreatedEvent(id, "next");
            assertEquals(0, jdbc.queryForObject("SELECT remaining FROM seckill_admission_inventory WHERE activity_id=?", Integer.class, id));
            assertEquals("D:3:0", redis.opsForValue().get(RedisKey.seckillStatus(id)));
            assertEquals("0", redis.opsForValue().get(RedisKey.seckillStockBucket(id, 1)));
            UserContext.set(94L);
            assertEquals(ResultCode.SECKILL_SOLD_OUT.getCode(),
                    org.junit.jupiter.api.Assertions.assertThrows(BizException.class, () -> purchasing.seckill(id, "overflow")).getCode());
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

    private SeckillOrderMessage kafkaSale(long id, String key, int quantity) {
        var message = msg(id, key);
        message.setQuantity(quantity);
        message.setStockBucket(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET);
        return message;
    }

    private void assertSales(long activity, int sold, int contributions) {
        assertEquals(sold, activityMapper.selectById(activity).getSoldCount());
        assertEquals(sold, jdbc.queryForObject("SELECT COALESCE(SUM(quantity),0) FROM seckill_sold_contribution "
                + "WHERE activity_id=?", Integer.class, activity));
        assertEquals(contributions, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_sold_contribution "
                + "WHERE activity_id=?", Integer.class, activity));
    }

    private void insertSaleActivity(long activity) {
        jdbc.update("""
                INSERT INTO seckill_activity(id,name,product_code,product_name,seckill_price,original_price,
                    total_stock,start_time,end_time,create_time,update_time)
                VALUES (?,'sale','sale-it','fixture',1,2,100,NOW(),NOW()+INTERVAL 1 HOUR,NOW(),NOW())
                """, activity);
    }

    private void removeSaleActivity(long activity) {
        jdbc.update("DELETE FROM seckill_sold_contribution WHERE activity_id=?", activity);
        jdbc.update("DELETE FROM seckill_activity WHERE id=?", activity);
    }

    @Test
    void speculativeSalesRollBackOnReplayAndRespectCancellationTombstones(
            @Autowired io.micrometer.core.instrument.MeterRegistry meters) {
        long id = Long.MAX_VALUE - 9;
        var fast = meters.get("mall.seckill.sales.fast.rows").counter();
        var rereads = meters.get("mall.seckill.sales.fast.rereads").counter();
        var a = kafkaSale(id, "sale-1", 3);
        var b = kafkaSale(id, "sale-2", 2);
        var c = kafkaSale(id, "sale-3", 4);
        var d = kafkaSale(id, "sale-4", 1);
        var e = kafkaSale(id, "sale-5", 2);
        double previous = fast.count();
        double beforeRetry = rereads.count();
        insertSaleActivity(id);
        try {
            soldConsumer.onSoldBatch(List.of(a, a, b));
            assertSales(id, 5, 2);
            assertEquals(previous + 2, fast.count());
            soldConsumer.onCancelBatch(List.of(kafkaSale(id, "sale-1", 9), c));
            assertSales(id, 2, 3);
            soldConsumer.onSoldBatch(List.of(d, a, b, c));
            assertSales(id, 3, 4);
            assertEquals(beforeRetry + 1, rereads.count());
            soldConsumer.onSoldBatch(List.of(d, b, a));
            assertSales(id, 3, 4);
            soldConsumer.onCancelBatch(List.of(e, b, d));
            soldConsumer.onSoldBatch(List.of(e));
            assertSales(id, 0, 5);
        } finally {
            removeSaleActivity(id);
        }
    }

    @Test
    void conflictingSalesRollBackBeforeRetryAndNeverResurrectAnAlias() {
        long id = Long.MAX_VALUE - 10;
        var a = kafkaSale(id, "guard-sale-A", 2);
        var b = kafkaSale(id, "guard-sale-B", 3);
        insertSaleActivity(id);
        try {
            jdbc.execute("""
                    CREATE TRIGGER reject_sale_key BEFORE INSERT ON seckill_sold_contribution
                    FOR EACH ROW BEGIN
                        IF NEW.order_id = 'guard-sale-B' THEN
                            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Reject second contribution';
                        END IF;
                    END
                    """);
            try {
                assertThrows(org.springframework.dao.DataAccessException.class, () -> soldConsumer.onSoldBatch(List.of(a, b)));
                assertSales(id, 0, 0);
            } finally {
                jdbc.execute("DROP TRIGGER reject_sale_key");
            }
            soldConsumer.onSoldBatch(List.of(a, b));
            assertSales(id, 5, 2);
            soldConsumer.onCancelBatch(List.of(a));
            var alias = kafkaSale(id, "guard-sale-a", 2);
            if (!activityMapper.contributions(id, List.of(alias.getOrderId())).isEmpty()) {
                assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
                        () -> soldConsumer.onSoldBatch(List.of(alias)));
                assertSales(id, 3, 2);
            } else {
                soldConsumer.onSoldBatch(List.of(alias));
                assertSales(id, 5, 3);
            }
        } finally {
            removeSaleActivity(id);
        }
    }

    @Test
    void concurrentCreationReplayAndReleaseLeaveOneContributionPerOrder() throws Exception {
        long id = Long.MAX_VALUE - 11;
        var first = kafkaSale(id, "race-1", 2);
        var shared = kafkaSale(id, "race-2", 3);
        var last = kafkaSale(id, "race-3", 4);
        var gate = new CyclicBarrier(3);
        var pool = Executors.newFixedThreadPool(3);
        insertSaleActivity(id);
        try {
            var a = pool.submit(() -> {
                gate.await(5, TimeUnit.SECONDS);
                soldConsumer.onSoldBatch(List.of(first, shared));
                return true;
            });
            var b = pool.submit(() -> {
                gate.await(5, TimeUnit.SECONDS);
                soldConsumer.onSoldBatch(List.of(last, shared));
                return true;
            });
            var c = pool.submit(() -> {
                gate.await(5, TimeUnit.SECONDS);
                soldConsumer.onCancelBatch(List.of(shared));
                return true;
            });
            for (var future : List.of(a, b, c)) {
                assertTrue(future.get(15, TimeUnit.SECONDS));
            }
            assertSales(id, 6, 3);
            soldConsumer.onSoldBatch(List.of(shared, first, last));
            assertSales(id, 6, 3);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            removeSaleActivity(id);
        }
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
    void distinctActivityLocksAllowConcurrentFirstContributionsInOneIndexGap() throws Exception {
        long left = Long.MAX_VALUE - 1;
        long right = Long.MAX_VALUE;
        var barrier = new CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        try {
            for (long id : List.of(left, right)) {
                jdbc.update("""
                        INSERT INTO seckill_activity(id,name,product_code,product_name,seckill_price,original_price,
                            total_stock,start_time,end_time,create_time,update_time)
                        VALUES (?,'gap','gap-it','fixture',1,2,1,NOW(),NOW()+INTERVAL 1 HOUR,NOW(),NOW())
                        """, id);
            }
            var first = pool.submit(() -> writeFirstContribution(left, barrier));
            var second = pool.submit(() -> writeFirstContribution(right, barrier));
            first.get(15, TimeUnit.SECONDS);
            second.get(15, TimeUnit.SECONDS);
            for (long id : List.of(left, right)) {
                var replay = msg(id, "gap-sale");
                replay.setStockBucket(1);
                soldConsumer.onSoldBatch(List.of(replay));
                assertEquals(1, activityMapper.selectById(id).getSoldCount());
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            jdbc.update("DELETE FROM seckill_sold_contribution WHERE activity_id IN (?,?)", left, right);
            jdbc.update("DELETE FROM seckill_activity WHERE id IN (?,?)", left, right);
        }
    }

    private void writeFirstContribution(long activityId, CyclicBarrier barrier) {
        admissionTransactions.executeWithoutResult(tx -> {
            assertEquals(activityId, activityMapper.lockActivity(activityId));
            assertTrue(activityMapper.contributions(activityId, List.of("gap-sale")).isEmpty());
            try {
                barrier.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            } catch (java.util.concurrent.BrokenBarrierException | java.util.concurrent.TimeoutException failure) {
                throw new IllegalStateException(failure);
            }
            assertEquals(1, activityMapper.insertContributions(activityId, List.of(new SoldContribution("gap-sale", 1))));
            assertEquals(1, activityMapper.addContributions(activityId, 1));
        });
    }

    @Test
    void acknowledgingAnExpiredBatchNeverWaitsForAnotherActivitysDispatchRow() throws Exception {
        var users = IntStream.rangeClosed(1, 500).boxed().toList();
        var orders = users.stream().map(user -> "IT-ACK-A-" + user).toList();
        try {
            jdbc.batchUpdate("""
                    INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,payload,retry_at)
                    VALUES (?,91322,?,JSON_OBJECT(),NULL)
                    """, users, 100, (statement, user) -> {
                statement.setString(1, "IT-ACK-A-" + user);
                statement.setInt(2, user);
            });
            jdbc.update("""
                    INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,payload,retry_at)
                    VALUES ('IT-ACK-B',91323,91323,JSON_OBJECT(),NULL)
                    """);
            try (var holder = jdbc.getDataSource().getConnection()) {
                holder.setAutoCommit(false);
                try (var change = holder.prepareStatement("""
                        UPDATE seckill_admission_receipt SET retry_at=NOW(3)+INTERVAL 1 DAY WHERE order_id='IT-ACK-B'
                        """)) {
                    assertEquals(1, change.executeUpdate());
                    admissionTransactions.executeWithoutResult(tx -> {
                        jdbc.execute("SET @ack_test_timeout=@@SESSION.innodb_lock_wait_timeout");
                        jdbc.execute("SET SESSION innodb_lock_wait_timeout=1");
                        try {
                            admissionMapper.delivered(91322, orders);
                            admissionMapper.expediteRetry(orders);
                            assertEquals(0, pendingReceiptsInBatch());
                            assertEquals(2, jdbc.update("""
                                    UPDATE seckill_admission_receipt SET retry_at=NOW(3)+INTERVAL 1 DAY
                                    WHERE order_id IN ('IT-ACK-A-1','IT-ACK-A-2')
                                    """));
                            admissionMapper.expediteRetry(orders);
                            assertTrue(admissionMapper.hasDueDispatch());
                            assertEquals(2, jdbc.queryForObject("""
                                    SELECT COUNT(*) FROM seckill_admission_receipt
                                    WHERE activity_id=91322 AND retry_at<=NOW(3)
                                    """, Integer.class));
                            admissionMapper.delivered(91322, orders);
                            assertEquals(0, pendingReceiptsInBatch());
                            admissionMapper.expediteRetry(orders);
                            assertEquals(0, pendingReceiptsInBatch());
                            assertEquals(orders.size(), admissionMapper.lockReceipts(91322, orders).size());
                            assertEquals(orders.size(), admissionMapper.releaseBatch(91322, orders));
                        } finally {
                            jdbc.execute("SET SESSION innodb_lock_wait_timeout=@ack_test_timeout");
                        }
                    });
                } finally {
                    holder.rollback();
                }
            }
            assertEquals(0, jdbc.queryForObject("""
                    SELECT COUNT(*) FROM seckill_admission_receipt WHERE activity_id=91322 AND (active OR delivery_pending)
                    """, Integer.class));
            assertEquals(1, jdbc.queryForObject("""
                    SELECT COUNT(*) FROM seckill_admission_receipt WHERE activity_id=91323 AND active AND NOT delivery_pending
                    """, Integer.class));
        } finally {
            jdbc.update("DELETE FROM seckill_admission_receipt WHERE activity_id IN (91322,91323)");
        }
    }

    private int pendingReceiptsInBatch() {
        return jdbc.queryForObject("""
                SELECT COUNT(*) FROM seckill_admission_receipt WHERE activity_id=91322 AND delivery_pending
                """, Integer.class);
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

    @Test
    void partitionedSeckillFenceFollowerArbitratesEightRealKafkaPartitionsAndRejectsMisrouted() throws Exception {
        com.mall.seckill.service.PartitionedFenceFollowerKafkaFixture.verifyEightPartitionArbitration(
                KAFKA.getBootstrapServers(), redis, lua, json);
    }

    private SeckillOrderMessage msg(long activityId, String orderId) {
        SeckillOrderMessage m = new SeckillOrderMessage();
        m.setActivityId(activityId);
        m.setOrderId(orderId);
        m.setQuantity(1);
        return m;
    }
}
