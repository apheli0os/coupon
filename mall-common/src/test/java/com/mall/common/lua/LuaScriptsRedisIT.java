package com.mall.common.lua;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.ReleaseReason;
import com.mall.common.util.IssuerScriptJar;
import com.mall.common.util.LuaScriptExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.spring.data.connection.RedissonConnectionFactory;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("container-integration")
class LuaScriptsRedisIT {

    private static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
                    .withExposedPorts(6379)
                    .withTmpFs(Map.of("/data", "rw,nosuid,nodev,size=32m,mode=1777"))
                    .withCommand("redis-server", "--save", "", "--appendonly", "no");

    private static RedissonClient redissonClient;
    private static RedissonConnectionFactory connectionFactory;
    private static StringRedisTemplate redisTemplate;
    private static LuaScriptExecutor luaExecutor;

    @BeforeAll
    static void startRedis() throws Exception {
        REDIS.start();
        Config config = new Config();
        config.useSingleServer()
                .setAddress("redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
        redissonClient = Redisson.create(config);
        connectionFactory = new RedissonConnectionFactory(redissonClient);
        connectionFactory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(connectionFactory);
        luaExecutor = new LuaScriptExecutor(redisTemplate);
    }

    @Test
    void revocationChecksPreserveRequestOrderAndObserveSubsequentRevocation() {
        String a = RedisKey.jwtBlacklist("batch-a");
        String b = RedisKey.jwtBlacklist("batch-b");
        redisTemplate.opsForValue().set(b, "1", Duration.ofMinutes(1));
        var keys = List.of(a, b, a);
        assertEquals(List.of("0", "1", "0"), luaExecutor.executeStrings("lua/jwt_revocation_batch.lua", keys));
        redisTemplate.opsForValue().set(a, "1", Duration.ofMinutes(1));
        assertEquals(List.of("1", "1", "1"), luaExecutor.executeStrings("lua/jwt_revocation_batch.lua", keys));
    }

    @Test
    void pinnedSourcesReloadAfterScriptFlushAndNeverReuseRedisVerdicts(@TempDir Path directory) throws Exception {
        var registry = new SimpleMeterRegistry();
        try (var jar = new IssuerScriptJar(directory)) {
            var pinned = jar.executor(redisTemplate, registry);
            String first = RedisKey.jwtBlacklist("issuer-a");
            String second = RedisKey.jwtBlacklist("issuer-b");
            var tokens = List.of(first, second, first);
            redisTemplate.opsForValue().set(second, "1", Duration.ofMinutes(1));
            assertEquals(List.of("0", "1", "0"), pinned.executeStrings(IssuerScriptJar.REVOCATION, tokens));

            long template = 811L;
            String owner = "a".repeat(64);
            String peer = "b".repeat(64);
            var keys = List.of(RedisKey.couponStock(template), RedisKey.couponClaimHash(template), RedisKey.couponStatus(template),
                    RedisKey.couponClaimPayloads(template), RedisKey.couponClaimsDue(template), RedisKey.couponClaimRevision(template),
                    RedisKey.couponClaimRequests(template),
                    RedisKey.couponClaimToken(template, 11L), RedisKey.couponClaimTicket(template, 21L, owner),
                    RedisKey.couponClaimToken(template, 12L), RedisKey.couponClaimTicket(template, 22L, peer));
            redisTemplate.opsForValue().set(RedisKey.couponStatus(template), "1", Duration.ofMinutes(1));
            redisTemplate.opsForValue().set(RedisKey.couponStock(template), "2");
            assertEquals(List.of(0L, 0L, 2L), pinned.execute(IssuerScriptJar.HOLD, keys,
                    "reserve", 2, 1, 2, 11, 21, owner, "", 12, 22, peer, ""));

            var flush = REDIS.execInContainer("redis-cli", "SCRIPT", "FLUSH", "SYNC");
            assertEquals(0, flush.getExitCode());
            assertEquals("OK", flush.getStdout().trim());
            redisTemplate.opsForValue().set(first, "1", Duration.ofMinutes(1));
            assertEquals(List.of("1", "1", "1"), pinned.executeStrings(IssuerScriptJar.REVOCATION, tokens));
            assertEquals(List.of(-5L, 2L, 0L), pinned.execute(IssuerScriptJar.HOLD, keys, "complete", 2, 11, 21, owner, 12, 22, owner));
            assertEquals(2L, redisTemplate.opsForHash().size(RedisKey.couponClaimPayloads(template)));
            for (int attempt = 0; attempt < 2; attempt++) {
                assertEquals(List.of(1L, 2L, 0L), pinned.execute(IssuerScriptJar.HOLD, keys, "complete", 2, 11, 21, owner, 12, 22, peer));
            }
            assertEquals("0", redisTemplate.opsForValue().get(RedisKey.couponStock(template)));
            assertEquals(2L, redisTemplate.opsForHash().size(RedisKey.couponClaimHash(template)));
            assertEquals(0L, redisTemplate.opsForHash().size(RedisKey.couponClaimPayloads(template)));
            assertEquals(0L, redisTemplate.opsForZSet().size(RedisKey.couponClaimsDue(template)));
            assertEquals(1, jar.reads(IssuerScriptJar.REVOCATION));
            assertEquals(1, jar.reads(IssuerScriptJar.HOLD));
            assertEquals(2, registry.get("mall.redis.issuer.pinned.calls").tag("script", "revocation").counter().count());
            assertEquals(4, registry.get("mall.redis.issuer.pinned.calls").tag("script", "hold").counter().count());
        } finally {
            registry.close();
        }
    }

    @AfterAll
    static void stopRedis() throws Exception {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
        if (redissonClient != null) {
            redissonClient.shutdown();
        }
    }

    @BeforeEach
    void flushKeys() {
        Set<String> keys = redisTemplate.keys("*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {16, 17, 32})
    void durablePipelineKeepsOrderAndBatchValidatesLastRowBeforeMutatingAnyReservation(int count) {
        var store = new KafkaDurableReservationStore(luaExecutor, redisTemplate, new ObjectMapper().findAndRegisterModules());
        String server = store.currentServerRunId();
        var ttl = Duration.ofMinutes(5);
        store.publish(73L, count, 1L, ttl, true, server);
        var messages = new ArrayList<SeckillOrderMessage>();
        for (int i = 0; i < count; i++) {
            var message = new SeckillOrderMessage();
            message.setOrderId("kafka-" + i);
            message.setUserId(701L + i);
            message.setActivityId(73L);
            message.setRequestKey("key-" + i);
            var hold = store.reserve(message, message.getRequestKey(), ttl, server, 0);
            assertEquals(KafkaDurableReservationStore.ReserveOutcome.RESERVED, hold.outcome());
            message.setAdmissionEpoch(hold.epoch());
            message.setAllocationSlot(hold.slot());
            message.setAllocationVersion(hold.version());
            message.setStockBucket(hold.bucket());
            store.updateSignedPayload(73L, message.getOrderId(), message);
            messages.add(message);
        }
        var snapshot = store.readBatch(73L, messages.stream().map(SeckillOrderMessage::getOrderId).toList());
        assertEquals(count, snapshot.meta().totalStock());
        assertEquals(messages, snapshot.snapshots().stream().map(KafkaDurableReservationStore.ReservationSnapshot::message).toList());
        assertNull(store.readBatch(73L, List.of("kafka-0", "absent")));
        var last = messages.get(count - 1);
        assertThrows(IllegalArgumentException.class, () -> store.completeBatch(73L, java.util.Collections.nCopies(33, last)));
        assertThrows(IllegalArgumentException.class, () -> store.readBatch(73L, java.util.Collections.nCopies(33, last.getOrderId())));
        var bad = last.copy();
        bad.setAllocationVersion(17);
        messages.set(count - 1, bad);
        assertFalse(store.completeBatch(73L, messages));
        assertEquals(KafkaDurableReservationStore.ReservationState.RESERVED_PENDING, store.findReservation(73L, "kafka-0").state());
        assertEquals((long) count, redisTemplate.opsForZSet().size(RedisKey.seckillKafkaDurableDue(73L)));
        messages.set(count - 1, last);
        assertTrue(store.completeBatch(73L, messages));
        assertTrue(store.completeBatch(73L, messages));
        assertEquals(0L, redisTemplate.opsForZSet().size(RedisKey.seckillKafkaDurableDue(73L)));
        assertEquals("RELEASED", store.release(73L, last.getStockBucket(), last.getUserId(), last.getRequestKey(),
                last.getOrderId(), 1L, last.getAllocationSlot(), 1, "CANCELLED"));
        assertFalse(store.completeBatch(73L, messages));
        assertEquals("NOOP", store.complete(73L, last.getUserId(), last.getRequestKey(), last.getOrderId(),
                1L, last.getAllocationSlot(), 1));
        assertEquals(KafkaDurableReservationStore.ReservationState.RELEASED, store.findReservation(73L, last.getOrderId()).state());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 8})
    void servingNodeReservationReadsTheLiveIdentityAndStopsBeforeMutationOnMismatch(int lanes) {
        var store = new KafkaDurableReservationStore(luaExecutor, redisTemplate, new ObjectMapper().findAndRegisterModules());
        String server = store.currentServerRunId();
        var ttl = Duration.ofMinutes(5);
        var message = new SeckillOrderMessage();
        message.setActivityId(75L);
        message.setOrderId("verified");
        message.setUserId(77L);
        message.setRequestKey("first");
        store.publish(75L, 16, 1L, ttl, true, server, lanes);
        var first = store.reserveOnServingNode(message, "first", ttl, 0, lanes);
        assertEquals(KafkaDurableReservationStore.ReserveOutcome.RESERVED, first.outcome());
        assertEquals(1L, first.seq());
        var same = store.reserveOnServingNode(message, "first", ttl, 1, lanes);
        assertEquals(KafkaDurableReservationStore.ReserveOutcome.REPLAY, same.outcome());
        assertEquals(first.orderId(), same.orderId());
        assertEquals(first.slot(), same.slot());
        redisTemplate.opsForHash().put(RedisKey.seckillKafkaDurableMeta(75L), "runId", "stale");
        message.setUserId(78L);
        message.setOrderId("blocked");
        message.setRequestKey("next");
        assertEquals(KafkaDurableReservationStore.ReserveOutcome.FENCE_MISMATCH,
                store.reserveOnServingNode(message, "next", ttl, 1, lanes).outcome());
        assertEquals("K:PAUSED:1", redisTemplate.opsForValue().get(RedisKey.seckillStatus(75L)));
        assertEquals("1", redisTemplate.opsForValue().get(RedisKey.seckillKafkaDurableSeq(75L)));
        assertNull(store.findReservation(75L, "blocked"));
        assertFalse(redisTemplate.hasKey(RedisKey.seckillKafkaDurableRequest(75L, 78L, "next")));
        assertEquals(first.orderId(), store.findReservation(75L, "verified").orderId());
    }

    @Test
    void incompatibleLaneConfigurationCannotReserveOrReclaimIntoAnotherQueue() {
        var store = new KafkaDurableReservationStore(luaExecutor, redisTemplate, new ObjectMapper().findAndRegisterModules());
        String server = store.currentServerRunId();
        var ttl = Duration.ofMinutes(5);
        store.publish(74L, 16, 1L, ttl, false, server, 8);
        assertFalse(store.activate(74L, ttl, server, 1));
        assertTrue(store.activate(74L, ttl, server, 8));
        assertTrue(store.activate(74L, ttl, server, 8));
        var message = new SeckillOrderMessage();
        message.setActivityId(74L);
        message.setOrderId("lane-five");
        message.setUserId(77L);
        message.setRequestKey("lane-request");
        assertEquals(KafkaDurableReservationStore.ReserveOutcome.FENCE_MISMATCH,
                store.reserve(message, message.getRequestKey(), ttl, server, 0, 1).outcome());
        var hold = store.reserve(message, message.getRequestKey(), ttl, server, 0, 8);
        assertEquals(KafkaDurableReservationStore.ReserveOutcome.RESERVED, hold.outcome());
        assertEquals(1L, hold.seq());
        assertEquals("MISMATCH", store.release(74, hold.bucket(), 77, message.getRequestKey(), message.getOrderId(),
                hold.epoch(), hold.slot(), hold.version(), "cancel", 1));
        assertEquals(KafkaDurableReservationStore.ReservationState.RESERVED_PENDING,
                store.findReservation(74L, message.getOrderId()).state());
        assertEquals("RELEASED", store.release(74, hold.bucket(), 77, message.getRequestKey(), message.getOrderId(),
                hold.epoch(), hold.slot(), hold.version(), "cancel", 8));
        assertEquals(0L, redisTemplate.opsForList().size(RedisKey.seckillKafkaDurableReclaimedSlots(74L)));
        assertEquals(1L, redisTemplate.opsForList().size(RedisKey.seckillKafkaDurableReclaimedSlots(74L, 5)));
    }

    @Test
    void scansLegacyReservationOwnersWithSpringDataCursor() {
        String key = RedisKey.seckillReservationOwners(72L);
        var owners = Map.of("7301", "2127310979984396288", "7302", "2127311037626716160");
        var hashes = redisTemplate.<String, String>opsForHash();
        hashes.putAll(key, owners);
        var scanned = new HashMap<String, String>();
        try (var cursor = hashes.scan(key, ScanOptions.scanOptions().count(128).build())) {
            cursor.forEachRemaining(entry -> scanned.put(entry.getKey(), entry.getValue()));
        }
        assertEquals(owners, scanned);
    }

    @Test
    void durableProjectionRebuildsFromTheLockedSqlRowWithoutTakingLegacyStock() {
        long activity = 179L;
        String first = RedisKey.seckillStockBucket(activity, 0);
        String second = RedisKey.seckillStockBucket(activity, 1);
        String status = RedisKey.seckillStatus(activity);
        var keys = List.of(first, second, status);
        String projection = "lua/seckill_admission_projection.lua";

        redisTemplate.opsForValue().multiSet(Map.of(first, "0", second, "9", status, "D:4:0"));
        assertEquals(List.of(1L, 0L), luaExecutor.execute(projection, keys, "change", 3, 1, 4, 0, 120));
        assertEquals(List.of("0", "0", "D:4:0"), redisTemplate.opsForValue().multiGet(keys));
        redisTemplate.delete(status);
        assertEquals(List.of(1L, 1L), luaExecutor.execute(projection, keys, "change", 4, 0, 5, 1, 120));
        assertEquals(List.of("1", "0", "D:5:1"), redisTemplate.opsForValue().multiGet(keys));

        redisTemplate.opsForValue().set(status, RedisKey.STATUS_ACTIVE);
        assertEquals(List.of(0L, 0L), luaExecutor.execute(projection, keys, "change", 5, 1, 6, 0, 120));
        assertEquals(List.of("1", "0", RedisKey.STATUS_ACTIVE), redisTemplate.opsForValue().multiGet(keys));
    }

    @Test
    void redisBuyRefusesDurableStockAndCanStillReplayAnExistingLegacyReceipt() {
        long activity = 180L;
        long user = 6001L;
        var values = redisTemplate.opsForValue();
        values.set(RedisKey.seckillStatus(activity), "D:5:1");
        values.set(RedisKey.seckillStockBucket(activity, 0), "1");
        values.set(RedisKey.seckillRequestReceipt(activity, user, "old"), "legacy-order");
        var store = reservations();
        var message = reservation("candidate", activity, user);

        assertEquals(1L, store.reserve(message, "old", Duration.ofMinutes(1))[0]);
        assertEquals(-5L, store.reserve(message, "new", Duration.ofMinutes(1))[0]);
        assertEquals("1", values.get(RedisKey.seckillStockBucket(activity, 0)));
        assertNull(store.findRequestReceipt(activity, user, "new"));
    }

    @Test
    void couponReconciliationRejectsCompletedConcurrentClaimsAndChangesOnlyDriftingUsers() {
        long template = 90;
        List<String> keys = List.of(RedisKey.couponStock(template), RedisKey.couponClaimHash(template),
                RedisKey.couponReconcilePending(template), RedisKey.couponClaimPayloads(template),
                RedisKey.couponClaimRevision(template));
        redisTemplate.opsForValue().set(keys.get(0), "8");
        redisTemplate.opsForHash().putAll(keys.get(1), java.util.Map.of("1", "2", "2", "3", "3", "1"));
        redisTemplate.opsForValue().set(keys.get(4), "claim-2");
        assertEquals(0L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK, keys,
                "8", 8, 60, "claim-1", "1", "1", "3", "0").get(0));
        redisTemplate.opsForHash().put(keys.get(3), "3", "processing");
        assertEquals(0L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK, keys,
                "8", 8, 60, "claim-2", "1", "1", "3", "0").get(0));
        redisTemplate.delete(keys.get(3));
        assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK, keys,
                "8", 8, 60, "claim-2", "1", "1", "3", "0").get(0));
        assertEquals(java.util.Map.of("1", "1", "2", "3"), redisTemplate.opsForHash().entries(keys.get(1)));
    }

    @Test
    void trackedBatchesSkipMissingAndReservedTokensAndFinishOnlyOwnedClaims() {
        var payload = RedisKey.couponClaimPayloads(20L);
        var due = RedisKey.couponClaimsDue(20L);
        long first = 9007199254740993L;
        var tokens = List.of(payload, due, RedisKey.couponClaimToken(20L, first),
                RedisKey.couponClaimToken(20L, first + 1), RedisKey.couponClaimToken(20L, first + 2));
        redisTemplate.opsForHash().put(payload, Long.toString(first), "ok");
        redisTemplate.opsForHash().put(payload, Long.toString(first + 2), "reserved");
        redisTemplate.opsForValue().set(tokens.get(2), "DISPATCHING:" + first);
        redisTemplate.opsForValue().set(tokens.get(4), "RESERVED:" + (first + 2));
        var script = LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE;
        assertEquals(List.of(1L, 0L, 0L), luaExecutor.execute(script, tokens, "claimBatch", 30000, first, first + 1, first + 2));
        assertEquals(List.of(1L, 0L, 0L), luaExecutor.execute(script, tokens, "completeBatch", 300, first, first + 1, first + 2));
        assertEquals(List.of(0L, 0L, 0L), luaExecutor.execute(script, tokens, "claimBatch", 30000, first, first + 1, first + 2));
        assertEquals("CONSUMED:" + first, redisTemplate.opsForValue().get(tokens.get(2)));
        assertEquals("RESERVED:" + (first + 2), redisTemplate.opsForValue().get(tokens.get(4)));
        assertEquals(1L, redisTemplate.opsForHash().size(payload));
    }

    @Test
    void abandonedCouponClaimsReleaseOnlyBeforeConsumerOwnership() {
        long templateId = 44L;
        String stock = RedisKey.couponStock(templateId);
        String claims = RedisKey.couponClaimHash(templateId);
        String status = RedisKey.couponStatus(templateId);
        String payloads = RedisKey.couponClaimPayloads(templateId);
        String due = RedisKey.couponClaimsDue(templateId);
        String revision = RedisKey.couponClaimRevision(templateId);
        redisTemplate.opsForValue().set(stock, "1");
        redisTemplate.opsForValue().set(status, "1");
        for (long id : List.of(9007199254740993L, 9007199254740995L)) {
            String token = RedisKey.couponClaimToken(templateId, id);
            List<String> reserveKeys = List.of(stock, claims, status, token, payloads, due, revision);
            List<String> transitionKeys = List.of(token, payloads, due, stock, claims,
                    RedisKey.couponRollbackGuard(templateId, id));
            assertEquals(0L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM,
                    reserveKeys, "1", 1, id, "snapshot", 0).get(0));
            assertEquals("snapshot", redisTemplate.opsForHash().get(payloads, String.valueOf(id)));
            if (id == 9007199254740993L) {
                assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                        transitionKeys, "recover", id, 1, 0, 60, 60).get(0));
                assertEquals(0L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                        transitionKeys, "claim", id, 1, 0, 60, 60).get(0));
                assertEquals("1", redisTemplate.opsForValue().get(stock));
            } else {
                assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                        transitionKeys, "dispatch", id, 1, 0, 60, 60).get(0));
                assertEquals(3L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                        transitionKeys, "recover", id, 1, 0, 60, 60).get(0));
                assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                        transitionKeys, "claim", id, 1, 0, 60, 60).get(0));
                assertEquals(2L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                        transitionKeys, "release", id, 1, 0, 60, 60).get(0));
                assertEquals(3L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                        transitionKeys, "recover", id, 1, 0, 60, 60).get(0));
                assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                        transitionKeys, "complete", id, 1, 0, 60, 60).get(0));
                assertEquals("0", redisTemplate.opsForValue().get(stock));
                assertEquals("1", redisTemplate.opsForHash().get(claims, "1"));
            }
            assertFalse(Boolean.TRUE.equals(redisTemplate.hasKey(due)));
            assertFalse(Boolean.TRUE.equals(redisTemplate.hasKey(payloads)));
        }
    }

    @Test
    void couponPublishPreservesOutstandingClaimsAndClosesAfterStockLoss() {
        long template = 46L;
        List<String> inventory = List.of(RedisKey.couponStock(template), RedisKey.couponStatus(template),
                RedisKey.couponClaimHash(template), RedisKey.couponClaimPayloads(template),
                RedisKey.couponClaimsDue(template), RedisKey.couponClaimRevision(template));
        assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH,
                inventory, "prepare", 1, 3, 120).get(0));
        List<String> claim = List.of(inventory.get(0), inventory.get(2), inventory.get(1),
                RedisKey.couponClaimToken(template, 123L), inventory.get(3), inventory.get(4), inventory.get(5));
        assertEquals(-1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM,
                claim, 7, 1, 123, "snapshot", 1000).get(0));
        assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH,
                inventory, "activate", 0, 0, 120).get(0));
        assertEquals(0L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM,
                claim, 7, 1, 123, "snapshot", 1000).get(0));
        assertEquals(List.of(1L, 2L), luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH,
                inventory, "prepare", 1, 3, 120));
        assertEquals("1", redisTemplate.opsForHash().get(inventory.get(2), "7"));
        redisTemplate.delete(inventory.get(0));
        assertEquals(-1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH,
                inventory, "prepare", 0, 3, 120).get(0));
        assertNull(redisTemplate.opsForValue().get(inventory.get(0)));
        assertEquals("RECONCILE", redisTemplate.opsForValue().get(inventory.get(1)));
        assertEquals(-1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH,
                inventory, "restore", 0, 2, 120, "123").get(0));
        List<String> transition = List.of(claim.get(3), inventory.get(3), inventory.get(4),
                inventory.get(0), inventory.get(2), RedisKey.couponRollbackGuard(template, 123L));
        assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                transition, "dispatch", 123, 7, 0, 60, 60).get(0));
        assertEquals(3L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                transition, "recover", 123, 7, 0, 60, 60).get(0));
        assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE,
                transition, "complete", 123, 7, 0, 60, 60).get(0));
        assertEquals(-1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH,
                inventory, "restore", 0, 2, 120, "unrelated").get(0));
        assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH,
                inventory, "restore", 0, 2, 120, "123").get(0));
        assertEquals("2", redisTemplate.opsForValue().get(inventory.get(0)));
        assertEquals("0", redisTemplate.opsForValue().get(inventory.get(1)));
    }

    @Test
    void couponScripts_shouldEnforceClaimTokenExpireCompensationAndRollbackMutualExclusion() {
        long tplId = 1001L;
        long userId = 5001L;
        long couponId = 80001L;
        String stockKey = RedisKey.couponStock(tplId);
        String claimHash = RedisKey.couponClaimHash(tplId);
        String statusKey = RedisKey.couponStatus(tplId);
        String tokenKey = RedisKey.couponClaimToken(tplId, couponId);
        String guardKey = RedisKey.couponRollbackGuard(tplId, couponId);

        redisTemplate.opsForValue().set(stockKey, "1", Duration.ofMinutes(10));
        redisTemplate.opsForValue().set(statusKey, RedisKey.STATUS_ACTIVE, Duration.ofMinutes(10));

        long[] claimRes = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_COUPON_CLAIM,
                List.of(stockKey, claimHash, statusKey),
                userId, 1));
        assertEquals(0L, claimRes[0]);
        assertEquals(0L, claimRes[1]);

        long[] limitRes = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_COUPON_CLAIM,
                List.of(stockKey, claimHash, statusKey),
                userId, 1));
        assertEquals(-2L, limitRes[0]);

        redisTemplate.opsForValue().set(tokenKey, String.valueOf(couponId), Duration.ofMinutes(5));
        long[] compWhileTokenPresent = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_COUPON_EXPIRE_COMPENSATE,
                List.of(stockKey, claimHash, tokenKey, guardKey),
                userId, 3600));
        assertEquals(2L, compWhileTokenPresent[0]);

        long[] tokenClaim = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_TOKEN_CLAIM,
                List.of(tokenKey),
                couponId, 300));
        assertEquals(1L, tokenClaim[0]);
        assertEquals("PROCESSING:" + couponId, redisTemplate.opsForValue().get(tokenKey));

        long[] rollbackBlocked = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_COUPON_ROLLBACK,
                List.of(stockKey, claimHash, tokenKey, guardKey),
                userId, couponId, 3600));
        assertEquals(2L, rollbackBlocked[0]);

        long couponId2 = 80002L;
        String tokenKey2 = RedisKey.couponClaimToken(tplId, couponId2);
        String guardKey2 = RedisKey.couponRollbackGuard(tplId, couponId2);
        redisTemplate.opsForValue().set(stockKey, "1", Duration.ofMinutes(10));
        redisTemplate.opsForHash().put(claimHash, "5002", "1");
        redisTemplate.opsForValue().set(tokenKey2, String.valueOf(couponId2), Duration.ofMinutes(5));

        long[] producerRollback = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_COUPON_ROLLBACK,
                List.of(stockKey, claimHash, tokenKey2, guardKey2),
                5002L, couponId2, 3600));
        assertEquals(0L, producerRollback[0]);
        assertEquals(2L, producerRollback[1]);
        assertNull(redisTemplate.opsForHash().get(claimHash, "5002"));

        long[] compAfterRollback = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_COUPON_EXPIRE_COMPENSATE,
                List.of(stockKey, claimHash, tokenKey2, guardKey2),
                5002L, 3600));
        assertEquals(1L, compAfterRollback[0]);
        assertEquals(2L, compAfterRollback[1]);
        assertEquals("2", redisTemplate.opsForValue().get(stockKey));

        long couponId3 = 80003L;
        String tokenKey3 = RedisKey.couponClaimToken(tplId, couponId3);
        String guardKey3 = RedisKey.couponRollbackGuard(tplId, couponId3);
        redisTemplate.opsForValue().set(stockKey, "1", Duration.ofMinutes(10));
        redisTemplate.opsForHash().put(claimHash, "5003", "1");

        long[] compExpire = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_COUPON_EXPIRE_COMPENSATE,
                List.of(stockKey, claimHash, tokenKey3, guardKey3),
                5003L, 3600));
        assertEquals(0L, compExpire[0]);
        assertEquals(2L, compExpire[1]);
        assertNull(redisTemplate.opsForHash().get(claimHash, "5003"));

        long[] compRetry = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_COUPON_EXPIRE_COMPENSATE,
                List.of(stockKey, claimHash, tokenKey3, guardKey3),
                5003L, 3600));
        assertEquals(1L, compRetry[0]);
        assertEquals(2L, compRetry[1]);
        assertEquals("2", redisTemplate.opsForValue().get(stockKey));

        var inventory = stockKeys(tplId);
        var script = LuaScriptExecutor.SCRIPT_COUPON_STOCK_INCR_IF_PRESENT;
        assertEquals(List.of(-3L, 0L), luaExecutor.execute(script, List.of(stockKey), 5));
        assertEquals(List.of(1L, 2L), luaExecutor.execute(script, inventory, "bind", 3, 8, 3, 0, 1, 600));
        long[] incrPresent = luaExecutor.parse(luaExecutor.execute(script, inventory, "apply", 3, 8, 8, 0, 1, 600));
        assertEquals(1L, incrPresent[0]);
        assertEquals(7L, incrPresent[1]);
        assertEquals("7", redisTemplate.opsForValue().get(stockKey));

        String absentStockKey = RedisKey.couponStock(9999L);
        long[] incrAbsent = luaExecutor.parse(luaExecutor.execute(script, stockKeys(9999L), "apply", 3, 8, 8, 0, 1, 600));
        assertEquals(-1L, incrAbsent[0]);
        assertNull(redisTemplate.opsForValue().get(absentStockKey));
        assertEquals(RedisKey.STATUS_RECONCILE, redisTemplate.opsForValue().get(RedisKey.couponStatus(9999L)));
    }

    private static List<String> stockKeys(long id) {
        return List.of(RedisKey.couponStock(id), RedisKey.couponStatus(id), RedisKey.couponClaimHash(id),
                RedisKey.couponClaimPayloads(id), RedisKey.couponClaimsDue(id), RedisKey.couponClaimRevision(id),
                RedisKey.couponStockTotal(id));
    }

    @Test
    void repeatedIncreasesKeepConcurrentClaimsAndTheirReleaseExactlyOnce() throws Exception {
        long id = 5161;
        var keys = stockKeys(id);
        var script = LuaScriptExecutor.SCRIPT_COUPON_STOCK_INCR_IF_PRESENT;
        assertEquals(List.of(1L, 40L), luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH, keys, "prepare", 1, 40, 120));
        assertEquals(List.of(1L, 40L), luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH, keys, "activate", 0, 0, 120));
        var start = new CountDownLatch(1);
        var attempts = new ArrayList<Future<Long>>();
        var pool = Executors.newFixedThreadPool(4);
        try {
            for (long i = 1; i <= 16; i++) {
                long buyer = i;
                long coupon = buyer + 1000;
                attempts.add(pool.submit(() -> {
                    start.await();
                    var claim = List.of(keys.get(0), keys.get(2), keys.get(1), RedisKey.couponClaimToken(id, coupon),
                            keys.get(3), keys.get(4), keys.get(5));
                    return luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM, claim, buyer, 1, coupon, "snapshot", 1000).get(0);
                }));
                attempts.add(pool.submit(() -> {
                    start.await();
                    return luaExecutor.execute(script, keys, "apply", 40, 45, 45, 0, 1, 120).get(0);
                }));
            }
            start.countDown();
            for (int i = 0; i < attempts.size(); i++) {
                assertEquals(i % 2 == 0 ? 0L : 1L, attempts.get(i).get(10, TimeUnit.SECONDS));
            }
        } finally {
            start.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
        assertEquals("29", redisTemplate.opsForValue().get(keys.get(0)));
        assertEquals("45", redisTemplate.opsForValue().get(keys.get(6)));
        assertEquals(16L, redisTemplate.opsForHash().size(keys.get(2)));
        assertEquals(16L, redisTemplate.opsForHash().size(keys.get(3)));
        assertTrue(redisTemplate.getExpire(keys.get(0)) > 0);
        assertTrue(redisTemplate.getExpire(keys.get(6)) > 0);
        var release = List.of(RedisKey.couponClaimToken(id, 1001L), keys.get(3), keys.get(4), keys.get(0), keys.get(2),
                RedisKey.couponRollbackGuard(id, 1001L));
        assertEquals(1L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE, release, "release", 1001, 1, 1, 60, 60).get(0));
        assertEquals(0L, luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE, release, "release", 1001, 1, 1, 60, 60).get(0));
        assertEquals(List.of(1L, 30L), luaExecutor.execute(script, keys, "apply", 40, 45, 45, 0, 1, 120));
    }

    @Test
    void preheatReorderingReconciliationAndLostMarkersNeverAddTwice() {
        var keys = stockKeys(5162L);
        var values = redisTemplate.opsForValue();
        var increase = LuaScriptExecutor.SCRIPT_COUPON_STOCK_INCR_IF_PRESENT;
        var publish = LuaScriptExecutor.SCRIPT_COUPON_PUBLISH;
        assertEquals(List.of(1L, 0L), luaExecutor.execute(increase, keys, "apply", 1, 3, 3, 0, 0, 120));
        assertNull(values.get(keys.get(0)));
        assertEquals(List.of(1L, 3L), luaExecutor.execute(publish, keys, "prepare", 1, 3, 120));
        assertEquals(List.of(-2L, 3L), luaExecutor.execute(increase, keys, "apply", 5, 13, 13, 0, 0, 120));
        assertEquals(List.of(1L, 5L), luaExecutor.execute(increase, keys, "apply", 3, 5, 13, 0, 0, 120));
        assertEquals(List.of(1L, 5L), luaExecutor.execute(publish, keys, "prepare", 1, 13, 120));
        assertEquals("5", values.get(keys.get(6)));
        assertEquals(List.of(1L, 13L), luaExecutor.execute(increase, keys, "apply", 5, 13, 13, 0, 0, 120));
        assertEquals(List.of(1L, 13L), luaExecutor.execute(increase, keys, "apply", 3, 5, 13, 0, 0, 120));
        assertEquals("0", values.get(keys.get(1)));
        assertEquals(List.of(1L, 13L), luaExecutor.execute(publish, keys, "activate", 0, 0, 120));
        var correct = List.of(keys.get(0), keys.get(2), RedisKey.couponReconcilePending(5162L), keys.get(3), keys.get(5), keys.get(6));
        assertEquals(List.of(0L, 0L), luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK,
                correct, 13, 5, 120, "__MISSING__", 5, 5));
        assertEquals(List.of(1L, 15L), luaExecutor.execute(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK,
                correct, 13, 15, 120, "__MISSING__", 15, 13));
        assertEquals(List.of(1L, 15L), luaExecutor.execute(increase, keys, "apply", 13, 15, 15, 0, 1, 120));
        redisTemplate.delete(keys.get(6));
        assertEquals(List.of(-1L, 0L), luaExecutor.execute(increase, keys, "apply", 13, 15, 15, 0, 1, 120));
        assertEquals("15", values.get(keys.get(0)));
        assertEquals("RECONCILE", values.get(keys.get(1)));
        assertEquals(List.of(-1L, 0L), luaExecutor.execute(publish, keys, "restore", 0, 15, 120, "__MISSING__"));
        assertEquals(List.of(1L, 15L), luaExecutor.execute(publish, keys, "restore", 0, 15, 120, "__MISSING__", 15));
        assertEquals(List.of(1L, 15L), luaExecutor.execute(increase, keys, "apply", 13, 15, 15, 0, 1, 120));
        assertEquals("15", values.get(keys.get(6)));
    }

    @Test
    void invalidOrUnexplainedStockCannotBeRecreatedByAnIncrement() {
        var keys = stockKeys(5163L);
        var values = redisTemplate.opsForValue();
        var increase = LuaScriptExecutor.SCRIPT_COUPON_STOCK_INCR_IF_PRESENT;
        for (var corrupt : List.of("-1", "1.5", "3e0", "2147483648", "7")) {
            values.multiSet(Map.of(keys.get(0), corrupt, keys.get(1), "1", keys.get(6), "10"));
            assertEquals(List.of(-1L, 0L), luaExecutor.execute(increase, keys, "apply", 10, 12, 12, 4, 1, 120));
            assertEquals(corrupt, values.get(keys.get(0)));
            assertEquals("RECONCILE", values.get(keys.get(1)));
        }
        values.multiSet(Map.of(keys.get(0), "5", keys.get(1), "1", keys.get(6), "10"));
        assertEquals(List.of(-1L, 0L), luaExecutor.execute(increase, keys, "verify", 12, 13, 13, 4, 1, 120));
        assertEquals("5", values.get(keys.get(0)));
        redisTemplate.delete(keys);
        assertEquals(List.of(-1L, 0L), luaExecutor.execute(increase, keys, "apply", 12, 13, 13, 4, 1, 120));
        assertNull(values.get(keys.get(0)));
        assertNull(values.get(keys.get(6)));
        assertEquals("RECONCILE", values.get(keys.get(1)));
    }

    @Test
    void invalidRedisStateDoesNotPublishAReceiptOrPoisonHealthyReturns() {
        long activity = 53;
        var keys = new ArrayList<String>();
        var args = new ArrayList<String>();
        var owners = RedisKey.seckillReservationOwners(activity);
        for (int i = 0; i < 6; i++) {
            String user = Integer.toString(i + 1);
            String order = "return-" + user;
            var stock = RedisKey.seckillStockBucket(activity, i);
            redisTemplate.opsForValue().set(stock, i == 1 ? "1.5" : "0");
            redisTemplate.opsForHash().put(owners, user, order);
            keys.addAll(List.of(stock, RedisKey.seckillUsers(activity), RedisKey.seckillOrderRollbackGuard(activity, order),
                    RedisKey.seckillOrderToken(activity, order), owners, RedisKey.seckillReservationsDue(activity),
                    RedisKey.seckillReservation(activity, order), RedisKey.seckillStatus(activity)));
            args.addAll(List.of(user, order, "60", "open"));
        }
        redisTemplate.opsForHash().put(keys.get(19), "wrong", "type");
        redisTemplate.opsForValue().set(keys.get(26), "pending");
        redisTemplate.opsForHash().put(keys.get(34), "wrong", "type");
        assertEquals(List.of(0L, -1L, -1L, -1L, -1L, 0L),
                luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK, keys, args.toArray()));
        assertEquals(List.of(1L, -1L, -1L, -1L, -1L, 1L),
                luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK, keys, args.toArray()));
        assertNull(redisTemplate.opsForValue().get(keys.get(10)));
        assertNull(redisTemplate.opsForValue().get(keys.get(18)));
        assertEquals(4L, redisTemplate.opsForHash().size(owners));
        redisTemplate.opsForValue().set(keys.get(8), "0");
        redisTemplate.delete(List.of(keys.get(19), keys.get(26), keys.get(34)));
        assertEquals(List.of(1L, 0L, 0L, 0L, 0L, 1L),
                luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK, keys, args.toArray()));
        assertEquals(0L, redisTemplate.opsForHash().size(owners));
        for (int i = 0; i < 6; i++) {
            assertEquals("1", redisTemplate.opsForValue().get(keys.get(i * 8)));
        }
    }

    @Test
    void cancellationBatchProtectsRebuysAndCanReplayAfterALostResponse() {
        var keys = new ArrayList<String>();
        var args = new ArrayList<String>();
        var owners = RedisKey.seckillReservationOwners(42L);
        for (int i = 0; i < 4; i++) {
            var order = "900719925474099" + i;
            var user = String.valueOf(40 + i);
            var stock = RedisKey.seckillStockBucket(42L, i);
            if (i != 2) {
                redisTemplate.opsForValue().set(stock, "0");
            }
            redisTemplate.opsForHash().put(owners, user, i == 1 ? "rebuy" : order);
            keys.addAll(List.of(stock, RedisKey.seckillUsers(42L), RedisKey.seckillOrderRollbackGuard(42L, order),
                    RedisKey.seckillOrderToken(42L, order), owners, RedisKey.seckillReservationsDue(42L),
                    RedisKey.seckillReservation(42L, order), RedisKey.seckillStatus(42L)));
            args.addAll(List.of(user, order, "60", i == 3 ? "closed" : "open"));
        }
        assertEquals(List.of(0L, 1L, -1L, 2L),
                luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK, keys, args.toArray()));
        assertEquals(List.of(1L, 1L, -1L, 2L),
                luaExecutor.execute(LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK, keys, args.toArray()));
        assertEquals("rebuy", redisTemplate.opsForHash().get(owners, "41"));
        assertEquals("9007199254740992", redisTemplate.opsForHash().get(owners, "42"));
        assertEquals("1", redisTemplate.opsForValue().get(keys.get(0)));
        assertEquals("0", redisTemplate.opsForValue().get(keys.get(8)));
        assertEquals("1", redisTemplate.opsForValue().get(keys.get(24)));
    }

    @Test
    void seckillScripts_shouldEnforceBucketsGuardsAndSoldStateMachine() {
        long actId = 2001L;
        long userId = 6001L;
        int bucket = 0;
        String usersKey = RedisKey.seckillUsers(actId);
        String ownersKey = RedisKey.seckillReservationOwners(actId);
        redisTemplate.opsForValue().set(RedisKey.seckillStockBucket(actId, bucket), "0", Duration.ofMinutes(10));
        redisTemplate.opsForSet().add(usersKey, String.valueOf(userId));

        String ord1 = "ORD-IT-1";
        String token1 = RedisKey.seckillOrderToken(actId, ord1);
        String guard1 = RedisKey.seckillOrderRollbackGuard(actId, ord1);
        redisTemplate.opsForValue().set(token1, ord1, Duration.ofMinutes(5));

        long[] rollback1 = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_ROLLBACK,
                List.of(RedisKey.seckillStockBucket(actId, bucket), usersKey, token1, guard1),
                userId, ord1, 3600));
        assertEquals(0L, rollback1[0]);
        assertEquals(1L, rollback1[1]);

        long[] expireAfterRollback = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_EXPIRE_COMPENSATE,
                List.of(RedisKey.seckillStockBucket(actId, bucket), usersKey, token1, guard1, ownersKey),
                userId, 3600));
        assertEquals(1L, expireAfterRollback[0]);
        assertEquals("1", redisTemplate.opsForValue().get(RedisKey.seckillStockBucket(actId, bucket)));

        long userId2 = 6002L;
        redisTemplate.opsForValue().decrement(RedisKey.seckillStockBucket(actId, bucket));
        redisTemplate.opsForSet().add(usersKey, String.valueOf(userId2));
        String ord2 = "ORD-IT-2";
        String token2 = RedisKey.seckillOrderToken(actId, ord2);
        redisTemplate.opsForValue().set(token2, ord2, Duration.ofMinutes(5));
        long[] cancelRollback = cancelReservation(actId, userId2, ord2, bucket);
        assertEquals(0L, cancelRollback[0]);
        assertEquals(1L, cancelRollback[1]);
        assertNull(redisTemplate.opsForValue().get(token2));

        long[] cancelRetry = cancelReservation(actId, userId2, ord2, bucket);
        assertEquals(1L, cancelRetry[0]);
        assertEquals(1L, cancelRetry[1]);

        String stateNormal = RedisKey.seckillSoldState(actId, "ORD-NORM");
        assertEquals(1L, luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_SOLD_STATE, List.of(stateNormal), "SOLD", 3600))[0]);
        assertEquals(0L, luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_SOLD_STATE, List.of(stateNormal), "SOLD", 3600))[0]);
        assertEquals(-1L, luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_SOLD_STATE, List.of(stateNormal), "CANCEL", 3600))[0]);
        assertEquals(0L, luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_SOLD_STATE, List.of(stateNormal), "CANCEL", 3600))[0]);

        String stateOutOfOrder = RedisKey.seckillSoldState(actId, "ORD-OOO");
        assertEquals(0L, luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_SOLD_STATE, List.of(stateOutOfOrder), "CANCEL", 3600))[0]);
        assertEquals(0L, luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_SOLD_STATE, List.of(stateOutOfOrder), "SOLD", 3600))[0]);
    }

    @Test
    void concurrentClientRetriesShareOneReceiptAndKeepItAfterReleaseAndRebuy() throws Exception {
        long activity = 2206L;
        long user = 9007199254740993L;
        Duration retention = Duration.ofDays(8);
        String stock = initializeSeckill(activity);
        var store = reservations();
        var start = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        String first = "9007199254740993";
        String second = "9007199254740995";
        try {
            var left = pool.submit(() -> {
                start.await();
                return store.reserve(reservation(first, activity, user), "retry", retention)[0];
            });
            var right = pool.submit(() -> {
                start.await();
                return store.reserve(reservation(second, activity, user), "retry", retention)[0];
            });
            start.countDown();
            long leftCode = left.get(10, TimeUnit.SECONDS);
            assertEquals(leftCode == 0 ? 1L : 0L, right.get(10, TimeUnit.SECONDS).longValue());
            String receipt = store.findRequestReceipt(activity, user, "retry");
            assertEquals(leftCode == 0 ? first : second, receipt);
            assertEquals("0", redisTemplate.opsForValue().get(stock));
            assertNull(store.findRequestReceipt(activity, user + 1, "retry"));
            assertNull(store.findRequestReceipt(activity + 1, user, "retry"));
            assertTrue(redisTemplate.getExpire(RedisKey.seckillRequestReceipt(activity, user, "retry")) > Duration.ofDays(7).toSeconds());

            assertFalse(store.confirmClaimOrRelease(activity, receipt));
            store.recover(activity, receipt, archived -> assertEquals(receipt, archived.orderId()));
            assertEquals(0L, store.reserve(reservation("next", activity, user), "fresh", retention)[0]);
            assertEquals(1L, store.reserve(reservation("discard", activity, user), "retry", retention)[0]);
            assertEquals(receipt, store.findRequestReceipt(activity, user, "retry"));
            assertEquals("next", store.findRequestReceipt(activity, user, "fresh"));
            assertEquals("0", redisTemplate.opsForValue().get(stock));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void seckillReservation_shouldReleaseUnpublishedOrderAndRejectLateMessageAfterRebuy() {
        long activityId = 2201L;
        long userId = 9007199254740993L;
        String stockKey = initializeSeckill(activityId);
        String dueKey = RedisKey.seckillReservationsDue(activityId);
        SeckillReservationStore store = reservations();
        SeckillOrderMessage first = reservation("ORD-NO-PUBLISH", activityId, userId);
        SeckillOrderMessage second = reservation("ORD-REBUY", activityId, userId);

        assertEquals(0L, store.reserve(first)[0]);
        assertEquals("0", redisTemplate.opsForValue().get(stockKey));
        assertEquals("PENDING", redisTemplate.opsForHash().get(
                RedisKey.seckillReservation(activityId, first.getOrderId()), "state"));
        assertEquals(-2L, store.reserve(second)[0]);
        redisTemplate.opsForZSet().add(dueKey, first.getOrderId(), 1);
        assertEquals(Set.of(first.getOrderId()), store.dueOrderIds(activityId, 100));
        assertFalse(store.claim(first));
        var archived = new ArrayList<SeckillReservationStore.ReleasedReservation>();
        assertTrue(store.recover(activityId, first.getOrderId(), archived::add).isEmpty());
        assertEquals(List.of(new SeckillReservationStore.ReleasedReservation(activityId, first.getOrderId(),
                userId, ReleaseReason.RESERVATION_EXPIRED)), archived);
        assertEquals("1", redisTemplate.opsForValue().get(stockKey));
        assertFalse(redisTemplate.hasKey(dueKey));

        assertEquals(0L, store.reserve(second)[0]);
        assertFalse(store.claim(first));
        assertFalse(store.confirmClaimOrRelease(activityId, first.getOrderId()));
        String legacyOrder = "ORD-LEGACY";
        long[] legacyResult = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_EXPIRE_COMPENSATE,
                List.of(stockKey, RedisKey.seckillUsers(activityId),
                        RedisKey.seckillOrderToken(activityId, legacyOrder),
                        RedisKey.seckillOrderRollbackGuard(activityId, legacyOrder),
                        RedisKey.seckillReservationOwners(activityId)),
                userId, 3600));
        assertEquals(2L, legacyResult[0]);
        assertEquals("0", redisTemplate.opsForValue().get(stockKey));
        assertEquals(second.getOrderId(), redisTemplate.opsForHash().get(
                RedisKey.seckillReservationOwners(activityId), String.valueOf(userId)));
    }

    @Test
    void seckillReservation_shouldReplayProcessingWithoutReturningStockAndCleanUpAfterCommit() {
        long activityId = 2202L;
        long userId = 6102L;
        String stockKey = initializeSeckill(activityId);
        String dueKey = RedisKey.seckillReservationsDue(activityId);
        SeckillReservationStore store = reservations();
        SeckillOrderMessage original = reservation("ORD-PROCESSING", activityId, userId);
        assertEquals(0L, store.reserve(original)[0]);
        assertEquals(SeckillReservationStore.Claim.FIRST, store.claimForCreation(original));
        assertTrue(store.confirmClaimOrRelease(activityId, original.getOrderId()));
        redisTemplate.opsForZSet().add(dueKey, original.getOrderId(), 1);

        var archived = new ArrayList<SeckillReservationStore.ReleasedReservation>();
        assertEquals(original, store.recover(activityId, original.getOrderId(), archived::add).orElseThrow());
        assertTrue(store.recover(activityId, original.getOrderId(), archived::add).isEmpty());
        assertTrue(archived.isEmpty());
        assertEquals("0", redisTemplate.opsForValue().get(stockKey));
        assertEquals(SeckillReservationStore.Claim.RESUMED, store.claimForCreation(original));
        store.complete(activityId, original.getOrderId());
        assertTrue(store.confirmClaimOrRelease(activityId, original.getOrderId()));
        assertFalse(store.claim(original));
        assertFalse(redisTemplate.hasKey(dueKey));

        assertEquals(0L, cancelReservation(activityId, userId, original.getOrderId(), 0)[0]);
        SeckillOrderMessage next = reservation("ORD-AFTER-CANCEL", activityId, userId);
        assertEquals(0L, store.reserve(next)[0]);
        redisTemplate.delete(RedisKey.seckillOrderRollbackGuard(activityId, original.getOrderId()));
        assertEquals(1L, cancelReservation(activityId, userId, original.getOrderId(), 0)[0]);
        assertTrue(store.claim(next));
        assertEquals("0", redisTemplate.opsForValue().get(stockKey));
    }

    @Test
    void batchesClaimAndCompletionWithoutChangingInvalidReservations() {
        long activity = 2209L;
        long user = 9007199254740993L;
        String due = RedisKey.seckillReservationsDue(activity);
        var store = reservations();
        var fresh = reservation("fresh", activity, user);
        var resumed = reservation("resumed", activity, user);
        var expired = reservation("expired", activity, user);
        var missingDeadline = reservation("missing-deadline", activity, user);
        var wrongOwner = reservation("wrong-owner", activity, user + 1);
        var wrongBucket = reservation("wrong-bucket", activity, user);
        wrongBucket.setStockBucket(1);
        var absent = reservation("absent", activity, user);
        var messages = List.of(fresh, resumed, expired, missingDeadline, wrongOwner, wrongBucket, absent);
        var hashes = redisTemplate.<String, String>opsForHash();
        for (var message : messages.subList(0, 6)) {
            String key = RedisKey.seckillReservation(activity, message.getOrderId());
            hashes.putAll(key, Map.of("state", "PENDING", "user", String.valueOf(user), "bucket", "0", "message", "payload"));
            redisTemplate.opsForZSet().add(due, message.getOrderId(), System.currentTimeMillis() + 60_000);
        }
        assertEquals(SeckillReservationStore.Claim.FIRST, store.claimForCreation(resumed));
        redisTemplate.opsForZSet().add(due, expired.getOrderId(), 1);
        redisTemplate.opsForZSet().remove(due, missingDeadline.getOrderId());
        double resumedDeadline = redisTemplate.opsForZSet().score(due, resumed.getOrderId());
        assertEquals(List.of(SeckillReservationStore.Claim.FIRST, SeckillReservationStore.Claim.RESUMED,
                SeckillReservationStore.Claim.REJECTED, SeckillReservationStore.Claim.REJECTED,
                SeckillReservationStore.Claim.REJECTED, SeckillReservationStore.Claim.REJECTED,
                SeckillReservationStore.Claim.REJECTED), store.claimBatchForCreation(activity, messages));
        assertEquals(resumedDeadline, redisTemplate.opsForZSet().score(due, resumed.getOrderId()));

        store.completeBatch(activity, messages.stream().map(SeckillOrderMessage::getOrderId).toList());
        for (var message : List.of(fresh, resumed)) {
            String key = RedisKey.seckillReservation(activity, message.getOrderId());
            assertEquals(Map.of("state", "COMMITTED"), hashes.entries(key));
            assertNull(redisTemplate.opsForZSet().score(due, message.getOrderId()));
            assertTrue(redisTemplate.getExpire(key) > 0);
        }
        assertEquals(Set.of("expired", "wrong-owner", "wrong-bucket"), redisTemplate.opsForZSet().range(due, 0, -1));
        for (var message : messages.subList(2, 6)) {
            assertEquals("PENDING", hashes.get(RedisKey.seckillReservation(activity, message.getOrderId()), "state"));
        }
        assertFalse(redisTemplate.hasKey(RedisKey.seckillReservation(activity, absent.getOrderId())));
        assertEquals(List.of(SeckillReservationStore.Claim.REJECTED), store.claimBatchForCreation(activity, List.of(fresh)));
    }

    private long[] cancelReservation(long activityId, long userId, String orderId, int bucket) {
        return cancelReservation(activityId, userId, orderId, bucket, "open");
    }

    private long[] cancelReservation(long activityId, long userId, String orderId, int bucket, String activityState) {
        return luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_SECKILL_CANCEL_ROLLBACK,
                List.of(RedisKey.seckillStockBucket(activityId, bucket),
                        RedisKey.seckillUsers(activityId),
                        RedisKey.seckillOrderRollbackGuard(activityId, orderId),
                        RedisKey.seckillOrderToken(activityId, orderId),
                        RedisKey.seckillReservationOwners(activityId),
                        RedisKey.seckillReservationsDue(activityId),
                        RedisKey.seckillReservation(activityId, orderId),
                        RedisKey.seckillStatus(activityId)),
                userId, orderId, 3600, activityState));
    }

    @Test
    void shardedExpiryClosesAdmissionBeforeTakingAStableQuotaSnapshot() {
        long id = 2282L;
        long user = 6102L;
        List<String> keys = new ArrayList<>();
        for (int bucket = 0; bucket < RedisKey.SECKILL_STOCK_BUCKETS; bucket++) {
            keys.add(RedisKey.seckillStockBucket(id, bucket));
        }
        keys.addAll(List.of(RedisKey.seckillStatus(id), RedisKey.seckillStock(id), RedisKey.seckillUsers(id),
                RedisKey.seckillReservationOwners(id), RedisKey.seckillReservationsDue(id)));
        String publish = LuaScriptExecutor.SCRIPT_SECKILL_PUBLISH;
        assertEquals(1L, luaExecutor.execute(publish, keys, "prepare", 1, 3, 3600).get(0));
        assertEquals(1L, luaExecutor.execute(publish, keys, "preheated", 0, 3, 3600).get(0));
        assertEquals(1L, luaExecutor.execute(publish, keys, "activate", 0, 3, 3600).get(0));
        var store = reservations();
        var order = reservation("ORD-BEFORE-CLOSE", id, user);
        long[] reserved = store.reserve(order);
        assertEquals(0L, reserved[0]);
        order.setStockBucket((int) reserved[1]);

        assertEquals(List.of(0L, 0L), luaExecutor.execute(publish, keys, "close", 0, 3, 3600));
        assertEquals(RedisKey.STATUS_CLOSING, redisTemplate.opsForValue().get(RedisKey.seckillStatus(id)));
        assertEquals(-1L, store.reserve(reservation("ORD-AFTER-CLOSE", id, user + 1))[0]);
        assertTrue(store.claim(order));
        store.complete(id, order.getOrderId());
        assertEquals(List.of(1L, 2L), luaExecutor.execute(publish, keys, "close", 0, 3, 3600));

        long[] restored = cancelReservation(id, user, order.getOrderId(), order.getStockBucket(), "closed");
        assertEquals(2L, restored[0]);
        long[] replayed = cancelReservation(id, user, order.getOrderId(), order.getStockBucket(), "closed");
        assertEquals(2L, replayed[0]);
        assertEquals(restored[1], replayed[1]);
        redisTemplate.delete(keys.get(0));
        assertEquals(List.of(-1L, 0L), luaExecutor.execute(publish, keys, "close", 0, 3, 3600));
    }

    @Test
    void legacyCancellationPreservesEvidenceWhenABucketIsMissingOrSqlOwnsTheActivity() {
        long id = 2281L;
        long user = 6101L;
        String stock = initializeSeckill(id);
        var store = reservations();
        var order = reservation("ORD-CUTOVER", id, user);
        assertEquals(0L, store.reserve(order)[0]);
        redisTemplate.delete(stock);
        assertEquals(-1L, cancelReservation(id, user, order.getOrderId(), 0)[0]);
        assertEquals(order.getOrderId(), redisTemplate.opsForHash().get(RedisKey.seckillReservationOwners(id), Long.toString(user)));
        redisTemplate.opsForValue().set(stock, "0");
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(id), "D:0:0");
        assertEquals(-1L, cancelReservation(id, user, order.getOrderId(), 0)[0]);
        assertEquals("0", redisTemplate.opsForValue().get(stock));
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(id), "MIGRATING");
        assertEquals(0L, cancelReservation(id, user, order.getOrderId(), 0)[0]);
        assertEquals(1L, cancelReservation(id, user, order.getOrderId(), 0)[0]);
        assertEquals("1", redisTemplate.opsForValue().get(stock));
    }

    @Test
    void republishingCannotRefillAnActiveBucketOrReopenAnIncompleteInventory() {
        long id = 2205L;
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < RedisKey.SECKILL_STOCK_BUCKETS; i++) {
            keys.add(RedisKey.seckillStockBucket(id, i));
        }
        keys.addAll(List.of(RedisKey.seckillStatus(id), RedisKey.seckillStock(id), RedisKey.seckillUsers(id),
                RedisKey.seckillReservationOwners(id), RedisKey.seckillReservationsDue(id)));
        String script = LuaScriptExecutor.SCRIPT_SECKILL_PUBLISH;
        assertEquals(1L, luaExecutor.execute(script, keys, "prepare", 1, 1, 3600).get(0));
        assertEquals("0", redisTemplate.opsForValue().get(RedisKey.seckillStatus(id)));
        assertEquals(1L, luaExecutor.execute(script, keys, "activate", 0, 0, 3600).get(0));
        assertEquals(0L, reservations().reserve(reservation("LAST", id, 17L))[0]);
        assertEquals(1L, luaExecutor.execute(script, keys, "prepare", 0, 1, 3600).get(0));
        assertEquals("0", redisTemplate.opsForValue().get(keys.get(0)));
        redisTemplate.delete(keys.get(10));
        assertEquals(-1L, luaExecutor.execute(script, keys, "prepare", 0, 1, 3600).get(0));
        assertEquals("RECONCILE", redisTemplate.opsForValue().get(RedisKey.seckillStatus(id)));
        assertEquals(-1L, luaExecutor.execute(script, keys, "activate", 0, 0, 3600).get(0));
        assertEquals(-4L, reservations().reserve(reservation("ANOTHER", id, 18L))[0]);
    }

    private String initializeSeckill(long activityId) {
        String stockKey = RedisKey.seckillStockBucket(activityId, 0);
        redisTemplate.opsForValue().set(stockKey, "1", Duration.ofMinutes(10));
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(activityId), RedisKey.STATUS_ACTIVE, Duration.ofMinutes(10));
        return stockKey;
    }

    @Test
    void concurrentRecoveryWorkersAtomicallyLeaseDisjointHeadPagesWithoutReopeningPendingOrders() throws Exception {
        long activity = 10901;
        String dueKey = RedisKey.seckillReservationsDue(activity);
        var store = reservations();
        var sibling = reservations();
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(activity), RedisKey.STATUS_ACTIVE);
        redisTemplate.opsForValue().set(RedisKey.seckillStockBucket(activity, 0), "129");
        var messages = new HashMap<String, SeckillOrderMessage>();
        for (int index = 0; index < 128; index++) {
            var item = reservation("lease-" + index, activity, 9900 + index);
            messages.put(item.getOrderId(), item);
            item.setStockBucket(Math.toIntExact(store.reserve(item)[1]));
            assertEquals(0, item.getStockBucket());
            redisTemplate.opsForZSet().add(dueKey, item.getOrderId(), -1);
        }
        var future = reservation("future", activity, 15000);
        assertEquals(0, store.reserve(future)[0]);
        assertFalse(store.dueOrderIds(activity, 129).contains(future.getOrderId()));
        assertEquals(messages.keySet(), store.dueOrderIds(activity, 129));

        var start = new CountDownLatch(1);
        var workers = Executors.newFixedThreadPool(2);
        try {
            var first = workers.submit(() -> {
                assertTrue(start.await(3, TimeUnit.SECONDS));
                return store.claimDueBatch(activity, 64);
            });
            var second = workers.submit(() -> {
                assertTrue(start.await(3, TimeUnit.SECONDS));
                return sibling.claimDueBatch(activity, 64);
            });
            start.countDown();
            var firstBatch = first.get(5, TimeUnit.SECONDS);
            var secondBatch = second.get(5, TimeUnit.SECONDS);
            assertEquals(64, firstBatch.orderIds().size());
            assertEquals(64, secondBatch.orderIds().size());
            var claimed = new HashSet<>(firstBatch.orderIds());
            claimed.addAll(secondBatch.orderIds());
            assertEquals(messages.keySet(), claimed);
            assertTrue(store.dueOrderIds(activity, 129).isEmpty());
            var claimedMessage = messages.get(firstBatch.orderIds().get(0));
            assertFalse(store.claim(claimedMessage));
            assertEquals(List.of(SeckillReservationStore.Claim.REJECTED), store.claimBatchForCreation(activity, List.of(claimedMessage)));
            assertEquals(64, store.resolveBatch(firstBatch).released().size());
            assertEquals(64, sibling.resolveBatch(secondBatch).released().size());
            assertTrue(store.resolveBatch(firstBatch).released().isEmpty());
            assertEquals("128", redisTemplate.opsForValue().get(RedisKey.seckillStockBucket(activity, 0)));
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void poisonsAreQuarantinedWithoutRestoringStockAndHealthySiblingsStillRecover() {
        long activity = 10902;
        var store = reservations();
        String due = RedisKey.seckillReservationsDue(activity);
        var hash = redisTemplate.<String, String>opsForHash();
        var expected = Map.of("nil-bucket", "INVALID_BUCKET", "negative-bucket", "INVALID_BUCKET",
                "oversize-bucket", "INVALID_BUCKET", "fraction-bucket", "INVALID_BUCKET",
                "no-user", "INVALID_USER", "no-message", "MISSING_MESSAGE", "empty-message", "MISSING_MESSAGE",
                "bad-json", "INVALID_MESSAGE", "exhausted", "ATTEMPTS_EXHAUSTED", "archive-exhausted", "ATTEMPTS_EXHAUSTED");
        redisTemplate.opsForValue().set(RedisKey.seckillStockBucket(activity, 0), "10");
        redisTemplate.opsForValue().set(RedisKey.seckillStockBucket(activity, 15), "20");
        for (String id : expected.keySet()) {
            String key = RedisKey.seckillReservation(activity, id);
            hash.putAll(key, Map.of("state", "PROCESSING", "user", "9007199254740993", "bucket", "0", "message", "{"));
            redisTemplate.opsForZSet().add(due, id, -1);
        }
        hash.delete(RedisKey.seckillReservation(activity, "nil-bucket"), "bucket");
        hash.put(RedisKey.seckillReservation(activity, "negative-bucket"), "bucket", "-1");
        hash.put(RedisKey.seckillReservation(activity, "oversize-bucket"), "bucket", "16");
        hash.put(RedisKey.seckillReservation(activity, "fraction-bucket"), "bucket", "0.5");
        hash.delete(RedisKey.seckillReservation(activity, "no-user"), "user");
        hash.delete(RedisKey.seckillReservation(activity, "no-message"), "message");
        hash.put(RedisKey.seckillReservation(activity, "empty-message"), "message", "");
        hash.put(RedisKey.seckillReservation(activity, "exhausted"), "attempts", "5");
        hash.putAll(RedisKey.seckillReservation(activity, "archive-exhausted"),
                Map.of("state", "RESERVATION_EXPIRED", "attempts", "5"));

        redisTemplate.opsForValue().set(RedisKey.seckillStatus(activity), RedisKey.STATUS_ACTIVE);
        var healthy = reservation("healthy", activity, 12345);
        assertEquals(0L, store.reserve(healthy)[0]);
        redisTemplate.opsForZSet().add(due, healthy.getOrderId(), -1);

        var result = store.resolveBatch(store.claimDueBatch(activity, 64));

        assertEquals(1, result.released().size());
        assertEquals(healthy.getOrderId(), result.released().get(0).orderId());
        assertEquals(expected.size(), result.quarantined().size());
        assertEquals(expected, hash.entries(RedisKey.seckillReservationsQuarantine(activity)));
        for (String id : expected.keySet()) {
            assertEquals("QUARANTINED", hash.get(RedisKey.seckillReservation(activity, id), "state"));
            assertNull(redisTemplate.opsForZSet().score(due, id));
        }
        assertTrue(store.claimDueBatch(activity, 64).orderIds().isEmpty());
        assertEquals("10", redisTemplate.opsForValue().get(RedisKey.seckillStockBucket(activity, 0)));
        assertEquals("20", redisTemplate.opsForValue().get(RedisKey.seckillStockBucket(activity, 15)));
    }

    @Test
    void staleLeaseCannotResolveAnOrderReclaimedByAnotherWorker() throws InterruptedException {
        long activity = 10903;
        var store = reservations();
        String due = RedisKey.seckillReservationsDue(activity);
        String leases = RedisKey.seckillReservationRecoveryLeases(activity);
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(activity), RedisKey.STATUS_ACTIVE);
        redisTemplate.opsForValue().set(RedisKey.seckillStockBucket(activity, 0), "1");
        var item = reservation("stale-lease", activity, 9001);
        assertEquals(0, store.reserve(item)[0]);
        redisTemplate.opsForZSet().add(due, item.getOrderId(), -1);
        var old = store.claimDueBatch(activity, 1);
        Thread.sleep(20);
        redisTemplate.opsForZSet().add(due, item.getOrderId(), -1);
        redisTemplate.opsForZSet().add(leases, item.getOrderId(), -1);
        var next = store.claimDueBatch(activity, 1);
        assertTrue(next.deadlineMillis() > old.deadlineMillis());
        assertTrue(store.resolveBatch(old).released().isEmpty());
        assertEquals(1, store.resolveBatch(next).released().size());
        assertEquals("1", redisTemplate.opsForValue().get(RedisKey.seckillStockBucket(activity, 0)));
    }

    private SeckillReservationStore reservations() {
        return new SeckillReservationStore(luaExecutor, redisTemplate, new ObjectMapper().findAndRegisterModules());
    }

    private SeckillOrderMessage reservation(String orderId, long activityId, long userId) {
        SeckillOrderMessage message = new SeckillOrderMessage();
        message.setOrderId(orderId);
        message.setActivityId(activityId);
        message.setUserId(userId);
        message.setStockBucket(0);
        message.setProductCode("SKU-RESERVE");
        message.setSeckillPrice(new BigDecimal("19.90"));
        message.setCreateTime(LocalDateTime.of(2026, 11, 25, 8, 0));
        message.setQuantity(1);
        message.setReservationTracked(true);
        return message;
    }
}
