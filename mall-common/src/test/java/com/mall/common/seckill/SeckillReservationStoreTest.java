package com.mall.common.seckill;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.SeckillReservationStore.RequestIdentity;
import com.mall.common.util.LuaScriptExecutor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.ZSetOperations;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.calls;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class SeckillReservationStoreTest {

    private static final long ACTIVITY = 2101L;
    private static final long USER_ID = 6001L;
    private static final String ORDER = "ORD-RESERVATION";
    private static final long RETRY_MS = Duration.ofSeconds(30).toMillis();
    private static final String DUE_KEY = RedisKey.seckillReservationsDue(ACTIVITY);
    private static final String RECORD_KEY = RedisKey.seckillReservation(ACTIVITY, ORDER);
    private static final String LEASE_KEY = RedisKey.seckillReservationRecoveryLeases(ACTIVITY);
    private static final String QUARANTINE_KEY = RedisKey.seckillReservationsQuarantine(ACTIVITY);

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final LuaScriptExecutor lua = mock(LuaScriptExecutor.class);
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final SeckillReservationStore store = new SeckillReservationStore(lua, redis, mapper);
    private final Consumer<SeckillReservationStore.ReleasedReservation> archived = receipt -> {
        throw new AssertionError(receipt);
    };

    @BeforeEach
    void useProductionScriptResultParsing() {
        when(lua.parse(anyList())).thenCallRealMethod();
    }

    @Test
    @SuppressWarnings("unchecked")
    void readsReceiptAndAdmissionStatusTogetherWithSameSlotKeys() {
        ValueOperations<String, String> values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        var keys = List.of(RedisKey.seckillRequestReceipt(ACTIVITY, USER_ID, "key"), RedisKey.seckillStatus(ACTIVITY));
        when(values.multiGet(keys)).thenReturn(Arrays.asList(null, "D:2:1"), Arrays.asList(ORDER, null), null);

        assertEquals(new SeckillReservationStore.RequestReceipt(null, "D:2:1"),
                store.findRequestReceiptWithStatus(ACTIVITY, USER_ID, "key"));
        assertEquals(new SeckillReservationStore.RequestReceipt(ORDER, null),
                store.findRequestReceiptWithStatus(ACTIVITY, USER_ID, "key"));
        assertThrows(IllegalStateException.class, () -> store.findRequestReceiptWithStatus(ACTIVITY, USER_ID, "key"));
    }

    @Test
    void noIdentitiesSkipRedis() {
        assertEquals(Map.of(), store.findRequestReceipts(ACTIVITY, List.of()));
        assertEquals(Map.of(), store.findRequestReceipts(ACTIVITY, Arrays.asList(null, null)));
        verifyNoInteractions(redis);
    }

    @Test
    void batchReceiptsDeduplicateInOrderAndReturnOnlyHits() {
        ValueOperations<String, String> values = mock();
        when(redis.opsForValue()).thenReturn(values);
        var first = new RequestIdentity(USER_ID, "key");
        var second = new RequestIdentity(USER_ID + 1, "key");
        var third = new RequestIdentity(USER_ID, "another");
        var keys = List.of(RedisKey.seckillRequestReceipt(ACTIVITY, USER_ID, "key"),
                RedisKey.seckillRequestReceipt(ACTIVITY, USER_ID + 1, "key"),
                RedisKey.seckillRequestReceipt(ACTIVITY, USER_ID, "another"));
        when(values.multiGet(keys)).thenReturn(Arrays.asList(ORDER, null, "another-order"));

        assertEquals(Map.of(first, ORDER, third, "another-order"),
                store.findRequestReceipts(ACTIVITY, Arrays.asList(first, null, second, first, third)));

        verify(values).multiGet(keys);
        verify(redis).opsForValue();
    }

    @Test
    void missingOrTruncatedBatchReceiptResponseFailsClosed() {
        ValueOperations<String, String> values = mock();
        when(redis.opsForValue()).thenReturn(values);
        var identities = List.of(new RequestIdentity(USER_ID, "key"));
        var keys = List.of(RedisKey.seckillRequestReceipt(ACTIVITY, USER_ID, "key"));
        when(values.multiGet(keys)).thenReturn(null, List.of());

        assertThrows(IllegalStateException.class, () -> store.findRequestReceipts(ACTIVITY, identities));
        assertThrows(IllegalStateException.class, () -> store.findRequestReceipts(ACTIVITY, identities));
    }

    @Test
    void batchReceiptsAndTheCutoverFenceShareOneSnapshot() {
        ValueOperations<String, String> values = mock();
        when(redis.opsForValue()).thenReturn(values);
        var identity = new RequestIdentity(USER_ID, "key");
        var keys = List.of(RedisKey.seckillRequestReceipt(ACTIVITY, USER_ID, "key"), RedisKey.seckillStatus(ACTIVITY));
        when(values.multiGet(keys)).thenReturn(List.of(ORDER, "D:2:1"));

        assertEquals(new SeckillReservationStore.BatchRequestReceipts(Map.of(identity, ORDER), "D:2:1"),
                store.findRequestReceiptsWithStatus(ACTIVITY, List.of(identity)));

        verify(values).multiGet(keys);
    }

    @Test
    void shouldWriteStockAndRecoverableMessageInOneLuaCall() throws Exception {
        SeckillOrderMessage message = message();
        List<String> keys = new ArrayList<>(IntStream.range(0, RedisKey.SECKILL_STOCK_BUCKETS)
                .mapToObj(bucket -> RedisKey.seckillStockBucket(ACTIVITY, bucket)).toList());
        keys.addAll(List.of(RedisKey.seckillUsers(ACTIVITY), RedisKey.seckillStatus(ACTIVITY),
                RedisKey.seckillReservationOwners(ACTIVITY), RECORD_KEY, DUE_KEY));
        long pendingMs = Duration.ofSeconds(RedisKey.TOKEN_TTL_SECONDS).toMillis();
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL), eq(keys), eq(USER_ID), eq(RedisKey.bucketOf(USER_ID)),
                eq(RedisKey.SECKILL_STOCK_BUCKETS), eq(ORDER), eq(pendingMs), anyString(), eq(0L))).thenReturn(List.of(0L, 4L));

        assertArrayEquals(new long[]{0, 4}, store.reserve(message));

        ArgumentCaptor<String> payload = ArgumentCaptor.forClass(String.class);
        verify(lua).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL), eq(keys), eq(USER_ID), eq(RedisKey.bucketOf(USER_ID)),
                eq(RedisKey.SECKILL_STOCK_BUCKETS), eq(ORDER), eq(pendingMs), payload.capture(), eq(0L));
        assertEquals(message, mapper.readValue(payload.getValue(), SeckillOrderMessage.class));
    }

    @Test
    void shouldClaimWithExactOwnerAndCompleteAfterCommit() {
        List<String> keys = List.of(RECORD_KEY, DUE_KEY, LEASE_KEY);
        when(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM, keys, ORDER, USER_ID, 4, RETRY_MS))
                .thenReturn(List.of(1L, 1L)).thenReturn(List.of(1L, 0L)).thenReturn(List.of(0L, 0L));

        assertEquals(SeckillReservationStore.Claim.FIRST, store.claimForCreation(message()));
        assertEquals(SeckillReservationStore.Claim.RESUMED, store.claimForCreation(message()));
        assertFalse(store.claim(message()));
        store.complete(ACTIVITY, ORDER);

        verify(lua).execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_COMPLETE,
                keys, ORDER, RedisKey.CONSUMED_TOKEN_TTL_SECONDS);
    }

    @Test
    void batchesReservationKeysAndArgumentsInOrder() {
        SeckillOrderMessage second = message();
        second.setOrderId("second");
        second.setUserId(USER_ID + 1);
        second.setStockBucket(5);
        SeckillOrderMessage third = message();
        third.setOrderId("third");
        List<String> ids = List.of(ORDER, "second", "third");
        List<String> keys = List.of(DUE_KEY, RECORD_KEY, RedisKey.seckillReservation(ACTIVITY, "second"),
                RedisKey.seckillReservation(ACTIVITY, "third"), LEASE_KEY);
        when(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_BATCH, keys,
                RETRY_MS, ORDER, USER_ID, 4, "second", USER_ID + 1, 5, "third", USER_ID, 4))
                .thenReturn(List.of(1L, 2L, 0L));

        assertEquals(List.of(SeckillReservationStore.Claim.FIRST,
                SeckillReservationStore.Claim.RESUMED, SeckillReservationStore.Claim.REJECTED),
                store.claimBatchForCreation(ACTIVITY, List.of(message(), second, third)));
        store.completeBatch(ACTIVITY, ids);
        verify(lua).execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_COMPLETE_BATCH, keys,
                RedisKey.CONSUMED_TOKEN_TTL_SECONDS, ORDER, "second", "third");
    }

    @Test
    void skipsEmptyBatchesAndRejectsMixedActivities() {
        assertTrue(store.claimBatchForCreation(ACTIVITY, List.of()).isEmpty());
        store.completeBatch(ACTIVITY, List.of());
        assertThrows(IllegalArgumentException.class, () -> store.claimBatchForCreation(ACTIVITY + 1, List.of(message())));
        verifyNoInteractions(lua);
    }

    @Test
    void retainsSeparateClaimResultsForRecordsSharingAnOrderId() {
        var wrongUser = message();
        wrongUser.setUserId(USER_ID + 1);
        when(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_BATCH, List.of(DUE_KEY, RECORD_KEY, RECORD_KEY, LEASE_KEY),
                RETRY_MS, ORDER, USER_ID + 1, 4, ORDER, USER_ID, 4)).thenReturn(List.of(0L, 1L));

        assertEquals(List.of(SeckillReservationStore.Claim.REJECTED, SeckillReservationStore.Claim.FIRST),
                store.claimBatchForCreation(ACTIVITY, List.of(wrongUser, message())));
    }

    @Test
    void splitsLargeBatchesAtTheSameBoundaryForClaimAndCompletion() {
        List<SeckillOrderMessage> messages = IntStream.range(0, 257).mapToObj(index -> {
            SeckillOrderMessage item = message();
            item.setOrderId("order-" + index);
            return item;
        }).toList();
        List<String> firstKeys = new ArrayList<>(List.of(DUE_KEY));
        messages.subList(0, 256).forEach(item -> firstKeys.add(RedisKey.seckillReservation(ACTIVITY, item.getOrderId())));
        firstKeys.add(LEASE_KEY);
        List<String> lastKeys = List.of(DUE_KEY, RedisKey.seckillReservation(ACTIVITY, "order-256"), LEASE_KEY);
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_BATCH), eq(firstKeys), any(Object[].class)))
                .thenReturn(java.util.Collections.nCopies(256, 1L));
        when(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_BATCH, lastKeys, RETRY_MS, "order-256", USER_ID, 4))
                .thenReturn(List.of(2L));

        var claims = store.claimBatchForCreation(ACTIVITY, messages);
        assertEquals(257, claims.size());
        assertEquals(SeckillReservationStore.Claim.FIRST, claims.get(255));
        assertEquals(SeckillReservationStore.Claim.RESUMED, claims.get(256));
        store.completeBatch(ACTIVITY, messages.stream().map(SeckillOrderMessage::getOrderId).toList());
        verify(lua).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_COMPLETE_BATCH), eq(firstKeys), any(Object[].class));
        verify(lua).execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_COMPLETE_BATCH, lastKeys,
                RedisKey.CONSUMED_TOKEN_TTL_SECONDS, "order-256");
    }

    @Test
    void throwsWhenTheClaimReplyCannotBeMatchedToTheBatch() {
        when(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_BATCH, List.of(DUE_KEY, RECORD_KEY, LEASE_KEY),
                RETRY_MS, ORDER, USER_ID, 4)).thenReturn(List.of(), List.of(3L));
        assertThrows(IllegalStateException.class, () -> store.claimBatchForCreation(ACTIVITY, List.of(message())));
        assertThrows(IllegalStateException.class, () -> store.claimBatchForCreation(ACTIVITY, List.of(message())));
    }

    @Test
    void shouldListDueReservationsAndReleaseUnclaimedOrders() {
        when(lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_DUE, List.of(DUE_KEY), 100))
                .thenReturn(List.of(ORDER), List.of());
        whenResolutionReturns(RETRY_MS, 0, 4);
        whenResolutionReturns(0, 0, 4);

        assertEquals(Set.of(ORDER), store.dueOrderIds(ACTIVITY, 100));
        assertTrue(store.dueOrderIds(ACTIVITY, 100).isEmpty());
        assertTrue(store.recover(ACTIVITY, ORDER, archived).isEmpty());
        assertFalse(store.confirmClaimOrRelease(ACTIVITY, ORDER));
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldPreserveClaimedStockAndReplayTheOriginalMessage() throws Exception {
        HashOperations<String, String, String> record = mock(HashOperations.class);
        when(redis.<String, String>opsForHash()).thenReturn(record);
        whenResolutionReturns(RETRY_MS, 3, 4);
        whenResolutionReturns(0, 2, 0);
        SeckillOrderMessage original = message();
        original.setStockBucket(null);
        String payload = mapper.writeValueAsString(original);
        when(record.get(RECORD_KEY, "message")).thenReturn(payload, null, "{", payload + " {}");

        assertTrue(store.confirmClaimOrRelease(ACTIVITY, ORDER));
        assertEquals(message(), store.recover(ACTIVITY, ORDER, archived).orElseThrow());
        assertTrue(store.recover(ACTIVITY, ORDER, archived).isEmpty());
        assertTrue(store.recover(ACTIVITY, ORDER, archived).isEmpty());
        assertTrue(store.recover(ACTIVITY, ORDER, archived).isEmpty());
        verify(lua).execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_QUARANTINE,
                List.of(RECORD_KEY, DUE_KEY, LEASE_KEY, QUARANTINE_KEY), ORDER, "MISSING_MESSAGE", 0L);
        verify(lua, times(2)).execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_QUARANTINE,
                List.of(RECORD_KEY, DUE_KEY, LEASE_KEY, QUARANTINE_KEY), ORDER, "INVALID_MESSAGE", 0L);
    }

    @Test
    void keepsReleasePendingUntilArchiveSucceeds() {
        long owner = 9007199254740993L;
        whenResolutionReturns(RETRY_MS, 4, owner);
        assertThrows(IllegalStateException.class, () -> store.recover(ACTIVITY, ORDER, receipt -> {
            throw new IllegalStateException("archive unavailable");
        }));
        verify(lua, never()).execute(LuaScriptExecutor.SCRIPT_SECKILL_RECEIPT_ARCHIVED,
                List.of(RECORD_KEY, DUE_KEY, LEASE_KEY), ORDER, "RESERVATION_EXPIRED");

        var saved = new ArrayList<SeckillReservationStore.ReleasedReservation>();
        assertTrue(store.recover(ACTIVITY, ORDER, saved::add).isEmpty());
        assertEquals(List.of(new SeckillReservationStore.ReleasedReservation(ACTIVITY, ORDER, owner,
                ReleaseReason.RESERVATION_EXPIRED)), saved);
        verify(lua).execute(LuaScriptExecutor.SCRIPT_SECKILL_RECEIPT_ARCHIVED,
                List.of(RECORD_KEY, DUE_KEY, LEASE_KEY), ORDER, "RESERVATION_EXPIRED");
    }

    private void whenResolutionReturns(long retryMs, long code, long bucket) {
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_RESOLVE), anyList(),
                eq(ORDER), eq(RedisKey.SECKILL_STOCK_BUCKETS), eq(retryMs), eq(5))).thenReturn(List.of(code, bucket));
    }

    @Test
    void retriesFailedCatalogRegistrationImmediatelyAndOnlyRegistersAfterSuccessfulReserve() {
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL), anyList(), any(Object[].class)))
                .thenReturn(List.of(-3L, -1L), List.of(-2L, -1L), List.of(0L, 4L));
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_RECOVERY_REGISTER), anyList(), eq(ACTIVITY), anyLong()))
                .thenThrow(new IllegalStateException("catalog unavailable")).thenReturn(List.of(1L, 0L));

        assertEquals(-3, store.reserve(message())[0]);
        assertEquals(-2, store.reserve(message())[0]);
        verify(lua, never()).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_RECOVERY_REGISTER), anyList(), eq(ACTIVITY), anyLong());
        assertEquals(0, store.reserve(message())[0]);
        assertEquals(0, store.reserve(message())[0]);
        assertEquals(0, store.reserve(message())[0]);

        Instant day = Instant.now().truncatedTo(ChronoUnit.DAYS);
        String key = RedisKey.seckillRecoveryCatalog(day.toEpochMilli(), RedisKey.recoveryCatalogShardOf(ACTIVITY));
        var ordered = inOrder(lua);
        ordered.verify(lua, calls(3)).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL), anyList(), any(Object[].class));
        ordered.verify(lua).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_RECOVERY_REGISTER), eq(List.of(key)), eq(ACTIVITY), anyLong());
        ordered.verify(lua).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL), anyList(), any(Object[].class));
        ordered.verify(lua).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_RECOVERY_REGISTER), eq(List.of(key)), eq(ACTIVITY), anyLong());
        ordered.verify(lua).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL), anyList(), any(Object[].class));
        verify(lua, times(2)).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_RECOVERY_REGISTER), eq(List.of(key)), eq(ACTIVITY), anyLong());
    }

    @Test
    @SuppressWarnings("unchecked")
    void readsOnlyTheRequestedCatalogShardAndContinuesAfterTheLastMember() {
        Instant day = Instant.parse("2026-12-05T00:00:00Z");
        ZSetOperations<String, String> catalog = mock(ZSetOperations.class);
        when(redis.opsForZSet()).thenReturn(catalog);
        var afterTen = Range.of(Range.Bound.exclusive("10"), Range.Bound.<String>unbounded());
        when(catalog.rangeByLex(eq(RedisKey.seckillRecoveryCatalog(day.toEpochMilli(), 5)), eq(afterTen), any()))
                .thenReturn(Set.of("31"));
        when(catalog.rangeByLex(eq(RedisKey.seckillRecoveryCatalog(day.toEpochMilli(), 5)), eq(Range.<String>unbounded()), any()))
                .thenReturn(null);

        assertEquals(Set.of("31"), store.recoveryActivityIds(day, 5, "10", 32));
        assertTrue(store.recoveryActivityIds(day, 5, null, 32).isEmpty());
        verify(catalog).rangeByLex(eq(RedisKey.seckillRecoveryCatalog(day.toEpochMilli(), 5)),
                eq(afterTen), any());
    }

    @Test
    void resolvesClaimedOrdersInOneCallAndQuarantinesCorruptJsonUsingItsLease() throws Exception {
        long deadline = 1800000000123L;
        when(lua.executeStrings(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_DUE_BATCH,
                List.of(DUE_KEY, LEASE_KEY), 64, RETRY_MS))
                .thenReturn(List.of(Long.toString(deadline), ORDER, "expired", "bad-json", "bad-bucket"));
        var batch = store.claimDueBatch(ACTIVITY, 64);
        assertEquals(new SeckillReservationStore.RecoveryBatch(ACTIVITY, deadline,
                List.of(ORDER, "expired", "bad-json", "bad-bucket")), batch);
        when(lua.executeStrings(eq(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_RESOLVE), anyList(), eq(ORDER),
                eq(16), eq(RETRY_MS), eq(5), eq(deadline), eq("expired"), eq("bad-json"), eq("bad-bucket")))
                .thenReturn(List.of("3", "4", Long.toString(USER_ID), mapper.writeValueAsString(message()),
                        "4", "9007199254740993", "", "",
                        "3", "1", Long.toString(USER_ID), "{",
                        "6", "0", "INVALID_BUCKET", ""));
        when(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_QUARANTINE,
                List.of(RedisKey.seckillReservation(ACTIVITY, "bad-json"), DUE_KEY, LEASE_KEY, QUARANTINE_KEY),
                "bad-json", "INVALID_MESSAGE", deadline)).thenReturn(List.of(6L, 0L));

        var result = store.resolveBatch(batch);
        assertEquals(List.of(message()), result.resumed());
        assertEquals(List.of(new SeckillReservationStore.ReleasedReservation(ACTIVITY, "expired", 9007199254740993L,
                ReleaseReason.RESERVATION_EXPIRED)), result.released());
        assertEquals(List.of(new SeckillReservationStore.QuarantinedReservation("bad-json", "INVALID_MESSAGE"),
                new SeckillReservationStore.QuarantinedReservation("bad-bucket", "INVALID_BUCKET")), result.quarantined());

        store.markArchivedBatch(ACTIVITY, result.released());
        verify(lua).execute(LuaScriptExecutor.SCRIPT_SECKILL_RECEIPT_ARCHIVED_BATCH,
                List.of(DUE_KEY, LEASE_KEY, RedisKey.seckillReservation(ACTIVITY, "expired")), "expired", "RESERVATION_EXPIRED");
    }

    @Test
    void boundsBatchSizeAndRejectsTruncatedRecoveryResponses() {
        assertThrows(IllegalArgumentException.class, () -> store.claimDueBatch(ACTIVITY, 65));
        var batch = new SeckillReservationStore.RecoveryBatch(ACTIVITY, 1, List.of(ORDER));
        when(lua.executeStrings(eq(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_RESOLVE), anyList(), any(Object[].class)))
                .thenReturn(List.of("4"));
        assertThrows(IllegalStateException.class, () -> store.resolveBatch(batch));
        assertTrue(store.resolveBatch(new SeckillReservationStore.RecoveryBatch(ACTIVITY, 1, List.of())).released().isEmpty());
    }

    private SeckillOrderMessage message() {
        SeckillOrderMessage message = new SeckillOrderMessage();
        message.setActivityId(ACTIVITY);
        message.setUserId(USER_ID);
        message.setOrderId(ORDER);
        message.setStockBucket(4);
        message.setProductCode("SKU-TEST");
        message.setQuantity(1);
        message.setSeckillPrice(new BigDecimal("19.90"));
        message.setCreateTime(LocalDateTime.of(2026, 11, 25, 10, 0));
        message.setReservationTracked(true);
        return message;
    }
}
