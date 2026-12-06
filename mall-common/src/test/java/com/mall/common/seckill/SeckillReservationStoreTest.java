package com.mall.common.seckill;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.util.LuaScriptExecutor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.ZSetOperations;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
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
        List<String> keys = List.of(RECORD_KEY, DUE_KEY);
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
                RedisKey.seckillReservation(ACTIVITY, "third"));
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
        when(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_BATCH, List.of(DUE_KEY, RECORD_KEY, RECORD_KEY),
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
        List<String> lastKeys = List.of(DUE_KEY, RedisKey.seckillReservation(ACTIVITY, "order-256"));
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
        when(lua.execute(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_CLAIM_BATCH, List.of(DUE_KEY, RECORD_KEY),
                RETRY_MS, ORDER, USER_ID, 4)).thenReturn(List.of(), List.of(3L));
        assertThrows(IllegalStateException.class, () -> store.claimBatchForCreation(ACTIVITY, List.of(message())));
        assertThrows(IllegalStateException.class, () -> store.claimBatchForCreation(ACTIVITY, List.of(message())));
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldListDueReservationsAndReleaseUnclaimedOrders() {
        ZSetOperations<String, String> dueOrders = mock(ZSetOperations.class);
        when(redis.opsForZSet()).thenReturn(dueOrders);
        when(dueOrders.rangeByScore(eq(DUE_KEY), eq(0.0), anyDouble(), eq(0L), eq(100L)))
                .thenReturn(Set.of(ORDER)).thenReturn(null);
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
        when(record.get(RECORD_KEY, "message")).thenReturn(mapper.writeValueAsString(original), null, "{");

        assertTrue(store.confirmClaimOrRelease(ACTIVITY, ORDER));
        assertEquals(message(), store.recover(ACTIVITY, ORDER, archived).orElseThrow());
        assertTrue(store.recover(ACTIVITY, ORDER, archived).isEmpty());
        assertThrows(IllegalStateException.class, () -> store.recover(ACTIVITY, ORDER, archived));
    }

    @Test
    void keepsReleasePendingUntilArchiveSucceeds() {
        long owner = 9007199254740993L;
        whenResolutionReturns(RETRY_MS, 4, owner);
        assertThrows(IllegalStateException.class, () -> store.recover(ACTIVITY, ORDER, receipt -> {
            throw new IllegalStateException("archive unavailable");
        }));
        verify(lua, never()).execute(LuaScriptExecutor.SCRIPT_SECKILL_RECEIPT_ARCHIVED,
                List.of(RECORD_KEY, DUE_KEY), ORDER, "RESERVATION_EXPIRED");

        var saved = new ArrayList<SeckillReservationStore.ReleasedReservation>();
        assertTrue(store.recover(ACTIVITY, ORDER, saved::add).isEmpty());
        assertEquals(List.of(new SeckillReservationStore.ReleasedReservation(ACTIVITY, ORDER, owner,
                ReleaseReason.RESERVATION_EXPIRED)), saved);
        verify(lua).execute(LuaScriptExecutor.SCRIPT_SECKILL_RECEIPT_ARCHIVED, List.of(RECORD_KEY, DUE_KEY), ORDER, "RESERVATION_EXPIRED");
    }

    private void whenResolutionReturns(long retryMs, long code, long bucket) {
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_RESERVATION_RESOLVE), anyList(),
                eq(ORDER), eq(RedisKey.SECKILL_STOCK_BUCKETS), eq(retryMs))).thenReturn(List.of(code, bucket));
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
