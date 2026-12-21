package com.mall.coupon.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.util.LuaScriptExecutor;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponClaimReservationsTest {
    @Test
    void boundsTrackedLuaBatchesAndPreservesTokenIdentityAndOrder() {
        var scripts = mock(LuaScriptExecutor.class);
        var reservations = new CouponClaimReservations(scripts, mock(), new ObjectMapper());
        var messages = IntStream.range(0, 200).mapToObj(i -> {
            var row = new CouponClaimMessage();
            row.setTemplateId(20L);
            row.setId(9007199254740993L + i);
            return row;
        }).toList();
        when(scripts.execute(eq(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE), anyList(), any(Object[].class)))
                .thenAnswer(call -> {
                    List<String> keys = call.getArgument(1);
                    var args = (Object[]) call.getRawArguments()[2];
                    assertTrue(keys.size() <= 66);
                    assertEquals(keys.size(), args.length);
                    assertEquals(RedisKey.couponClaimPayloads(20L), keys.get(0));
                    assertEquals(RedisKey.couponClaimsDue(20L), keys.get(1));
                    for (int i = 2; i < args.length; i++) {
                        assertEquals(RedisKey.couponClaimToken(20L, (Long) args[i]), keys.get(i));
                    }
                    return java.util.Collections.nCopies(keys.size() - 2, 1L);
                });
        assertEquals(messages, reservations.claimBatch(messages));
        reservations.completeBatch(messages);
        verify(scripts, org.mockito.Mockito.times(8))
                .execute(eq(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE), anyList(), any(Object[].class));
        messages.get(199).setTemplateId(21L);
        assertThrows(IllegalArgumentException.class, () -> reservations.claimBatch(messages));
    }

    @Test
    @SuppressWarnings("unchecked")
    void preservesSnowflakeIdAndBindsRecoveryToTheOriginalTemplate() throws Exception {
        var scripts = mock(LuaScriptExecutor.class);
        var redis = mock(StringRedisTemplate.class);
        var mapper = new ObjectMapper().findAndRegisterModules();
        var reservations = new CouponClaimReservations(scripts, redis, mapper);
        var message = new CouponClaimMessage();
        message.setId(9007199254740993L);
        message.setTemplateId(99L);
        message.setUserId(8L);
        String id = message.getId().toString();
        when(scripts.parse(anyList())).thenCallRealMethod();
        when(scripts.execute(eq(LuaScriptExecutor.SCRIPT_COUPON_CLAIM), anyList(), any(Object[].class)))
                .thenReturn(List.of(0L, 99L));
        when(scripts.execute(eq(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RESOLVE), anyList(), any(Object[].class)))
                .thenAnswer(call -> {
                    Object[] values = (Object[]) call.getRawArguments()[2];
                    assertEquals(message.getId(), values[1]);
                    long status = switch (values[0].toString()) {
                        case "dispatch", "claim", "complete" -> 1;
                        case "release" -> 2;
                        case "recover" -> 3;
                        default -> throw new AssertionError(values[0]);
                    };
                    return List.of(status, 0L);
                });
        assertEquals(0L, reservations.reserve(message, 1));
        assertTrue(reservations.beginDispatch(message));
        assertTrue(reservations.claim(message));
        assertTrue(reservations.releaseOrConfirmClaim(message));
        reservations.complete(message);
        when(redis.<List<String>>execute(any(RedisScript.class), eq(List.of(RedisKey.couponClaimsDue(99L))), eq("10")))
                .thenReturn(List.of(id, "9100000000000002000")).thenReturn(null);
        assertEquals(List.of(id, "9100000000000002000"), reservations.due(99, 10));
        assertTrue(reservations.due(99, 10).isEmpty());
        reservations.deferIfDue(99, id);
        verify(scripts).execute(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RETRY, List.of(RedisKey.couponClaimsDue(99L)), id, 30000L);
        HashOperations<String, String, String> payload = mock(HashOperations.class);
        when(redis.<String, String>opsForHash()).thenReturn(payload);
        when(payload.get(RedisKey.couponClaimPayloads(99L), id)).thenReturn(null, mapper.writeValueAsString(message),
                "{}", "broken");
        assertFalse(reservations.recover(99, id).isPresent());
        assertEquals(message.getId(), reservations.recover(99, id).orElseThrow().getId());
        assertThrows(IllegalStateException.class, () -> reservations.recover(99, id));
        assertThrows(IllegalStateException.class, () -> reservations.recover(99, id));
    }
}
