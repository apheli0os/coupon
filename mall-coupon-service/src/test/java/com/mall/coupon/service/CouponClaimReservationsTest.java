package com.mall.coupon.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.util.LuaScriptExecutor;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CouponClaimReservationsTest {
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
        ZSetOperations<String, String> due = mock(ZSetOperations.class);
        when(redis.opsForZSet()).thenReturn(due);
        when(due.rangeByScore(eq(RedisKey.couponClaimsDue(99L)), eq(0.0), anyDouble(), eq(0L), eq(10L)))
                .thenReturn(Set.of(id), (Set<String>) null);
        assertEquals(Set.of(id), reservations.due(99, 10));
        assertTrue(reservations.due(99, 10).isEmpty());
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
