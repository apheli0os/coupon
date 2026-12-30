package com.mall.coupon.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.CommonConstant;
import com.mall.common.message.CouponCreditedEvent;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.mapper.CouponCreditNoticeMapper;
import com.mall.coupon.mapper.CouponCreditNoticeMapper.Grant;
import com.mall.coupon.mapper.UserCouponMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponNoticeConsumerTest {
    private final ObjectMapper json = new ObjectMapper();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final UserCouponMapper wallets = mock(UserCouponMapper.class);
    private final CouponCreditNoticeMapper notices = mock(CouponCreditNoticeMapper.class);
    private final CouponNoticeConsumer consumer = new CouponNoticeConsumer(json, notices, wallets, meters);

    private ConsumerRecord<byte[], byte[]> raw(String id, byte[] payload) {
        return new ConsumerRecord<>(CommonConstant.MQ_TOPIC_COUPON_CREDITED, 0, 2L,
                id == null ? null : id.getBytes(StandardCharsets.US_ASCII), payload);
    }

    private ConsumerRecord<byte[], byte[]> event(long id) throws Exception {
        return raw(Long.toString(id), json.writeValueAsBytes(new CouponCreditedEvent(id)));
    }

    private UserCoupon wallet(long id, long buyer, long template) {
        var coupon = new UserCoupon();
        coupon.setId(id);
        coupon.setUserId(buyer);
        coupon.setTemplateId(template);
        coupon.setStatus(1);
        return coupon;
    }

    private double count(String reason) {
        return meters.counter("mall.coupon.credit.audit", "result", reason).count();
    }

    @Test
    void corruptedEventsAndMismatchedKeysCannotWriteUserData() throws Exception {
        consumer.consume(List.of(raw(null, new byte[1]), raw("2", new byte[513]), raw("3", null),
                raw("4", new byte[]{1}), raw("5", json.writeValueAsBytes(new CouponCreditedEvent(6))),
                raw("7", "null".getBytes(StandardCharsets.UTF_8)), event(-1)));
        assertEquals(7, count("invalid"));
        verifyNoInteractions(wallets, notices);
    }

    @Test
    void auditBatchOnlyRecordsUniqueConfirmedIdentitiesEvenIfAlreadyUsed() throws Exception {
        var first = new Grant(1, 30, 41);
        var last = new Grant(6, 31, 44);
        when(notices.confirmed(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L))).thenReturn(List.of(last, first,
                new Grant(2, 31, 42), new Grant(3, 31, 43), new Grant(4, 31, 44), new Grant(5, 31, 44)));
        when(wallets.issuedCoupons(anyList(), anyList())).thenReturn(List.of(wallet(1, 30, 41),
                wallet(2, 99, 42), wallet(3, 31, 44), wallet(5, 31, 44), wallet(5, 31, 44), wallet(6, 31, 44)));
        consumer.consume(List.of(event(7), event(2), event(1), event(6), event(3), event(4), event(5), event(1)));
        verify(notices).recordGrants(List.of(first, last));
        assertEquals(1, count("unconfirmed"));
        assertEquals(4, count("wallet_mismatch"));
        assertEquals(2, count("verified"));
    }

    @Test
    void unknownGrantsAreIsolatedAndTransientFailureIsRetriedByTheContainer() throws Exception {
        consumer.consume(List.of(event(9)));
        assertEquals(1, count("unconfirmed"));
        verifyNoInteractions(wallets);
        when(notices.confirmed(List.of(9L))).thenReturn(List.of(new Grant(9, 33, 2)));
        consumer.consume(List.of(event(9)));
        verify(notices, never()).recordGrants(anyList());
        when(wallets.issuedCoupons(anyList(), anyList())).thenThrow(new DataAccessResourceFailureException("temporarily offline"));
        var batch = List.of(event(9));
        assertThrows(DataAccessResourceFailureException.class, () -> consumer.consume(batch));
    }
}
