package com.mall.common.message;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AdmissionOwnerTest {
    @Test
    void ownerMatchesOnlyTheSameReceiptAndBusinessScope() {
        var owner = new AdmissionOwner("100", 9, 22);
        var message = new SeckillOrderMessage();
        assertFalse(owner.matches(message));
        message.setOrderId("100");
        message.setUserId(9L);
        message.setActivityId(22L);
        message.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        assertTrue(owner.matches(message));
        message.setUserId(5L);
        assertFalse(owner.matches(message));
        message.setUserId(9L);
        var ordinary = new AdmissionOwner("100", 9, 0);
        assertFalse(ordinary.matches(message));
        message.setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
        assertFalse(owner.matches(message));
        message.setActivityId(null);
        assertTrue(ordinary.matches(message));
    }

    @Test
    void missingAndUnknownFailureHeadersDoNotPermitPartialReopening() {
        assertTrue(OrderFailureProtocol.isRecordFailure(OrderFailureProtocol.encode(true)));
        assertFalse(OrderFailureProtocol.isRecordFailure(OrderFailureProtocol.encode(false)));
        assertFalse(OrderFailureProtocol.isRecordFailure(null));
        assertFalse(OrderFailureProtocol.isRecordFailure(new byte[] {1, 0}));
        assertFalse(OrderFailureProtocol.isRecordFailure(new byte[] {2}));
    }
}
