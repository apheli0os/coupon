package com.mall.common.seckill;

import com.mall.common.message.SeckillOrderMessage;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaDurableCredentialTest {

    private static final String SECRET = "test-internal-service-secret-key-2026";

    private static SeckillOrderMessage signedMessage(long epoch, int slot, int version) {
        SeckillOrderMessage msg = new SeckillOrderMessage();
        msg.setActivityId(1001L);
        msg.setUserId(42L);
        msg.setOrderId("ORD-1001-42");
        msg.setRequestKey("req-abc-1");
        msg.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
        msg.setAdmissionEpoch(epoch);
        msg.setAllocationSlot(slot);
        msg.setAllocationVersion(version);
        msg.setAllocationSignature(KafkaDurableCredential.sign(
                SECRET, 1001L, epoch, slot, version, "ORD-1001-42", 42L, "req-abc-1"));
        return msg;
    }

    @Test
    void verifiesValidCredentialWithinStockBound() {
        SeckillOrderMessage msg = signedMessage(1L, 1, 2);
        assertTrue(KafkaDurableCredential.verify(SECRET, msg, 1));
    }

    @Test
    void rejectsTamperedVersionSlotEpochOrderOrSecret() {
        SeckillOrderMessage base = signedMessage(1L, 1, 1);
        assertFalse(KafkaDurableCredential.verify("wrong-secret", base, 10));

        SeckillOrderMessage badVersion = signedMessage(1L, 1, 1);
        badVersion.setAllocationVersion(2);
        assertFalse(KafkaDurableCredential.verify(SECRET, badVersion, 10));

        SeckillOrderMessage badSlot = signedMessage(1L, 1, 1);
        badSlot.setAllocationSlot(2);
        assertFalse(KafkaDurableCredential.verify(SECRET, badSlot, 10));

        SeckillOrderMessage overStock = signedMessage(1L, 2, 1);
        assertFalse(KafkaDurableCredential.verify(SECRET, overStock, 1));

        SeckillOrderMessage badEpoch = signedMessage(1L, 1, 1);
        badEpoch.setAdmissionEpoch(2L);
        assertFalse(KafkaDurableCredential.verify(SECRET, badEpoch, 10));

        SeckillOrderMessage badUser = signedMessage(1L, 1, 1);
        badUser.setUserId(99L);
        assertFalse(KafkaDurableCredential.verify(SECRET, badUser, 10));

        SeckillOrderMessage badProtocol = signedMessage(1L, 1, 1);
        badProtocol.setAdmissionProtocol("redis-sharded");
        assertFalse(KafkaDurableCredential.verify(SECRET, badProtocol, 10));
    }

    @Test
    void cachedMacProducesIdenticalSignaturesAndHandlesSecretRotation() {
        String first = KafkaDurableCredential.sign(SECRET, 1001L, 1L, 2, 3, "ORD-1", 42L, "req-1");
        String second = KafkaDurableCredential.sign(SECRET, 1001L, 1L, 2, 3, "ORD-1", 42L, "req-1");
        assertEquals(first, second);

        String rotatedSecret = "rotated-internal-service-secret-key-2026";
        String rotated = KafkaDurableCredential.sign(rotatedSecret, 1001L, 1L, 2, 3, "ORD-1", 42L, "req-1");
        assertNotEquals(first, rotated);

        SeckillOrderMessage rotatedMsg = signedMessage(1L, 2, 3);
        rotatedMsg.setOrderId("ORD-1");
        rotatedMsg.setRequestKey("req-1");
        rotatedMsg.setAllocationSignature(rotated);
        assertTrue(KafkaDurableCredential.verify(rotatedSecret, rotatedMsg, 10));
        assertFalse(KafkaDurableCredential.verify(SECRET, rotatedMsg, 10));

        String backToOriginal = KafkaDurableCredential.sign(SECRET, 1001L, 1L, 2, 3, "ORD-1", 42L, "req-1");
        assertEquals(first, backToOriginal);
    }
}
