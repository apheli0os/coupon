package com.mall.order;

import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.service.MerchantPostingObserver;
import com.mall.order.service.MerchantPostingObserver.Point;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MerchantPostingTraceTest {
    private static final Delivery A = new Delivery(12, "one");
    private static final Delivery B = new Delivery(23, "two");
    private final MerchantPostingTrace trace = new MerchantPostingTrace();

    private void send(Delivery row, long start) {
        trace.record(row, Point.ENQUEUED, start + 4);
        trace.record(row, Point.SEND_BEGIN, start + 5);
        trace.record(row, Point.SEND_RETURN, start + 8);
    }

    private void post(Delivery row, long start) {
        trace.record(row, Point.LISTENER, start + 11);
        trace.record(row, Point.POST_BEGIN, start + 14);
        trace.record(row, Point.BODY_BEGIN, start + 16);
        trace.record(row, Point.BODY_END, start + 20);
        trace.record(row, Point.POST_RETURN, start + 26);
    }

    @Test
    void measuresMatchedOrdersAcrossThreadsWithoutAddingTheProducerCallbackToTheCriticalPath() throws Exception {
        try (var wave = trace.open(List.of(A, B))) {
            send(B, 100);
            send(A, 115);
            send(new Delivery(999, A.orderId()), 102);
            trace.record(A, Point.BROKER_ACK, 124);
            post(B, 100);
            post(A, 115);
            assertEquals(141, wave.waitUntilPosted());
            trace.record(B, Point.BROKER_ACK, 150);
            var rows = wave.finish(98, List.of(new MerchantPostingProbe.Reply(115, 120, true),
                    new MerchantPostingProbe.Reply(100, 129, true)));
            assertEquals(2, rows.size());
            assertEquals(-2, rows.get(0).ackRelativeToListenerNs());
            assertEquals(39, rows.get(1).ackRelativeToListenerNs());
            assertEquals(-3, rows.get(1).postRelativeToReplyNs());
            assertEquals(17, rows.get(0).requestOffsetNs());
            for (var row : rows) {
                assertEquals(26, row.requestToPostNs());
                assertEquals(3, row.sendCallNs());
                assertEquals(row.requestToPostNs(), row.captureToEnqueueNs() + row.dispatchQueueNs()
                        + row.sendToListenerNs() + row.listenerToPostNs() + row.transactionBeginNs()
                        + row.transactionBodyNs() + row.commitReturnNs());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"duplicate", "missing", "regression"})
    void invalidCoverageDoesNotProduceLatencyEstimates(String defect) throws Exception {
        try (var wave = trace.open(List.of(A))) {
            assertThrows(IllegalStateException.class, () -> trace.open(List.of(B)));
            if (!defect.equals("missing")) {
                send(A, defect.equals("regression") ? 115 : 100);
            }
            trace.record(A, Point.BROKER_ACK, 121);
            post(A, 100);
            if (defect.equals("duplicate")) {
                trace.record(A, Point.POST_RETURN, 140);
            }
            assertEquals(126, wave.waitUntilPosted());
            assertThrows(IllegalStateException.class,
                    () -> wave.finish(90, List.of(new MerchantPostingProbe.Reply(100, 124, true))));
        }
    }

    @Test
    void observerFailureCannotInterruptPaymentOrCreateAnotherSend() {
        MerchantPostingObserver broken = (buyer, point, nanos) -> { throw new IllegalStateException("observer"); };
        assertDoesNotThrow(() -> MerchantPostingObserver.mark(broken, List.of(A, B), Point.POST_RETURN, 1));
        assertDoesNotThrow(() -> MerchantPostingObserver.mark(broken, A, Point.BROKER_ACK, 2));
        assertThrows(IllegalArgumentException.class, () -> trace.open(List.of(A, A)));
    }
}
