package com.mall.order;

import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.service.MerchantPostingObserver;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.mall.order.service.MerchantPostingObserver.Point.BODY_BEGIN;
import static com.mall.order.service.MerchantPostingObserver.Point.BODY_END;
import static com.mall.order.service.MerchantPostingObserver.Point.BROKER_ACK;
import static com.mall.order.service.MerchantPostingObserver.Point.ENQUEUED;
import static com.mall.order.service.MerchantPostingObserver.Point.LISTENER;
import static com.mall.order.service.MerchantPostingObserver.Point.POST_BEGIN;
import static com.mall.order.service.MerchantPostingObserver.Point.POST_RETURN;
import static com.mall.order.service.MerchantPostingObserver.Point.SEND_BEGIN;
import static com.mall.order.service.MerchantPostingObserver.Point.SEND_RETURN;

final class MerchantPostingTrace implements MerchantPostingObserver {
    record Sample(long ordinal, long requestOffsetNs, long captureToEnqueueNs, long dispatchQueueNs,
                  long sendToListenerNs, long listenerToPostNs, long transactionBeginNs, long transactionBodyNs,
                  long commitReturnNs, long requestToPostNs, long sendCallNs, long sendToAckNs,
                  long ackRelativeToListenerNs, long postRelativeToReplyNs) { }

    private final AtomicReference<Wave> current = new AtomicReference<>();

    Wave open(List<Delivery> orders) {
        Wave wave = new Wave(orders);
        if (!current.compareAndSet(null, wave)) {
            throw new IllegalStateException("Overlapping measurement");
        }
        return wave;
    }

    @Override
    public void record(Delivery delivery, Point point, long nanos) {
        Wave wave = current.get();
        if (wave != null) {
            wave.mark(delivery, point, nanos);
        }
    }

    final class Wave implements AutoCloseable {
        private final List<Delivery> buyers;
        private final Map<Delivery, Map<Point, Long>> rows = new ConcurrentHashMap<>();
        private final CountDownLatch postings;
        private final CountDownLatch acks;
        private volatile boolean duplicate;

        Wave(List<Delivery> orders) {
            buyers = List.copyOf(orders);
            buyers.forEach(item -> rows.put(item, new ConcurrentHashMap<>()));
            if (buyers.size() != rows.size() || buyers.isEmpty()) {
                throw new IllegalArgumentException("Unique buyers required");
            }
            acks = new CountDownLatch(rows.size());
            postings = new CountDownLatch(rows.size());
        }

        void mark(Delivery delivery, Point point, long nanos) {
            Map<Point, Long> row = rows.get(delivery);
            if (row == null) {
                return;
            }
            if (row.putIfAbsent(point, nanos) != null) {
                duplicate = true;
            } else if (point == POST_RETURN) {
                postings.countDown();
            } else if (point == BROKER_ACK) {
                acks.countDown();
            }
        }

        long waitUntilPosted() throws InterruptedException {
            if (!postings.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Missing successful merchant transaction");
            }
            return rows.values().stream().mapToLong(row -> row.get(POST_RETURN)).max().orElseThrow();
        }

        List<Sample> finish(long origin, List<MerchantPostingProbe.Reply> replies) throws InterruptedException {
            if (replies.size() != buyers.size() || !acks.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Incomplete payment or producer callback");
            }
            var result = new ArrayList<Sample>();
            for (int n = 0; n < buyers.size(); n++) {
                var row = new EnumMap<Point, Long>(Point.class);
                row.putAll(rows.get(buyers.get(n)));
                if (duplicate || row.size() != Point.values().length) {
                    throw new IllegalStateException("Incomplete or repeated timeline");
                }
                var reply = replies.get(n);
                long sent = row.get(SEND_BEGIN);
                long received = row.get(LISTENER);
                long posted = row.get(POST_RETURN);
                elapsed(row.get(ENQUEUED), reply.end());
                result.add(new Sample(n, elapsed(origin, reply.start()), elapsed(reply.start(), row.get(ENQUEUED)),
                        elapsed(row.get(ENQUEUED), sent), elapsed(sent, received),
                        elapsed(received, row.get(POST_BEGIN)), elapsed(row.get(POST_BEGIN), row.get(BODY_BEGIN)),
                        elapsed(row.get(BODY_BEGIN), row.get(BODY_END)), elapsed(row.get(BODY_END), posted),
                        elapsed(reply.start(), posted), elapsed(sent, row.get(SEND_RETURN)), elapsed(sent, row.get(BROKER_ACK)),
                        row.get(BROKER_ACK) - received, posted - reply.end()));
            }
            return List.copyOf(result);
        }

        private long elapsed(long begin, long end) {
            if (end < begin) {
                throw new IllegalStateException("Non-monotonic posting stage");
            }
            return end - begin;
        }

        @Override
        public void close() {
            current.compareAndSet(this, null);
        }
    }
}
