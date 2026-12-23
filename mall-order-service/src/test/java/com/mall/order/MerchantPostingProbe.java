package com.mall.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.consumer.PaymentCapturedConsumer;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.MerchantStatus;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.OrderService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.BatchMessageListener;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class MerchantPostingProbe {
    private static final int CLIENTS = 4;
    private static final int WAVES = 6;
    private static final long INTERVAL_MS = 400;
    private static final ConfirmedPayment PRICE = new ConfirmedPayment(new BigDecimal("12.30"), null);
    private final JdbcTemplate db;
    private final OrderService orders;
    private final LocalPaymentTransactions transactions;
    private final Environment environment;
    private final MerchantPostingTrace trace;
    private final MeterRegistry meters;

    MerchantPostingProbe(JdbcTemplate db, OrderService orders, LocalPaymentTransactions transactions,
                         Environment environment, MerchantPostingTrace trace, MeterRegistry meters) {
        this.db = db;
        this.orders = orders;
        this.transactions = transactions;
        this.environment = environment;
        this.trace = trace;
        this.meters = meters;
    }

    record Wave(long firstUser, List<Long> receiptMicros, long finalReceiptMicros, Long finalPostingMicros,
                long verifiedMicros, long verificationQueryMicros, int pendingAtReceipt, long startSkewMicros,
                List<MerchantPostingTrace.Sample> timeline) { }
    record Arm(int sequence, int limit, int captureLingerMs, boolean bulkSql, long bulkBatches, long bulkOrders,
               int paid, long merchantTransactions, long splits, long elapsedMicros,
               List<Wave> waves) { }
    record Reply(long start, long end, boolean pending) { }

    static MessageListenerContainer listener(KafkaListenerEndpointRegistry registry) {
        return registry.getListenerContainers().stream().filter(item -> PaymentCapturedMessage.GROUP.equals(item.getGroupId()))
                .findFirst().orElseThrow();
    }

    void compare(KafkaListenerEndpointRegistry registry, ConcurrentKafkaListenerContainerFactory<Object, Object> factory)
            throws Exception {
        var original = listener(registry);
        var pool = Executors.newFixedThreadPool(CLIENTS);
        var evidence = new ArrayList<Arm>();
        original.stop();
        try {
            for (int limit : List.of(0, 1, 8, 8, 1, 0)) {
                evidence.add(arm(evidence.size(), limit, pool, factory));
            }
        } finally {
            pool.shutdownNow();
            original.start();
        }
        Path output = Path.of("target", "merchant-timeline.json");
        Files.writeString(output, new ObjectMapper().writeValueAsString(evidence));
    }

    private Arm arm(int sequence, int limit, ExecutorService pool,
                    ConcurrentKafkaListenerContainerFactory<Object, Object> factory) throws Exception {
        long start = 9810000L + sequence * 100;
        long last = start + CLIENTS * (WAVES + 1) - 1;
        var container = factory.createContainer(PaymentCapturedMessage.TOPIC);
        var registry = new SimpleMeterRegistry();
        try {
            if (limit > 0) {
                var consumer = new PaymentCapturedConsumer(transactions, environment, registry, limit, trace);
                container.getContainerProperties().setGroupId(PaymentCapturedMessage.GROUP);
                container.setConcurrency(1);
                container.setupMessageListener((BatchMessageListener<String, PaymentCapturedMessage>) consumer::consume);
                container.start();
                await().atMost(Duration.ofSeconds(25)).until(() -> container.getAssignedPartitions() != null
                        && !container.getAssignedPartitions().isEmpty());
            }
            for (long user = start; user <= last; user++) {
                db.update("""
                        INSERT INTO seckill_order(order_id,user_id,activity_id,seckill_price,total_amount,pay_amount,status,create_time)
                        VALUES(?,?,94903,12.30,12.30,12.30,0,NOW())
                        """, id(user), user);
            }
            wave(start, limit, pool);
            assertPosted(db, start, CLIENTS, limit != 0);
            if (limit > 0) {
                await().atMost(Duration.ofSeconds(5)).until(() -> posted(registry) == CLIENTS);
            }
            long initial = commits(registry, limit);
            long initialBatches = bulkCount("batches");
            long initialOrders = bulkCount("orders");
            var waves = new ArrayList<Wave>();
            long began = System.nanoTime();
            for (int index = 1; index <= WAVES; index++) {
                long target = began + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS * (index - 1));
                TimeUnit.NANOSECONDS.sleep(Math.max(0, target - System.nanoTime()));
                waves.add(wave(start + (long) index * CLIENTS, limit, pool));
            }
            long elapsed = (System.nanoTime() - began) / 1000;
            int paid = CLIENTS * WAVES;
            assertPosted(db, start + CLIENTS, paid, limit != 0);
            if (limit > 0) {
                await().atMost(Duration.ofSeconds(5)).until(() -> posted(registry) == paid + CLIENTS);
                assertEquals(0, registry.get("mall.order.payment.merchant.failed").counter().count());
                assertEquals(0, registry.get("mall.order.payment.merchant.invalid").counter().count());
            }
            long splits = limit == 0 ? 0 : (long) registry.get("mall.order.payment.merchant.split").counter().count();
            boolean bulkSql = limit > 1 && meters.get("mall.order.payment.merchant.bulk.enabled").gauge().value() == 1.0;
            long batches = bulkCount("batches") - initialBatches;
            long grouped = bulkCount("orders") - initialOrders;
            assertTrue(0 <= batches && batches * 2 <= grouped && grouped <= Math.min(paid, limit * batches));
            assertTrue(bulkSql || batches == 0);
            int linger = (int) meters.get("mall.order.payment.dispatch.linger.ms").gauge().value();
            return new Arm(sequence, limit, linger, bulkSql, batches, grouped, paid, limit == 0 ? -1 : commits(registry, limit) - initial,
                    splits, elapsed, List.copyOf(waves));
        } finally {
            container.stop();
            registry.close();
            db.update("DELETE FROM order_payment_ledger WHERE user_id BETWEEN ? AND ?", start, last);
            db.update("DELETE FROM local_channel_charge WHERE user_id BETWEEN ? AND ?", start, last);
            db.update("DELETE FROM seckill_order WHERE user_id BETWEEN ? AND ?", start, last);
        }
    }

    private long bulkCount(String counter) {
        return (long) meters.get("mall.order.payment.merchant.bulk." + counter).counter().count();
    }

    private long commits(SimpleMeterRegistry registry, int limit) {
        return limit == 0 ? 0 : registry.get("mall.order.payment.merchant.transaction").timer().count();
    }

    private double posted(SimpleMeterRegistry registry) {
        return registry.get("mall.order.payment.merchant.posted").counter().count();
    }

    private Wave wave(long first, int limit, ExecutorService pool) throws Exception {
        var ready = new CountDownLatch(CLIENTS);
        var start = new CountDownLatch(1);
        var calls = new ArrayList<Future<Reply>>();
        var buyers = new ArrayList<Delivery>();
        for (long user = first; user < first + CLIENTS; user++) {
            buyers.add(new Delivery(user, id(user)));
            calls.add(pool.submit(request(user, limit, ready, start)));
        }
        assertTrue(ready.await(5, TimeUnit.SECONDS));
        try (var wave = limit == 0 ? null : trace.open(buyers)) {
            long origin = System.nanoTime();
            start.countDown();
            var replies = new ArrayList<Reply>();
            for (var call : calls) {
                replies.add(call.get(10, TimeUnit.SECONDS));
            }
            Long finalPosting = wave == null ? null : (wave.waitUntilPosted() - origin) / 1000;
            long readStarted = System.nanoTime();
            Integer count = db.queryForObject("""
                    SELECT COUNT(*) FROM order_payment_ledger WHERE user_id BETWEEN ? AND ? AND state='PAID'
                    """, Integer.class, first, first + CLIENTS - 1);
            long observed = System.nanoTime();
            assertEquals(CLIENTS, count);
            var timeline = wave == null ? List.<MerchantPostingTrace.Sample>of() : wave.finish(origin, replies);
            long last = replies.stream().mapToLong(Reply::end).max().orElseThrow();
            long latestStart = replies.stream().mapToLong(Reply::start).max().orElseThrow();
            var durations = replies.stream().map(row -> (row.end - row.start) / 1000).toList();
            return new Wave(first, durations, (last - origin) / 1000, finalPosting, (observed - origin) / 1000,
                    (observed - readStarted) / 1000, (int) replies.stream().filter(Reply::pending).count(),
                    (latestStart - origin) / 1000, timeline);
        }
    }

    private Callable<Reply> request(long user, int limit, CountDownLatch ready, CountDownLatch start) {
        return () -> {
            String orderId = id(user);
            ready.countDown();
            assertTrue(start.await(5, TimeUnit.SECONDS));
            long sent = System.nanoTime();
            if (limit == 0) {
                orders.payConfirmed(orderId, user, PRICE);
                return new Reply(sent, System.nanoTime(), false);
            }
            var receipt = orders.payWithReceipt(orderId, user, PRICE);
            long end = System.nanoTime();
            assertEquals(orderId, receipt.orderId());
            assertEquals(MerchantStatus.PENDING, receipt.merchantStatus());
            return new Reply(sent, end, true);
        };
    }

    private String id(long user) {
        return "post-compare-" + user;
    }

    static void assertPosted(JdbcTemplate db, long first, int expected) {
        assertPosted(db, first, expected, true);
    }

    private static void assertPosted(JdbcTemplate db, long first, int expected, boolean capturedTime) {
        long last = first + expected - 1;
        var rows = db.queryForObject("""
                SELECT COUNT(*) FROM seckill_order o
                JOIN local_channel_charge c ON c.user_id=o.user_id AND c.order_id=o.order_id
                JOIN order_payment_ledger l ON l.user_id=o.user_id AND l.order_id=o.order_id
                WHERE o.user_id BETWEEN ? AND ? AND o.status=1 AND o.pay_amount=12.30
                  AND c.captured_amount=o.pay_amount AND c.refunded_at IS NULL AND c.next_attempt IS NULL
                  AND l.state='PAID' AND l.captured_amount=c.captured_amount AND l.refunded_amount=0
                  AND l.refunded_at IS NULL AND o.pay_time=l.paid_at AND l.paid_at>=c.captured_at
                  AND (?=0 OR l.paid_at=c.captured_at)
                """, Integer.class, first, last, capturedTime ? 1 : 0);
        assertNotNull(rows);
        assertEquals(expected, rows);
    }
}
