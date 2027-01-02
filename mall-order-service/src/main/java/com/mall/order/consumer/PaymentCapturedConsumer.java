package com.mall.order.consumer;

import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.MerchantPostingObserver;
import com.mall.order.service.PaymentCapturePublisher;
import com.mall.order.service.MerchantPostingObserver.Point;
import com.mall.order.service.OrderShardRouting;
import com.mall.order.service.PostingReadSignals;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "mall.order.payment.async-posting", havingValue = "true")
public final class PaymentCapturedConsumer {
    private static final Comparator<Delivery> LOCK_ORDER = Comparator.comparing(Delivery::orderId)
            .thenComparingLong(Delivery::userId);
    private final LocalPaymentTransactions transactions;
    private final int batchSize;
    private final boolean sharded;
    private final boolean shardGrouped;
    private final PaymentCapturePublisher isolation;
    private final Counter quarantined;
    private final Counter posted;
    private final Counter invalid;
    private final Counter split;
    private final Counter failed;
    private final Counter polls;
    private final Counter recordsReceived;
    private final Counter mergedPolls;
    private final Counter unusableTimestamps;
    private final Timer createdToListener;
    private final Timer commits;
    private final Timer beforePost;
    private final MerchantPostingObserver observer;
    private PostingReadSignals readSignals;

    @Autowired(required = false)
    void attachReadSignals(PostingReadSignals signals) {
        readSignals = signals;
    }

    public PaymentCapturedConsumer(LocalPaymentTransactions transactions, Environment environment, MeterRegistry registry,
                                   int batchSize) {
        this(transactions, environment, registry, batchSize, null);
    }

    public PaymentCapturedConsumer(LocalPaymentTransactions transactions, Environment environment, MeterRegistry registry,
                                   int batchSize, MerchantPostingObserver observer) {
        this(transactions, environment, registry, batchSize, observer, null);
    }

    @Autowired
    public PaymentCapturedConsumer(LocalPaymentTransactions transactions, Environment environment, MeterRegistry registry,
                                   @Value("${mall.order.payment.merchant-batch-size:1}") int batchSize,
                                   @Nullable MerchantPostingObserver observer, PaymentCapturePublisher isolation) {
        this.isolation = isolation;
        quarantined = registry.counter("mall.order.payment.merchant.quarantined");
        int maxBatchSize = LocalPaymentTransactions.configuredMerchantBatchLimit(environment);
        if (batchSize < 1 || batchSize > maxBatchSize || batchSize > 16 && batchSize != 32) {
            throw new IllegalArgumentException("Merchant batch size must be 1..16 or explicitly enabled for 32");
        }
        this.transactions = transactions;
        this.observer = observer;
        this.batchSize = batchSize;
        sharded = OrderShardRouting.sharded(environment);
        shardGrouped = OrderShardRouting.shardGroupedEnabled(environment);
        posted = registry.counter("mall.order.payment.merchant.posted");
        invalid = registry.counter("mall.order.payment.merchant.invalid");
        split = registry.counter("mall.order.payment.merchant.split");
        failed = registry.counter("mall.order.payment.merchant.failed");
        polls = registry.counter("mall.order.payment.merchant.poll.calls");
        recordsReceived = registry.counter("mall.order.payment.merchant.poll.records");
        mergedPolls = registry.counter("mall.order.payment.merchant.poll.merged");
        unusableTimestamps = registry.counter("mall.order.payment.merchant.timestamp.unusable");
        createdToListener = registry.timer("mall.order.payment.merchant.created.to.listener");
        commits = registry.timer("mall.order.payment.merchant.transaction");
        beforePost = registry.timer("mall.order.payment.merchant.listener.to.transaction");
        Gauge.builder("mall.order.payment.merchant.batch.limit", this, consumer -> consumer.batchSize)
                .register(registry);
    }

    private record Rejection(ConsumerRecord<String, PaymentCapturedMessage> record, String reason) { }

    private void observePoll(List<ConsumerRecord<String, PaymentCapturedMessage>> records) {
        if (records.isEmpty()) {
            return;
        }
        try {
            long now = System.currentTimeMillis();
            int first = records.get(0).partition();
            boolean merged = false;
            for (var record : records) {
                merged |= record.partition() != first;
                long time = record.timestamp();
                if (record.timestampType() == TimestampType.CREATE_TIME && time > 0 && time <= now) {
                    createdToListener.record(now - time, TimeUnit.MILLISECONDS);
                } else {
                    unusableTimestamps.increment();
                }
            }
            polls.increment();
            recordsReceived.increment(records.size());
            if (merged) {
                mergedPolls.increment();
            }
        } catch (RuntimeException ignored) {
        }
    }

    @KafkaListener(topics = PaymentCapturedMessage.TOPIC, groupId = PaymentCapturedMessage.GROUP,
            containerFactory = "merchantPaymentListenerFactory", concurrency = "${mall.order.payment.merchant-workers:2}")
    public void consume(List<ConsumerRecord<String, PaymentCapturedMessage>> records) {
        long received = System.nanoTime();
        observePoll(records);
        var rejections = new ArrayList<Rejection>();
        var groups = new TreeMap<Integer, TreeSet<Delivery>>();
        var sources = new HashMap<Delivery, List<ConsumerRecord<String, PaymentCapturedMessage>>>();
        for (var record : records) {
            var event = record.value();
            if (event == null || event.userId() <= 0 || event.orderId() == null || event.orderId().isBlank()
                    || event.orderId().length() > 64 || !event.orderId().equals(record.key())) {
                invalid.increment();
                rejections.add(new Rejection(record, "INVALID_ENVELOPE"));
                continue;
            }
            int shard = !sharded ? 0
                    : (shardGrouped ? OrderShardRouting.tableSlot(true, event.userId())
                    : LocalPaymentTransactions.paymentShard(event.userId()));
            Delivery delivery = new Delivery(event.userId(), event.orderId());
            sources.computeIfAbsent(delivery, ignored -> new ArrayList<>()).add(record);
            MerchantPostingObserver.mark(observer, delivery, Point.LISTENER, received);
            groups.computeIfAbsent(shard, ignored -> new TreeSet<>(LOCK_ORDER)).add(delivery);
        }
        RuntimeException failure = null;
        for (var group : groups.values()) {
            var rows = new ArrayList<>(group);
            for (int i = 0; i < rows.size(); i += batchSize) {
                List<Delivery> batch = rows.subList(i, Math.min(i + batchSize, rows.size()));
                try {
                    postOrDeferConflict(batch, received, sources, rejections);
                } catch (RuntimeException rejected) {
                    if (batch.size() == 1) {
                        failure = rejected;
                    } else {
                        split.increment();
                        for (Delivery item : batch) {
                            try {
                                postOrDeferConflict(List.of(item), received, sources, rejections);
                            } catch (RuntimeException isolated) {
                                failure = isolated;
                            }
                        }
                    }
                }
            }
        }
        for (var rejected : rejections) {
            try {
                quarantine(rejected.record(), rejected.reason());
            } catch (RuntimeException unavailable) {
                failure = unavailable;
                break;
            }
        }
        if (failure != null) {
            failed.increment();
            throw new IllegalStateException("Unconfirmed merchant posting", failure);
        }
    }

    private void postOrDeferConflict(List<Delivery> batch, long received,
                                     Map<Delivery, List<ConsumerRecord<String, PaymentCapturedMessage>>> sources,
                                     List<Rejection> rejections) {
        try {
            post(batch, received);
        } catch (LocalPaymentTransactions.PostingEvidenceConflict conflict) {
            if (batch.size() != 1) {
                throw conflict;
            }
            for (var source : sources.get(batch.get(0))) {
                rejections.add(new Rejection(source, "PENDING_EVIDENCE_CONFLICT"));
            }
        }
    }

    private void quarantine(ConsumerRecord<String, PaymentCapturedMessage> source, String reason) {
        if (isolation == null || !PaymentCapturedMessage.TOPIC.equals(source.topic())
                || source.partition() < 0 || source.offset() < 0) {
            throw new IllegalStateException("Missing merchant quarantine destination or coordinates");
        }
        var event = source.value();
        String orderId = event == null ? null : event.orderId();
        isolation.quarantine(new PaymentCapturedMessage.Rejected(source.topic(), source.partition(), source.offset(),
                reason, event == null ? null : event.userId(), orderId != null && orderId.length() <= 64 ? orderId : null));
        quarantined.increment();
    }

    private void post(List<Delivery> batch, long received) {
        long started = System.nanoTime();
        MerchantPostingObserver.mark(observer, batch, Point.POST_BEGIN, started);
        int applied = transactions.postCapturedBatch(batch);
        long returned = System.nanoTime();
        if (readSignals != null) {
            readSignals.afterPosting(batch);
        }
        if (applied == batch.size()) {
            MerchantPostingObserver.mark(observer, batch, Point.POST_RETURN, returned);
        }
        try {
            beforePost.record(started - received, TimeUnit.NANOSECONDS);
            commits.record(returned - started, TimeUnit.NANOSECONDS);
            if (applied > 0) {
                posted.increment(applied);
            }
        } catch (RuntimeException ignored) {
        }
    }
}
