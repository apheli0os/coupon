package com.mall.order.service;

import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.service.MerchantPostingObserver.Point;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

@Component
@ConditionalOnProperty(name = "mall.order.payment.async-posting", havingValue = "true")
public final class PaymentCapturePublisher {
    private static final String METRIC = "mall.order.payment.dispatch";
    private static final Duration[] DISPATCH_SLO_BUCKETS = {
            Duration.ofMillis(1),
            Duration.ofMillis(5),
            Duration.ofMillis(20),
            Duration.ofMillis(50),
            Duration.ofMillis(100),
            Duration.ofMillis(250),
            Duration.ofMillis(500),
            Duration.ofMillis(1000)
    };
    private final KafkaTemplate<String, Object> kafka;
    private final boolean dedicated;
    private static final int QUEUE_SIZE = 256;
    private final Semaphore available = new Semaphore(QUEUE_SIZE);
    private final ThreadPoolExecutor sender = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(QUEUE_SIZE), task -> new Thread(task, "payment-capture-dispatch"));
    private final Counter acknowledged;
    private final Counter failed;
    private final Counter deferred;
    private final Timer queue;
    private final Timer sendCall;
    private final Timer sendToAck;
    private MerchantPostingObserver observer;
    private PostingReadSignals readSignals;

    public PaymentCapturePublisher(KafkaTemplate<String, Object> kafka, MeterRegistry registry) {
        this(kafka, registry, -1);
    }

    @Autowired
    public PaymentCapturePublisher(KafkaTemplate<String, Object> template, MeterRegistry registry,
                                   @Value("${mall.order.payment.capture-linger-ms:-1}") int linger) {
        kafka = publicationTemplate(template, linger);
        dedicated = kafka != template;
        registry.gauge("mall.order.payment.dispatch.linger.ms", this, ignored -> linger);
        acknowledged = registry.counter(METRIC, "result", "acknowledged");
        failed = registry.counter(METRIC, "result", "failed");
        deferred = registry.counter(METRIC, "result", "deferred");
        queue = dispatchTimer(registry, "queue");
        sendCall = dispatchTimer(registry, "send_call");
        sendToAck = dispatchTimer(registry, "send_to_ack");
        registry.gauge("mall.order.payment.dispatch.queued", sender, pool -> pool.getQueue().size());
    }

    static KafkaTemplate<String, Object> publicationTemplate(KafkaTemplate<String, Object> shared, int linger) {
        if (linger == -1) {
            return shared;
        }
        if (linger < 0 || shared.isTransactional()
                || !(shared.getProducerFactory() instanceof DefaultKafkaProducerFactory<?, ?>)) {
            throw new IllegalArgumentException("Payment linger requires a nontransactional default producer factory");
        }
        return new KafkaTemplate<>(shared.getProducerFactory(), Map.of(ProducerConfig.LINGER_MS_CONFIG, linger));
    }

    @Autowired(required = false)
    void attachObserver(MerchantPostingObserver target) {
        observer = target;
    }

    @Autowired(required = false)
    void attachReadSignals(PostingReadSignals signals) {
        readSignals = signals;
    }

    public void publish(Delivery task) {
        if (readSignals != null) {
            readSignals.track(task);
        }
        enqueue(task, () -> true);
    }

    synchronized void republish(Delivery task, BooleanSupplier claim) {
        enqueue(task, claim);
    }

    private void enqueue(Delivery task, BooleanSupplier claim) {
        if (sender.isShutdown() || !available.tryAcquire()) {
            deferred.increment();
            return;
        }
        boolean accepted = false;
        try {
            if (!claim.getAsBoolean()) {
                return;
            }
            long enqueued = System.nanoTime();
            MerchantPostingObserver.mark(observer, task, Point.ENQUEUED, enqueued);
            sender.execute(() -> {
                available.release();
                send(task, enqueued);
            });
            accepted = true;
        } catch (RejectedExecutionException saturated) {
            deferred.increment();
        } finally {
            if (!accepted) {
                available.release();
            }
        }
    }

    public void quarantine(PaymentCapturedMessage.Rejected rejected) {
        String key = rejected.source() + ":" + rejected.partition() + ":" + rejected.offset();
        try {
            var result = kafka.send(PaymentCapturedMessage.QUARANTINE, key, rejected).get(5, TimeUnit.SECONDS);
            if (result == null || result.getRecordMetadata() == null || !result.getRecordMetadata().hasOffset()
                    || !PaymentCapturedMessage.QUARANTINE.equals(result.getRecordMetadata().topic())) {
                throw new IllegalStateException("Missing quarantine acknowledgment");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted quarantine write", interrupted);
        } catch (ExecutionException | TimeoutException unavailable) {
            throw new IllegalStateException("Unconfirmed quarantine write", unavailable);
        }
    }

    private void send(Delivery task, long enqueued) {
        long started = System.nanoTime();
        MerchantPostingObserver.mark(observer, task, Point.SEND_BEGIN, started);
        try {
            var event = new PaymentCapturedMessage(task.userId(), task.orderId());
            var sent = kafka.send(PaymentCapturedMessage.TOPIC, task.orderId(), event);
            long returned = System.nanoTime();
            MerchantPostingObserver.mark(observer, task, Point.SEND_RETURN, returned);
            sent.whenComplete((result, error) -> {
                if (error == null) {
                    long ack = System.nanoTime();
                    MerchantPostingObserver.mark(observer, task, Point.BROKER_ACK, ack);
                    acknowledged.increment();
                    recordDuration(sendToAck, ack - started);
                } else {
                    failed.increment();
                }
            });
            recordSubmission(started - enqueued, returned - started);
        } catch (RuntimeException unavailable) {
            failed.increment();
        }
    }

    private static Timer dispatchTimer(MeterRegistry registry, String phase) {
        return Timer.builder(METRIC + ".duration")
                .tag("phase", phase)
                .serviceLevelObjectives(DISPATCH_SLO_BUCKETS)
                .register(registry);
    }

    private static void recordDuration(Timer timer, long nanos) {
        try {
            timer.record(nanos, TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
        }
    }

    private void recordSubmission(long queuedNanos, long callNanos) {
        try {
            queue.record(queuedNanos, TimeUnit.NANOSECONDS);
            sendCall.record(callNanos, TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
        }
    }

    @PreDestroy
    synchronized void stop() {
        sender.shutdownNow();
        if (dedicated) {
            kafka.destroy();
        }
    }
}
