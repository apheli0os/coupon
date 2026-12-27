package com.mall.coupon.service.impl;

import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "mall.coupon.issue.read-ahead", havingValue = "true")
final class CouponAdmissionReadAhead implements AutoCloseable {
    private final CouponIssueLedger ledger;
    private final ThreadPoolExecutor worker;
    private final Timer reads;
    private final Counter started;
    private final Counter used;
    private final Counter skipped;
    private final Counter unavailable;

    CouponAdmissionReadAhead(CouponIssueLedger ledger, MeterRegistry registry) {
        this.ledger = ledger;
        worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new SynchronousQueue<>(),
                work -> new Thread(work, "coupon-admission-read-ahead"));
        reads = Timer.builder("mall.coupon.issue.wait").tag("phase", "admission_ahead")
                .serviceLevelObjectives(Duration.ofMillis(5), Duration.ofMillis(20),
                        Duration.ofMillis(100), Duration.ofMillis(500)).register(registry);
        started = registry.counter("mall.coupon.issue.ahead", "outcome", "started");
        used = registry.counter("mall.coupon.issue.ahead", "outcome", "used");
        skipped = registry.counter("mall.coupon.issue.ahead", "outcome", "skipped");
        unavailable = registry.counter("mall.coupon.issue.ahead", "outcome", "unavailable");
        registry.gauge("mall.coupon.issue.ahead.enabled", this, reader -> reader.ledger.preflightAvailable() ? 1 : 0);
    }

    Pending plan(long template, List<Request> requests) {
        return new Pending(template, List.copyOf(requests));
    }

    private static void count(Counter counter, int size) {
        try {
            counter.increment(size);
        } catch (RuntimeException ignored) {
            return;
        }
    }

    @Override
    @PreDestroy
    public void close() {
        worker.shutdownNow();
    }

    final class Pending {
        private final long template;
        private final List<Request> requests;
        private volatile Map<Long, Long> result;
        private volatile boolean consumed;
        private volatile boolean finished;

        private Pending(long template, List<Request> requests) {
            this.template = template;
            this.requests = requests;
        }

        void submit() {
            try {
                if (!consumed && ledger.preflightAvailable()) {
                    worker.execute(this::read);
                    count(started, requests.size());
                }
            } catch (RuntimeException rejected) {
                count(skipped, requests.size());
            }
        }

        private void read() {
            try {
                if (!consumed) {
                    result = reads.record(() -> ledger.readUpcomingWallet(template, requests).orElse(null));
                }
            } catch (RuntimeException failure) {
                count(unavailable, requests.size());
            } finally {
                finished = true;
            }
        }

        boolean finished() {
            return finished;
        }

        synchronized Optional<Map<Long, Long>> take(long target, List<Request> candidates) {
            var completed = result;
            if (consumed) {
                return Optional.empty();
            }
            consumed = true;
            if (completed == null || target != template || requests.size() != candidates.size()) {
                return Optional.empty();
            }
            for (int i = 0; i < candidates.size(); i++) {
                if (candidates.get(i) != requests.get(i)) {
                    return Optional.empty();
                }
            }
            count(used, requests.size());
            return Optional.of(completed);
        }
    }
}
