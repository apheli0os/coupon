package com.mall.coupon.service.impl;

import com.mall.common.message.RedisWalletTask;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.service.impl.RedisCouponGrants.Grant;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
@Profile("redis-wallet-trial")
@ConditionalOnProperty(name = "mall.coupon.redis-wallet.kafka", havingValue = "true")
final class RedisWalletKafka {
    static final String TOPIC = "coupon-wallet-grant-v1";
    static final String LISTENER = "redisWalletDelivery";
    private final KafkaListenerEndpointRegistry registry;
    private final KafkaTemplate<String, Object> producer;
    private final ObjectProvider<RedisCouponWallet> wallets;
    private final Counter sent;
    private final Counter failed;
    private final Counter fetched;
    private final Counter invalid;
    private final Timer acknowledgement;

    RedisWalletKafka(KafkaTemplate<String, Object> producer, ObjectProvider<RedisCouponWallet> wallets,
                     MeterRegistry meters, KafkaListenerEndpointRegistry registry) {
        this.producer = producer;
        this.wallets = wallets;
        this.registry = registry;
        sent = meters.counter("mall.coupon.redis.wallet", "operation", "kafka_sent");
        failed = meters.counter("mall.coupon.redis.wallet", "operation", "kafka_deferred");
        fetched = meters.counter("mall.coupon.redis.wallet", "operation", "kafka_fetched");
        invalid = meters.counter("mall.coupon.redis.wallet", "operation", "kafka_invalid");
        acknowledgement = meters.timer("mall.coupon.redis.wallet.stage", "phase", "kafka_ack");
    }

    @Bean
    static NewTopic redisWalletTopic(@Value("${mall.coupon.redis-wallet.partitions:${mall.kafka.topic.partitions:8}}") int partitions,
                                     @Value("${mall.kafka.topic.replicas:1}") int replicas) {
        return TopicBuilder.name(TOPIC).partitions(partitions).replicas(replicas).build();
    }

    void publish(CouponTemplate template, List<Grant> grants) {
        for (int index = 0; index < grants.size(); index++) {
            var grant = grants.get(index);
            var task = new RedisWalletTask(template.getId(), grant.buyer(), grant.key(), grant.id());
            long started = System.nanoTime();
            try {
                producer.send(TOPIC, Long.toString(grant.buyer()), task).whenComplete((result, failure) -> {
                    if (failure == null) {
                        sent.increment();
                        acknowledgement.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
                    } else {
                        failed.increment();
                    }
                });
            } catch (RuntimeException failure) {
                failed.increment(grants.size() - index);
                return;
            }
        }
    }

    boolean canRecover() {
        var container = registry.getListenerContainer(LISTENER);
        if (container == null || !container.isRunning() || container.isPauseRequested()) {
            return false;
        }
        var assigned = container.getAssignedPartitions();
        return assigned != null && !assigned.isEmpty();
    }

    @KafkaListener(id = LISTENER, topics = TOPIC, groupId = "coupon-wallet-grant-v1-group",
            concurrency = "${mall.coupon.redis-wallet.concurrency:${spring.kafka.listener.concurrency:2}}",
            properties = {"max.poll.records=256",
                    "fetch.min.bytes=${mall.coupon.redis-wallet.fetch-min-bytes:4096}",
                    "fetch.max.wait.ms=${mall.coupon.redis-wallet.fetch-max-wait-ms:8}",
                    "session.timeout.ms=12000", "heartbeat.interval.ms=3000"})
    public void onTasks(List<RedisWalletTask> tasks) {
        var grouped = new LinkedHashMap<Long, List<RedisWalletTask>>();
        for (var task : tasks) {
            if (task == null || task.buyer() <= 0 || task.templateId() <= 0 || task.claimId() <= 0
                    || task.requestKey() == null || task.requestKey().isEmpty() || task.requestKey().length() > 64) {
                invalid.increment();
                continue;
            }
            grouped.computeIfAbsent(task.templateId(), ignored -> new ArrayList<>()).add(task);
        }
        var wallet = wallets.getObject();
        grouped.forEach((id, batch) -> {
            var template = wallet.forClaim(id);
            if (template == null) {
                invalid.increment(batch.size());
                return;
            }
            wallet.consume(template, batch);
            fetched.increment(batch.size());
        });
    }
}
