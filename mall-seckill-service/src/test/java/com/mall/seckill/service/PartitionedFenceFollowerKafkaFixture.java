package com.mall.seckill.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.KafkaDurableReservationStore.ReserveOutcome;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.service.KafkaDurableFenceFollower.ArbitrationOutcome;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.mock.env.MockEnvironment;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class PartitionedFenceFollowerKafkaFixture {

    private static final String SIGNING_SEED = "test-sign-01";

    private PartitionedFenceFollowerKafkaFixture() {
    }

    public static void verifyEightPartitionArbitration(
            String bootstrapServers,
            StringRedisTemplate redis,
            LuaScriptExecutor lua,
            ObjectMapper json) throws Exception {
        long activityId = 96608L;
        int stock = 40;
        int lanes = 8;
        String topic = "seckill-it-p8-" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        var store = new KafkaDurableReservationStore(lua, redis, json);
        var internalKey = new InternalServiceKey(SIGNING_SEED, new MockEnvironment());
        var registry = new SimpleMeterRegistry();
        KafkaDurableFenceFollower follower = null;
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            admin.createTopics(List.of(new NewTopic(topic, 8, (short) 1))).all().get(15, TimeUnit.SECONDS);
            String runId = store.currentServerRunId();
            assertEquals(1L, store.publish(activityId, stock, 1L, Duration.ofMinutes(15), true, runId, lanes));

            follower = new KafkaDurableFenceFollower(
                    topic, Duration.ofSeconds(10), newConsumer(bootstrapServers), true,
                    internalKey, ignored -> newConsumer(bootstrapServers));
            follower.configurePartitioning(lanes, 8);
            follower.configureReadSharing(true, registry);
            KafkaDurableFenceFollower activeFollower = follower;

            var pProps = new Properties();
            pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            pProps.put(ProducerConfig.ACKS_CONFIG, "all");
            pProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
            pProps.put(ProducerConfig.LINGER_MS_CONFIG, "1");
            pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class.getName());

            var winners = new AtomicInteger();
            var errors = new CopyOnWriteArrayList<Throwable>();
            var nextIdx = new AtomicInteger();
            var start = new CountDownLatch(1);
            int threads = 8;
            try (var producer = new KafkaProducer<String, SeckillOrderMessage>(pProps)) {
                var pool = Executors.newFixedThreadPool(threads);
                try {
                    var futures = new ArrayList<Future<?>>(threads);
                    for (int w = 0; w < threads; w++) {
                        futures.add(pool.submit(() -> {
                            try {
                                start.await();
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                return;
                            }
                            while (true) {
                                int i = nextIdx.getAndIncrement();
                                if (i >= stock) {
                                    return;
                                }
                                long uid = 620_000L + i;
                                String orderId = "SK-IT-FENCE-" + i;
                                String reqKey = "rk-fence-" + i;
                                try {
                                    var msg = new SeckillOrderMessage();
                                    msg.setOrderId(orderId);
                                    msg.setActivityId(activityId);
                                    msg.setUserId(uid);
                                    msg.setRequestKey(reqKey);
                                    msg.setProductCode("SKU-FENCE");
                                    msg.setMerchantId(10L);
                                    msg.setProductName("FlashItem");
                                    msg.setSeckillPrice(new BigDecimal("19.90"));
                                    msg.setQuantity(1);
                                    msg.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);

                                    var hold = store.reserve(msg, reqKey, Duration.ofMinutes(15), runId, 0L, lanes);
                                    if (hold.outcome() != ReserveOutcome.RESERVED) {
                                        throw new IllegalStateException("Unexpected reserve outcome: " + hold.outcome());
                                    }
                                    msg.setAdmissionEpoch(hold.epoch());
                                    msg.setAllocationSlot(hold.slot());
                                    msg.setAllocationVersion(hold.version());
                                    msg.setAllocationSeq(hold.seq());
                                    msg.setStockBucket(hold.bucket());
                                    msg.setAllocationSignature(KafkaDurableCredential.sign(
                                            SIGNING_SEED, activityId, hold.epoch(), hold.slot(), hold.version(), orderId, uid, reqKey));
                                    int partition = KafkaDurablePartitioning.orderPartition(activityId, uid, lanes, 8);
                                    var meta = producer.send(new ProducerRecord<>(topic, partition, Long.toString(activityId), msg))
                                            .get(15, TimeUnit.SECONDS);
                                    var arb = activeFollower.arbitrate(
                                            activityId, orderId, uid, reqKey, hold.epoch(), hold.slot(), hold.version(),
                                            meta.partition(), meta.offset(), entry -> false);
                                    if (arb.outcome() != ArbitrationOutcome.WINNER) {
                                        throw new IllegalStateException("Unexpected arbitration: " + arb);
                                    }
                                    store.markAcked(activityId, uid, reqKey, orderId, hold.epoch(), hold.slot(), hold.version(),
                                            meta.partition(), meta.offset(), msg);
                                    winners.incrementAndGet();
                                } catch (Throwable failure) {
                                    errors.add(failure);
                                }
                            }
                        }));
                    }
                    start.countDown();
                    for (Future<?> f : futures) {
                        f.get(45, TimeUnit.SECONDS);
                    }
                } finally {
                    pool.shutdownNow();
                    assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
                }
            }

            assertTrue(errors.isEmpty(), () -> "Unexpected fence errors: " + errors);
            assertEquals(stock, winners.get());
            assertEquals(stock, activeFollower.syncAndGetMaxSeq(activityId));

            int remaining = 0;
            for (int b = 0; b < RedisKey.SECKILL_STOCK_BUCKETS; b++) {
                String raw = redis.opsForValue().get(RedisKey.seckillStockBucket(activityId, b));
                remaining += raw == null ? 0 : Integer.parseInt(raw);
            }
            assertEquals(0, remaining);

            long badUser = 620_000L;
            int rightPart = KafkaDurablePartitioning.orderPartition(activityId, badUser, lanes, 8);
            int wrongPart = (rightPart + 1) % 8;
            var conflict = activeFollower.arbitrate(
                    activityId, "SK-IT-BAD", badUser, "rk-bad", 1L, 1, 1, wrongPart, 999L, entry -> false);
            assertEquals(ArbitrationOutcome.CONFLICT_LOSER, conflict.outcome());
            assertEquals("PARTITION_OWNERSHIP_CONFLICT", conflict.reason());

            admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
        } finally {
            if (follower != null) {
                follower.close();
            }
            registry.close();
            Set<String> keys = redis.keys("seckill:{" + activityId + "}*");
            if (keys != null && !keys.isEmpty()) {
                redis.delete(keys);
            }
            redis.opsForSet().remove(RedisKey.seckillKafkaDurableCatalog(), Long.toString(activityId));
        }
    }

    private static KafkaConsumer<String, SeckillOrderMessage> newConsumer(String bootstrapServers) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "5");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "2500");
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "3000");
        var deserializer = new JsonDeserializer<>(SeckillOrderMessage.class, false);
        deserializer.addTrustedPackages("com.mall.common.message");
        return new KafkaConsumer<>(props, new StringDeserializer(), deserializer);
    }
}
