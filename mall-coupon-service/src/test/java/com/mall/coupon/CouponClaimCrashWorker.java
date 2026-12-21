package com.mall.coupon;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.trace.TraceKafkaProducerInterceptor;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.consumer.CouponClaimConsumer;
import com.mall.coupon.job.CouponClaimRecoveryJob;
import com.mall.coupon.service.CouponClaimReservations;
import com.mall.coupon.service.impl.LegacyCouponClaimProducer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.config.TaskManagementConfigUtils;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public final class CouponClaimCrashWorker {
    private enum Phase { RESERVED, CLAIMED, COMMITTED, RECOVER }

    private record Trial(Phase phase, long template, long user, Path directory) {
        void verifyMessage(CouponClaimMessage message) {
            if (message.getId() == null || !Long.valueOf(template).equals(message.getTemplateId())
                    || !Long.valueOf(user).equals(message.getUserId()) || !Boolean.TRUE.equals(message.getReservationTracked())) {
                throw new IllegalStateException("Unexpected coupon claim in isolated trial");
            }
        }

        void checkpoint(Phase reached, CouponClaimMessage message) {
            if (phase != reached) {
                return;
            }
            verifyMessage(message);
            try {
                var temporary = Files.createTempFile(directory, reached.name(), ".tmp");
                var marker = directory.resolve(reached.name() + ".properties");
                try {
                    Files.writeString(temporary, "phase=" + reached.name() + "\ncouponId=" + message.getId() + "\n", StandardCharsets.US_ASCII);
                    Files.move(temporary, marker, StandardCopyOption.ATOMIC_MOVE);
                } finally {
                    Files.deleteIfExists(temporary);
                }
                TimeUnit.SECONDS.sleep(90);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            Runtime.getRuntime().halt(77);
        }
    }

    private static final class Checkpoints extends CouponClaimReservations {
        private final Trial trial;

        Checkpoints(Trial trial, LuaScriptExecutor scripts, StringRedisTemplate redis, ObjectMapper json) {
            super(scripts, redis, json);
            this.trial = trial;
        }

        @Override
        public long reserve(CouponClaimMessage message, int limit) {
            long result = super.reserve(message, limit);
            if (result == 0) {
                trial.checkpoint(Phase.RESERVED, message);
            }
            return result;
        }

        @Override
        public boolean claim(CouponClaimMessage message) {
            boolean claimed = super.claim(message);
            if (claimed) {
                if (TransactionSynchronizationManager.isActualTransactionActive()) {
                    throw new IllegalStateException("A claim cannot span the issuer and wallet transactions");
                }
                trial.checkpoint(Phase.CLAIMED, message);
            }
            return claimed;
        }

        @Override
        public void complete(CouponClaimMessage message) {
            trial.checkpoint(Phase.COMMITTED, message);
            super.complete(message);
        }
    }

    public static final class TrialTopic implements ProducerInterceptor<Object, Object> {
        @Override
        public ProducerRecord<Object, Object> onSend(ProducerRecord<Object, Object> record) {
            if (!CommonConstant.MQ_TOPIC_COUPON_CLAIM.equals(record.topic())) {
                return record;
            }
            return new ProducerRecord<>(requiredEnv("COUPON_CRASH_TOPIC"), record.partition(), record.timestamp(),
                    record.key(), record.value(), record.headers());
        }

        @Override
        public void configure(Map<String, ?> configs) { }

        @Override
        public void onAcknowledgement(RecordMetadata metadata, Exception failure) { }

        @Override
        public void close() { }
    }

    private CouponClaimCrashWorker() { }

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Exception failure) {
            failure.printStackTrace(System.err);
            System.exit(1);
        }
        System.exit(0);
    }

    private static void run(String[] args) throws IOException, InterruptedException {
        if (args.length != 4) {
            throw new IllegalArgumentException("Expected phase, template ID, user ID and marker directory");
        }
        var trial = new Trial(Phase.valueOf(args[0]), Long.parseLong(args[1]), Long.parseLong(args[2]), Path.of(args[3]));
        Files.createDirectories(trial.directory());
        String topic = requiredEnv("COUPON_CRASH_TOPIC");
        String group = requiredEnv("COUPON_CRASH_GROUP");
        if (CommonConstant.MQ_TOPIC_COUPON_CLAIM.equals(topic) || CommonConstant.MQ_GROUP_COUPON_CLAIM.equals(group)) {
            throw new IllegalArgumentException("Expected a dedicated trial topic and consumer group");
        }
        var app = new SpringApplication(CouponServiceApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.addInitializers(context -> {
            if (context.getEnvironment().getProperty("spring.data.redis.database", Integer.class, 0) != 12) {
                throw new IllegalArgumentException("Expected isolated Redis database 12 for crash recovery");
            }
            var beans = (GenericApplicationContext) context;
            beans.registerBean("crashReservations", Checkpoints.class, () -> new Checkpoints(trial, beans.getBean(LuaScriptExecutor.class),
                    beans.getBean(StringRedisTemplate.class), beans.getBean(ObjectMapper.class)), definition -> definition.setPrimary(true));
            beans.addBeanFactoryPostProcessor(factory -> ((BeanDefinitionRegistry) factory)
                    .removeBeanDefinition(TaskManagementConfigUtils.SCHEDULED_ANNOTATION_PROCESSOR_BEAN_NAME));
        });
        String interceptors = TraceKafkaProducerInterceptor.class.getName() + "," + TrialTopic.class.getName();
        try (var context = app.run("--spring.kafka.listener.auto-startup=false", "--spring.flyway.enabled=false",
                "--spring.kafka.producer.properties[interceptor.classes]=" + interceptors)) {
            var listeners = context.getBean(KafkaListenerEndpointRegistry.class);
            if (listeners.getListenerContainers().stream().anyMatch(container -> container.isRunning())) {
                throw new IllegalStateException("Automatic Kafka consumption must be disabled in the trial");
            }
            if (trial.phase() == Phase.RECOVER) {
                context.getBean(CouponClaimRecoveryJob.class).recover();
                awaitReplayPermission(trial.directory());
                consume(context, trial, topic, group, Long.parseLong(requiredEnv("COUPON_CRASH_RECORDS")));
                return;
            }
            KafkaTemplate<?, ?> producer = context.getBean(KafkaTemplate.class);
            if (producer.partitionsFor(topic).size() != 1) {
                throw new IllegalStateException("Expected a single partition in the trial topic");
            }
            try {
                UserContext.set(trial.user());
                LegacyCouponClaimProducer.from(context).claim(trial.template());
            } finally {
                UserContext.clear();
            }
            if (trial.phase() != Phase.RESERVED) {
                consume(context, trial, topic, group, 1);
            }
            throw new IllegalStateException("Claim returned without reaching checkpoint " + trial.phase());
        }
    }

    private static void awaitReplayPermission(Path directory) throws IOException, InterruptedException {
        Path replay = directory.resolve("replay.go");
        Files.createFile(directory.resolve("recovered.ready"));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        long remaining;
        while ((remaining = deadline - System.nanoTime()) > 0) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Interrupted before trial replay");
            }
            if (Files.isRegularFile(replay)) {
                return;
            }
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(50)));
        }
        throw new IllegalStateException("Timed out waiting for trial replay permission");
    }

    private static void consume(ConfigurableApplicationContext context, Trial trial, String topic, String group, long records) throws IOException {
        if (records < 1) {
            throw new IllegalArgumentException("Expected at least one trial record");
        }
        var handler = context.getBean(CouponClaimConsumer.class);
        if (!AopUtils.isAopProxy(handler)) {
            throw new IllegalStateException("Expected the transactional coupon consumer proxy");
        }
        var json = context.getBean(ObjectMapper.class);
        var partition = new TopicPartition(topic, 0);
        var settings = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, context.getBean(KafkaProperties.class).getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, group, ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1, ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (var reader = new KafkaConsumer<>(settings, new StringDeserializer(), new StringDeserializer())) {
            reader.assign(List.of(partition));
            var committed = reader.committed(Set.of(partition), Duration.ofSeconds(10)).get(partition);
            if (committed == null) {
                reader.seekToBeginning(List.of(partition));
            } else {
                reader.seek(partition, committed.offset());
            }
            long next = reader.position(partition, Duration.ofSeconds(10));
            if (next > records) {
                throw new IllegalStateException("Trial group offset exceeds expected records");
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
            while (next < records) {
                if (System.nanoTime() >= deadline) {
                    throw new IllegalStateException("Missing trial record at offset " + next);
                }
                for (var record : reader.poll(Duration.ofMillis(250))) {
                    if (record.offset() != next) {
                        throw new IllegalStateException("Non-contiguous trial offsets");
                    }
                    var message = json.readValue(record.value(), CouponClaimMessage.class);
                    trial.verifyMessage(message);
                    if (!Long.toString(message.getId()).equals(record.key())) {
                        throw new IllegalStateException("Trial record key does not match its coupon ID");
                    }
                    handler.onMessage(List.of(message));
                    next = record.offset() + 1;
                    reader.commitSync(Map.of(partition, new OffsetAndMetadata(next)), Duration.ofSeconds(10));
                }
            }
        }
    }

    private static String requiredEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing " + name);
        }
        return value;
    }
}
