package com.mall.coupon;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.RedisKey;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
import org.redisson.Redisson;
import org.redisson.api.RMap;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.util.HashMap;
import java.util.HashSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

final class CouponClaimCrashEnvironment implements AutoCloseable {
    static final int REDIS_DATABASE = 12;
    final ObjectMapper json = new ObjectMapper();
    final Map<String, Object> properties = new HashMap<>();
    final JdbcTemplate sql;
    final RedissonClient redis;
    final Admin admin;
    private final KafkaProducer<String, String> duplicates;
    private final Set<String> topics = new HashSet<>();
    private final Set<Long> templates = new HashSet<>();

    CouponClaimCrashEnvironment() {
        CouponServiceIntegrationIT.registerProps((name, value) -> properties.put(name, value.get()));
        properties.put("spring.data.redis.database", REDIS_DATABASE);
        properties.put("spring.kafka.listener.auto-startup", false);
        properties.put("spring.datasource.hikari.maximum-pool-size", 4);
        properties.put("spring.datasource.hikari.minimum-idle", 1);
        var database = new DriverManagerDataSource(value("spring.datasource.url"), value("spring.datasource.username"),
                value("spring.datasource.password"));
        Flyway.configure().dataSource(database).baselineOnMigrate(true).load().migrate();
        sql = new JdbcTemplate(database);
        Config config = new Config();
        config.setCodec(StringCodec.INSTANCE).setThreads(2).setNettyThreads(2);
        config.useSingleServer().setAddress("redis://" + value("spring.data.redis.host") + ":" + value("spring.data.redis.port"))
                .setDatabase(REDIS_DATABASE).setConnectionMinimumIdleSize(1).setConnectionPoolSize(4);
        redis = Redisson.create(config);
        String broker = value("spring.kafka.bootstrap-servers");
        admin = Admin.create(Map.of("bootstrap.servers", broker));
        duplicates = new KafkaProducer<>(Map.of("bootstrap.servers", broker, "acks", "all"),
                new StringSerializer(), new StringSerializer());
    }

    private String value(String name) {
        return properties.get(name).toString();
    }

    void prepare(long template, String topic) throws Exception {
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(20, TimeUnit.SECONDS);
        topics.add(topic);
        sql.update("""
                INSERT INTO coupon_template(id,name,type,discount_value,total,received,start_time,end_time,status,create_time,update_time)
                VALUES (?,'JVM crash fixture',1,1,1,0,NOW()-INTERVAL 1 DAY,NOW()+INTERVAL 2 DAY,1,NOW(),NOW())
                """, template);
        templates.add(template);
        redis.getBucket(RedisKey.couponStock(template)).set("1");
        redis.getBucket(RedisKey.couponStatus(template)).set(RedisKey.STATUS_ACTIVE);
    }

    String payload(long template, String id) {
        return redis.<String, String>getMap(RedisKey.couponClaimPayloads(template)).get(id);
    }

    void expireLease(long template, String id) {
        var due = redis.<String>getScoredSortedSet(RedisKey.couponClaimsDue(template));
        if (due.getScore(id) == null) { throw new IllegalStateException("No pending claim to expire"); }
        due.add(0, id);
    }

    long publishDuplicate(String topic, String key, String payload) throws Exception {
        return duplicates.send(new ProducerRecord<>(topic, 0, key, payload)).get(10, TimeUnit.SECONDS).offset();
    }

    record Snapshot(String token, boolean rollback, boolean payloadPresent, boolean pending, String stock, int userClaims,
                    long rows, long issuedId, int received, long logEnd, long committed) { }

    Snapshot snapshot(long template, long user, long id, String topic, String group) throws Exception {
        var partition = new TopicPartition(topic, 0);
        long end = admin.listOffsets(Map.of(partition, OffsetSpec.latest())).all().get(10, TimeUnit.SECONDS).get(partition).offset();
        long committed = committed(group, partition);
        var rows = sql.queryForObject("SELECT COUNT(*),COALESCE(MAX(id),0) FROM user_coupon WHERE template_id=? AND user_id=?",
                (row, ignored) -> new long[] { row.getLong(1), row.getLong(2) }, template, user);
        var received = sql.queryForObject("SELECT received FROM coupon_template WHERE id=?", Integer.class, template);
        RMap<String, String> counts = redis.getMap(RedisKey.couponClaimHash(template));
        String decimal = Long.toString(id);
        return new Snapshot(redis.<String>getBucket(RedisKey.couponClaimToken(template, id)).get(),
                redis.getBucket(RedisKey.couponRollbackGuard(template, id)).isExists(), payload(template, decimal) != null,
                redis.<String>getScoredSortedSet(RedisKey.couponClaimsDue(template)).getScore(decimal) != null,
                redis.<String>getBucket(RedisKey.couponStock(template)).get(), Integer.parseInt(counts.getOrDefault(Long.toString(user), "0")),
                rows[0], rows[1], received, end, committed);
    }

    private long committed(String group, TopicPartition partition) throws Exception {
        try {
            var offset = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS).get(partition);
            return offset == null ? -1 : offset.offset();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof GroupIdNotFoundException) { return -1; }
            throw e;
        }
    }

    void cleanup(long template, long user, long id, String topic, String group) throws Exception {
        try {
            if (templates.remove(template)) {
                try {
                    sql.update("DELETE FROM user_coupon WHERE template_id=? AND user_id=?", template, user);
                    sql.update("DELETE FROM coupon_template WHERE id=?", template);
                } finally {
                    cleanupRedis(template, user, id);
                }
            }
        } finally {
            if (topics.remove(topic)) {
                try {
                    admin.deleteConsumerGroups(List.of(group)).all().get(15, TimeUnit.SECONDS);
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof GroupIdNotFoundException)) { throw e; }
                } finally {
                    admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
                }
            }
        }
    }

    private void cleanupRedis(long template, long user, long id) {
        var keys = new ArrayList<>(List.of(RedisKey.couponStock(template), RedisKey.couponStatus(template),
                RedisKey.couponClaimHash(template), RedisKey.couponClaimPayloads(template), RedisKey.couponClaimsDue(template),
                RedisKey.couponClaimRevision(template), RedisKey.couponTemplateCache(template),
                RedisKey.userUnusedCouponZSet(user), RedisKey.userUnusedCouponEpoch(user)));
        String revision = redis.<String>getBucket(RedisKey.couponClaimRevision(template)).get();
        long couponId = id != 0 ? id : revision == null ? 0 : Long.parseLong(revision);
        if (couponId != 0) {
            keys.add(RedisKey.couponClaimToken(template, couponId));
            keys.add(RedisKey.couponRollbackGuard(template, couponId));
        }
        redis.getKeys().delete(keys.toArray(String[]::new));
    }

    @Override
    public void close() {
        try (admin; duplicates) {
            redis.shutdown();
        }
    }
}
