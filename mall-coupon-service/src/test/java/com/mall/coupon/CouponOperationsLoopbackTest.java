package com.mall.coupon;

import com.mall.common.cache.ConditionalCacheWrites;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.util.JwtUtil;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.service.impl.CouponIssueHttpFixture;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = CouponServiceApplication.class, properties = {
        "spring.config.location=classpath:/application.yml",
        "logging.level.com.mall.coupon.CouponWalletReadFixture=INFO",
        "logging.pattern.console=%logger %msg%n"
})
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@ActiveProfiles("local")
@EnabledIfEnvironmentVariable(named = "COUPON_PROBE_BROKER_ID", matches = "[A-Za-z0-9_-]{22}")
class CouponOperationsLoopbackTest {
    private static final String MARKER = "mall:coupon:probe:owner";

    @Autowired
    private ApplicationContext context;

    private static int port(String name) {
        int value = Integer.parseInt(Objects.requireNonNull(System.getenv(name)));
        if (value < 1024 || value > 65535) {
            throw new IllegalArgumentException("Loopback port required");
        }
        return value;
    }

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry registry) throws Exception {
        String proof = Objects.requireNonNull(System.getenv("COUPON_PROBE_RUN_ID"));
        assertTrue(proof.matches("[a-f0-9]{32}") && proof.equals(System.getProperty("coupon.probe.run")));
        int redisPort = port("COUPON_PROBE_REDIS_PORT");
        String redisSecret = Objects.requireNonNull(System.getenv("COUPON_PROBE_REDIS_SECRET"));
        verifyRedis(redisPort, redisSecret, proof);
        var port = port("COUPON_ISSUE_MYSQL_PORT");
        String schema = "jdbc:mysql://127.0.0.1:" + port + "/coupon_probe?serverTimezone=Asia/Shanghai"
                + "&allowPublicKeyRetrieval=true&useSSL=false&connectTimeout=3000&socketTimeout=8000";
        String password = Objects.requireNonNull(System.getenv("COUPON_ISSUE_MYSQL_PASSWORD"));
        var db = new JdbcTemplate(new DriverManagerDataSource(schema, "coupon_probe", password));
        assertEquals(System.getenv("COUPON_ISSUE_MYSQL_ID"), db.queryForObject("SELECT @@server_uuid", String.class));
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()", Integer.class));
        String kafka = "127.0.0.1:" + port("COUPON_PROBE_BROKER_PORT");
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka))) {
            assertEquals(System.getenv("COUPON_PROBE_BROKER_ID"), admin.describeCluster().clusterId().get(15, TimeUnit.SECONDS));
            var brokers = admin.describeCluster().nodes().get(5, TimeUnit.SECONDS);
            assertEquals(List.of(kafka), brokers.stream().map(node -> node.host() + ":" + node.port()).toList());
            assertTrue(admin.listTopics().names().get(5, TimeUnit.SECONDS).isEmpty());
        }
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("spring.flyway.url", () -> schema);
        registry.add("spring.flyway.user", () -> "coupon_probe");
        registry.add("spring.flyway.password", () -> password);
        registry.add("spring.flyway.default-schema", () -> "coupon_probe");
        registry.add("spring.flyway.schemas", () -> "coupon_probe");
        registry.add("spring.flyway.baseline-on-migrate", () -> "false");
        registry.add("spring.cloud.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.config.enabled", () -> "false");
        registry.add("spring.cloud.sentinel.enabled", () -> "false");
        registry.add("spring.cloud.sentinel.eager", () -> "false");
        registry.add("mall.kafka.topic.partitions", () -> "1");
        registry.add("mall.kafka.refund.partitions", () -> "1");
        registry.add("mall.kafka.refund.concurrency", () -> "1");
        registry.add("spring.kafka.listener.concurrency", () -> "1");
        registry.add("spring.datasource.url", () -> schema);
        registry.add("spring.datasource.hikari.jdbc-url", () -> schema);
        registry.add("spring.datasource.username", () -> "coupon_probe");
        registry.add("spring.datasource.password", () -> password);
        registry.add("spring.datasource.hikari.minimum-idle", () -> 1);
        registry.add("spring.datasource.hikari.maximum-pool-size", () -> 8);
        registry.add("spring.data.redis.host", () -> "127.0.0.1");
        registry.add("spring.data.redis.port", () -> redisPort);
        registry.add("spring.data.redis.database", () -> 13);
        registry.add("spring.data.redis.password", () -> redisSecret);
        registry.add("spring.kafka.bootstrap-servers", () -> kafka);
        registry.add("spring.kafka.consumer.bootstrap-servers", () -> kafka);
        registry.add("spring.kafka.producer.bootstrap-servers", () -> kafka);
        registry.add("mall.demo.admin-key", () -> "loopback-admin-verification");
    }

    private static void verifyRedis(int port, String secret, String proof) throws IOException {
        assertTrue(secret.matches("[a-f0-9]{40}"));
        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 3000);
            socket.setSoTimeout(3000);
            var commands = "AUTH " + secret + "\r\nSELECT 13\r\nGET " + MARKER + "\r\n";
            socket.getOutputStream().write(commands.getBytes(StandardCharsets.US_ASCII));
            var replies = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            assertTrue("+OK".equals(replies.readLine()));
            assertTrue("+OK".equals(replies.readLine()));
            assertTrue(("$" + proof.length()).equals(replies.readLine()));
            assertTrue(proof.equals(replies.readLine()));
        }
    }

    @BeforeEach
    void verifyManagedTargets() {
        var jdbc = context.getBean(JdbcTemplate.class);
        assertEquals(System.getenv("COUPON_ISSUE_MYSQL_ID") + ":coupon_probe",
                jdbc.queryForObject("SELECT CONCAT(@@server_uuid,':',DATABASE())", String.class));
        var marker = System.getenv("COUPON_PROBE_RUN_ID");
        assertTrue(marker.equals(context.getBean(StringRedisTemplate.class).opsForValue().get(MARKER)));
        assertTrue(marker.equals(context.getBean(RedissonClient.class).getBucket(MARKER, StringCodec.INSTANCE).get()));
        var kafka = "127.0.0.1:" + port("COUPON_PROBE_BROKER_PORT");
        var producer = context.getBean(ProducerFactory.class).getConfigurationProperties();
        var consumer = context.getBean(ConsumerFactory.class).getConfigurationProperties();
        for (var target : List.of(producer, consumer)) {
            Object servers = target.get("bootstrap.servers");
            assertTrue(kafka.equals(servers) || List.of(kafka).equals(servers));
        }
    }

    @Test
    void sqlRecoveryConfirmsTheCouponWhileItsConsumerIsStopped() throws Exception {
        new CouponIssueHttpFixture(context).recoverWithoutKafkaConsumer("127.0.0.1:" + port("COUPON_PROBE_BROKER_PORT"));
    }

    @Test
    void verifiesPagedWalletReads() throws Exception {
        new CouponWalletReadFixture(context).verify();
    }

    @Test
    void verifiesBothReceiptApisWithoutAClusterOrProductionIdentity() throws Exception {
        var jwt = context.getBean(JwtUtil.class);
        new CouponIssueHttpFixture(context).exercise();
        new CouponStockOperationFixture(context).verify(jwt.generateToken(740021L, "operator", CommonConstant.ROLE_ADMIN),
                jwt.generateToken(740022L, "second", CommonConstant.ROLE_ADMIN));
    }

    @Test
    @SuppressWarnings("unchecked")
    void realRedisRejectsExpiredLoaderTicketsAndReadsTheWinningSnapshot() {
        var writes = context.getBean(ConditionalCacheWrites.class);
        RedisTemplate<String, Object> cache = context.getBean("redisTemplate", RedisTemplate.class);
        String key = RedisKey.couponTemplateCache(789987L);
        var value = new CouponTemplate();
        value.setId(789987L);
        value.setName("first");
        var obsolete = writes.begin(key);
        writes.remove(key);
        var newer = writes.begin(key);
        assertFalse(writes.fill(key, obsolete, value, Duration.ofSeconds(5)));
        assertNull(cache.opsForValue().get(key));
        value.setName("second");
        assertTrue(writes.fill(key, newer, value, Duration.ofSeconds(5)));
        assertFalse(writes.fill(key, newer, value, Duration.ofSeconds(5)));
        assertEquals("second", ((CouponTemplate) cache.opsForValue().get(key)).getName());
        writes.remove(key);
        assertNull(cache.opsForValue().get(key));
    }
}
