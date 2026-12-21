package com.mall.order.drill;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.domain.dto.LocalPayment.State;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.OrderSnapshotWriter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.mybatis.spring.SqlSessionFactoryBean;
import org.mybatis.spring.SqlSessionTemplate;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfEnvironmentVariable(named = "MALL_SHARD_DRILL_PORT", matches = "[0-9]+")
class OrderShardAcceptanceTest {

    private static final String BASE = "seckill_order_";
    private static final String EXPANDED = "seckill_order_v2_";
    private static final String ROLLBACK = "seckill_order_rollback_";
    private final String baseUrl = "jdbc:mysql://127.0.0.1:" + Integer.parseInt(System.getenv("MALL_SHARD_DRILL_PORT")) + "/";
    private final String options = "?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=UTC";
    private final String password = System.getenv("MALL_SHARD_DRILL_SECRET");
    private final JdbcTemplate admin = new JdbcTemplate(dataSource("mysql", "root"));
    private final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
    private final Map<String, Object> evidence = new LinkedHashMap<>();

    @Test
    void routesExportsAndReversesAQuiescedExpansion() throws Exception {
        assertTrue(password.matches("[a-f0-9]{32}"));
        assertEquals(password, admin.queryForObject("SELECT nonce FROM mall_shard_drill.guard", String.class));
        users();
        seed();
        try (Router original = connect(false, "drill_v1")) {
            proveRoutes(original);
            proveOutboxCursor(original);
            provePayment(original);
            proveSnapshot(original);
            lock("drill_v1");
        }
        long cutoverStart = System.nanoTime();
        assertFrozen("drill_v1");
        var originalRows = rows(BASE, 4);
        copy(BASE, 4, EXPANDED, 8);
        assertEquals(originalRows, rows(EXPANDED, 8));
        unlock("drill_v2");
        try (Router expanded = connect(true, "drill_v2")) {
            assertNotNull(expanded.orders.findOwned("shard-proof", 13L));
            assertEquals(1, expanded.orders.cancel("cutover-write", 27L));
            evidence.put("cutoverToFirstWriteMs", (System.nanoTime() - cutoverStart) / 1_000_000);
            assertEquals(2, expanded.orders.findOwned("cutover-write", 27L).getStatus());
            lock("drill_v2");
        }
        long rollbackStart = System.nanoTime();
        assertFrozen("drill_v2");
        var latestRows = rows(EXPANDED, 8);
        assertFalse(originalRows.equals(latestRows));
        copy(EXPANDED, 8, ROLLBACK, 4);
        assertEquals(latestRows, rows(ROLLBACK, 4));
        renameRollbackTables();
        assertEquals(latestRows, rows(BASE, 4));
        unlock("drill_v1");
        try (Router restored = connect(false, "drill_v1")) {
            assertEquals(2, restored.orders.findOwned("cutover-write", 27L).getStatus());
            assertEquals(State.REFUNDED, restored.payments.detail("shard-proof", 13L).state());
            assertEquals(1, restored.orders.cancel("rollback-write", 19L));
            evidence.put("rollbackToFirstWriteMs", (System.nanoTime() - rollbackStart) / 1_000_000);
        }
        evidence.put("rowsComparedWithEveryColumn", latestRows.size());
        evidence.put("writeDuringNewRoutingRecovered", true);
        evidence.put("expandedPhysicalTables", 16);
        evidence.put("fencedInactiveWriterAccounts", 2);
        json.writerWithDefaultPrettyPrinter().writeValue(Path.of(System.getenv("MALL_SHARD_DRILL_RESULT")).toFile(), evidence);
    }

    private DriverManagerDataSource dataSource(String schema, String user) {
        return new DriverManagerDataSource(baseUrl + schema + options, user, password);
    }

    private void users() {
        for (String name : List.of("drill_v1", "drill_v2")) {
            admin.execute("CREATE USER '" + name + "'@'%' IDENTIFIED BY '" + password + "'");
            for (int db = 0; db < 2; db++) {
                admin.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON mall_order_" + db + ".* TO '" + name + "'@'%'");
            }
        }
        lock("drill_v2");
    }

    private void lock(String name) {
        admin.execute("ALTER USER '" + name + "'@'%' ACCOUNT LOCK");
    }

    private void unlock(String name) {
        admin.execute("ALTER USER '" + name + "'@'%' ACCOUNT UNLOCK");
    }

    private void assertFrozen(String user) {
        assertEquals(0, admin.queryForObject("SELECT COUNT(*) FROM information_schema.processlist WHERE user=?", Integer.class, user));
        var failure = assertThrows(SQLException.class, () -> {
            try (var ignored = dataSource("mall_order_0", user).getConnection()) {
                throw new AssertionError("Retired application account still accepts connections");
            }
        });
        assertEquals(3118, failure.getErrorCode());
    }

    private void seed() {
        for (int db = 0; db < 2; db++) {
            for (int table = 0; table < 4; table++) {
                var batch = new ArrayList<Object[]>();
                for (int i = 0; i < 513; i++) {
                    if (db == i / 4 % 2 && table == i % 4) {
                        batch.add(new Object[]{"snap-%04d".formatted(i), 10000 + i, i, "before-" + i});
                    }
                }
                admin.batchUpdate("INSERT INTO mall_order_" + db + "." + BASE + table +
                        "(order_id,user_id,activity_id,product_name,seckill_price,total_amount,status,event_flags,create_time)" +
                        " VALUES(?,?,?,?,17,17,1,1,'2036-01-01')", batch);
            }
        }
        insert("shard-proof", 13);
        insert("cutover-write", 27);
        insert("rollback-write", 19);
    }

    private void insert(String order, long user) {
        String table = "mall_order_" + (user / 4 % 2) + "." + BASE + (user % 4);
        admin.update("INSERT INTO " + table + "(order_id,user_id,activity_id,seckill_price,total_amount,status,create_time)" +
                " VALUES(?,?,1000,17,17,0,NOW())", order, user);
    }

    private void proveRoutes(Router router) {
        Logger logger = (Logger) LoggerFactory.getLogger("ShardingSphere-SQL");
        var capture = new ListAppender<ILoggingEvent>();
        capture.start();
        logger.addAppender(capture);
        try {
            assertNotNull(router.orders.findOwned("shard-proof", 13L));
            evidence.put("ownedDetailPhysicalSql", onlyUserShard(capture));
            var rollback = new TransactionTemplate(router.context.getBean(DataSourceTransactionManager.class));
            rollback.executeWithoutResult(tx -> {
                capture.list.clear();
                assertEquals("shard-proof", router.orders.lockOwnedForPayment("shard-proof", 13));
                evidence.put("ownedPaymentLockPhysicalSql", onlyUserShard(capture));
                assertEquals(1, router.orders.applyCoupon("shard-proof", 13L, 77L, BigDecimal.ZERO, new BigDecimal("17.00")));
                evidence.put("ownedCouponPhysicalSql", onlyUserShard(capture));
                assertEquals(1, router.orders.pay("shard-proof", 13));
                evidence.put("ownedPaymentPhysicalSql", onlyUserShard(capture));
                tx.setRollbackOnly();
            });
            rollback.executeWithoutResult(tx -> {
                capture.list.clear();
                assertEquals(1, router.orders.cancel("shard-proof", 13));
                evidence.put("ownedCancellationPhysicalSql", onlyUserShard(capture));
                tx.setRollbackOnly();
            });
            assertNull(router.orders.findOwned("shard-proof", 14L));
            assertEquals(0, router.orders.cancel("shard-proof", 14L));
        } finally {
            logger.detachAppender(capture);
            capture.stop();
        }
    }

    private void proveOutboxCursor(Router router) {
        var orders = router.orders;
        var first = orders.pendingEvents(1, null, null, 256);
        var through = orders.lastPendingOrder(1);
        assertEquals("snap-0512", through);
        assertEquals(256, first.size());
        var second = orders.pendingEvents(1, first.get(255).getOrderId(), through, 256);
        assertEquals(256, second.size());
        var tail = orders.pendingEvents(1, second.get(255).getOrderId(), through, 256);
        assertEquals(1, tail.size());
        var scanned = new ArrayList<String>();
        for (var page : List.of(first, second, tail)) {
            page.stream().map(SeckillOrder::getOrderId).forEach(scanned::add);
        }
        for (int i = 0; i < 513; i++) {
            assertEquals("snap-%04d".formatted(i), scanned.get(i));
        }
        evidence.put("pendingEventRowsAcrossShards", scanned.size());
    }

    private static String onlyUserShard(ListAppender<ILoggingEvent> captured) {
        var actual = captured.list.stream().map(ILoggingEvent::getFormattedMessage)
                .filter(text -> text.startsWith("Actual SQL:")).toList();
        captured.list.clear();
        assertEquals(1, actual.size(), actual.toString());
        assertTrue(actual.get(0).contains("ds1") && actual.get(0).contains("seckill_order_1"), actual.toString());
        return actual.get(0);
    }

    private void provePayment(Router router) {
        var channel = router.context.getBean(LocalPaymentTransactions.class);
        BigDecimal amount = new BigDecimal("17.00");
        channel.capture(13, "shard-proof", amount);
        assertEquals("MISSING_MERCHANT", router.payments.statement(13, "", 1).records().get(0).result());
        assertEquals(State.PAID, channel.apply(13, "shard-proof", Event.CAPTURE, amount).state());
        assertEquals(State.PAID, channel.apply(13, "shard-proof", Event.CAPTURE, amount).state());
        channel.requestRefund(13, "shard-proof");
        channel.refundAtChannel(13, "shard-proof", null);
        assertEquals(State.REFUNDED, router.payments.deliver(13, "shard-proof").state());
        assertEquals(State.REFUNDED, router.payments.refund("shard-proof", 13).state());
        var closed = router.payments.statement(13, "", 1).records().get(0);
        assertEquals("MATCH", closed.result());
        evidence.put("refundedPayment", closed);
    }

    private void proveSnapshot(Router router) throws IOException {
        var bytes = new ByteArrayOutputStream() {
            private int records;

            @Override
            public void write(int value) {
                super.write(value);
                if (value == '\n' && ++records == 256) {
                    admin.update("UPDATE mall_order_0.seckill_order_0 SET product_name='changed-db0' WHERE order_id='snap-0000'");
                    admin.update("UPDATE mall_order_1.seckill_order_0 SET product_name='changed-db1' WHERE order_id='snap-0004'");
                    admin.update("INSERT INTO mall_order_1.seckill_order_1 " +
                            "(order_id,user_id,activity_id,product_name,seckill_price,total_amount,status,create_time)" +
                            " VALUES('snap-0999',13,9999,'added',17,17,1,'2036-01-01')");
                }
            }
        };
        var from = java.time.LocalDate.of(2036, 1, 1).atStartOfDay();
        router.context.getBean(OrderSnapshotWriter.class).write(1, from, from.plusDays(1), bytes);
        var lines = bytes.toString(StandardCharsets.UTF_8).lines().toList();
        assertEquals(513, lines.size());
        for (int index = 0; index < lines.size(); index++) {
            JsonNode row = json.readTree(lines.get(index));
            assertEquals("snap-%04d".formatted(512 - index), row.get("orderId").asText());
            assertEquals("before-" + (512 - index), row.get("productName").asText());
        }
        evidence.put("exportShards", 8);
        evidence.put("snapshotRowsMatched", lines.size());
        evidence.put("rowsChangedAfterFirstPage", 3);
    }

    private Map<String, Map<String, Object>> rows(String prefix, int count) {
        var result = new TreeMap<String, Map<String, Object>>();
        for (int db = 0; db < 2; db++) {
            for (int i = 0; i < count; i++) {
                var shard = admin.queryForList("SELECT * FROM mall_order_" + db + "." + prefix + i);
                for (var row : shard) {
                    long user = ((Number) row.get("user_id")).longValue();
                    assertEquals(db, user / 4 % 2);
                    assertEquals(i, count == 8 ? user % 4 + 4 * (user / 8 % 2) : user % 4);
                    assertNull(result.put(row.get("order_id").toString(), row));
                }
            }
        }
        return result;
    }

    private void copy(String source, int oldCount, String dest, int newCount) {
        var columns = admin.queryForList("SELECT COLUMN_NAME FROM information_schema.columns WHERE table_schema='mall_order_0'" +
                " AND table_name='seckill_order_0' AND generation_expression='' ORDER BY ordinal_position", String.class);
        assertTrue(columns.contains("event_flags"));
        String writable = columns.stream().map(column -> "`" + column + "`").collect(Collectors.joining(","));
        String route = newCount == 8 ? "MOD(user_id,4) + 4*MOD(user_id DIV 8,2)" : "MOD(user_id,4)";
        for (int db = 0; db < 2; db++) {
            String schema = "mall_order_" + db + ".";
            for (int i = 0; i < newCount; i++) {
                String target = schema + dest + i;
                admin.execute("CREATE TABLE " + target + " LIKE " + schema + source + (i % oldCount));
                for (int old = i % 4; old < oldCount; old += 4) {
                    admin.update("INSERT INTO " + target + "(" + writable + ") SELECT " + writable + " FROM " + schema + source + old +
                            " WHERE " + route + "=?", i);
                }
            }
        }
    }

    private void renameRollbackTables() {
        var pairs = new ArrayList<String>();
        for (int db = 0; db < 2; db++) {
            String schema = "mall_order_" + db + ".";
            for (int i = 0; i < 4; i++) {
                pairs.add(schema + BASE + i + " TO " + schema + "before_rollback_" + i);
                pairs.add(schema + ROLLBACK + i + " TO " + schema + BASE + i);
            }
        }
        admin.execute("RENAME TABLE " + String.join(",", pairs));
    }

    private Router connect(boolean expanded, String user) throws Exception {
        String resource;
        try (var stream = getClass().getResourceAsStream("/sharding.yaml")) {
            assertNotNull(stream);
            resource = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
        String yaml = resource.replace("127.0.0.1:3306", "127.0.0.1:" + System.getenv("MALL_SHARD_DRILL_PORT"))
                .replace("username: root", "username: " + user).replace("password: root123456", "password: " + password)
                .replace("maximumPoolSize: 20", "maximumPoolSize: 3\n    minimumIdle: 0").replace("sql-show: false", "sql-show: true");
        if (expanded) {
            yaml = yaml.replace("seckill_order_${0..3}", "seckill_order_v2_${0..7}")
                    .replace("seckill_order_${Math.floorMod(user_id.longValue(), 4)}",
                            "seckill_order_v2_${user_id.longValue() % 4 + 4 * (user_id.intdiv(8).longValue() % 2)}");
        }
        var sharded = (ShardingSphereDataSource) YamlShardingSphereDataSourceFactory.createDataSource(yaml.getBytes(StandardCharsets.UTF_8));
        return new Router(sharded, json);
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    static class Transactions {
    }

    static final class Router implements AutoCloseable {
        final AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        final SeckillOrderMapper orders;
        final LocalPayments payments;
        private final ShardingSphereDataSource source;

        Router(ShardingSphereDataSource source, ObjectMapper json) throws Exception {
            this.source = source;
            context.getEnvironment().setActiveProfiles("sharding");
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource(
                    "payment-read-test", Map.of("mall.order.payment.combined-read", "true")));
            context.registerBean(MeterRegistry.class, SimpleMeterRegistry::new);
            var config = new org.apache.ibatis.session.Configuration();
            config.setMapUnderscoreToCamelCase(true);
            config.addMapper(SeckillOrderMapper.class);
            config.addMapper(LocalPaymentMapper.class);
            var factory = new SqlSessionFactoryBean();
            factory.setDataSource(source);
            factory.setConfiguration(config);
            SqlSessionFactory sessions = factory.getObject();
            assertNotNull(sessions);
            var session = new SqlSessionTemplate(sessions);
            orders = session.getMapper(SeckillOrderMapper.class);
            context.getBeanFactory().registerSingleton("dataSource", (DataSource) source);
            context.getBeanFactory().registerSingleton("transactionManager", new DataSourceTransactionManager(source));
            context.getBeanFactory().registerSingleton("orders", orders);
            context.getBeanFactory().registerSingleton("ledger", session.getMapper(LocalPaymentMapper.class));
            context.getBeanFactory().registerSingleton("session", session);
            context.getBeanFactory().registerSingleton("json", json);
            context.register(Transactions.class, LocalPayments.class, LocalPaymentTransactions.class, OrderSnapshotWriter.class);
            context.refresh();
            assertEquals(0.0, context.getBean(MeterRegistry.class)
                    .get("mall.order.payment.combined_payment_read").gauge().value());
            payments = context.getBean(LocalPayments.class);
        }

        @Override
        public void close() throws Exception {
            context.close();
            source.close();
        }
    }
}
