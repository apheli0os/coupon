package com.mall.order.drill;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.JwtUtil;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfEnvironmentVariable(named = "MALL_SQL_BASELINE", matches = "1")
class MysqlOrderBaselineTest {

    private static final String OPTIONS = "?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=Asia/Shanghai&preserveInstants=false";
    private final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
    private final String schema = System.getenv("MALL_BASELINE_SCHEMA");
    private final String url = "jdbc:mysql://127.0.0.1:" + Integer.parseInt(System.getenv("MALL_BASELINE_PORT")) + "/";
    private final String password = System.getenv("MALL_BASELINE_DB_PASSWORD");
    private final JwtUtil jwt = new JwtUtil(System.getenv("MALL_BASELINE_JWT"), 7200);
    private final IdGenerator ids = new IdGenerator(2L, 1L);
    private final Map<Integer, Boolean> ledgers = new java.util.concurrent.ConcurrentHashMap<>();
    private JdbcTemplate db;
    private TransactionTemplate tx;

    @Test
    void compareSynchronousPlacementWithAndWithoutDurableReceipts() throws Exception {
        assertTrue(schema.matches("mall_baseline_[a-f0-9]{32}"));
        var control = new JdbcTemplate(new DriverManagerDataSource(url + "mysql" + OPTIONS, "root", password));
        control.execute("CREATE DATABASE " + schema);
        try {
            runBenchmark();
        } finally {
            control.execute("DROP DATABASE " + schema);
        }
    }

    private void runBenchmark() throws Exception {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url + schema + OPTIONS);
        config.setUsername("root");
        config.setPassword(password);
        config.setMaximumPoolSize(20);
        config.setMinimumIdle(4);
        try (var pool = new HikariDataSource(config)) {
            db = new JdbcTemplate(pool);
            tx = new TransactionTemplate(new DataSourceTransactionManager(pool));
            db.execute("CREATE TABLE inventory (activity_id BIGINT PRIMARY KEY, remaining INT NOT NULL, sold INT NOT NULL," +
                    " start_time DATETIME NOT NULL, end_time DATETIME NOT NULL, CHECK(remaining>=0)) ENGINE=InnoDB");
            db.execute("CREATE TABLE orders LIKE mall_order.seckill_order");
            db.execute("ALTER TABLE orders ADD request_id VARBINARY(64) NULL," +
                    " ADD UNIQUE KEY uk_req(activity_id,user_id,request_id)");
            db.execute("CREATE TABLE receipts LIKE mall_seckill.seckill_admission_receipt");
            verifyBusinessRules();
            var http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 512);
            var workers = Executors.newFixedThreadPool(32);
            http.setExecutor(workers);
            http.createContext("/", this::handle);
            http.start();
            try {
                runStages(http.getAddress().getPort());
            } finally {
                http.stop(0);
                workers.shutdownNow();
            }
        }
    }

    private void verifyBusinessRules() {
        prepare(1, 1, true);
        String original = buy(1, 1, "original");
        assertEquals(original, buy(1, 1, "original"));
        assertEquals(2005, assertThrows(Rejection.class, () -> buy(1, 1, "different")).code);
        assertEquals(2004, assertThrows(Rejection.class, () -> buy(1, 2, "other")).code);
        assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM orders WHERE activity_id=1", Integer.class));
        assertEquals(0, db.queryForObject("SELECT remaining FROM inventory WHERE activity_id=1", Integer.class));
    }

    private void prepare(int stage, int stock, boolean ledger) {
        ledgers.put(stage, ledger);
        db.update("INSERT INTO inventory VALUES(?,?,0,NOW()-INTERVAL 1 MINUTE,NOW()+INTERVAL 2 HOUR)", stage, stock);
    }

    private String buy(int stage, long user, String key) {
        if (!ledgers.containsKey(stage)) throw new Rejection(2001);
        String id = ids.nextIdStr();
        try {
            return tx.execute(status -> {
                db.update("""
                        INSERT INTO orders(order_id,user_id,activity_id,product_code,product_name,seckill_price,quantity,
                        total_amount,pay_amount,status,create_time,event_flags,request_id)
                        VALUES(?,?,?,'BENCH','Benchmark item',1,1,1,1,0,NOW(),0,?)
                        """, id, user, stage, key);
                if (db.update("UPDATE inventory SET remaining=remaining-1,sold=sold+1 WHERE activity_id=? AND remaining>0" +
                        " AND NOW() BETWEEN start_time AND end_time", stage) != 1) throw new Rejection(2004);
                if (ledgers.get(stage)) {
                    db.update("INSERT INTO receipts(order_id,activity_id,user_id,request_key,payload,retry_at) VALUES(?,?,?,?,?,NULL)",
                            id, stage, user, key, payload(stage, user, id));
                }
                return id;
            });
        } catch (DuplicateKeyException conflict) {
            if (key != null) {
                List<String> existing = db.queryForList("SELECT order_id FROM orders WHERE activity_id=? AND user_id=? AND request_id=?",
                        String.class, stage, user, key);
                if (!existing.isEmpty()) return existing.get(0);
            }
            throw new Rejection(2005);
        }
    }

    private String payload(int stage, long user, String orderId) {
        var m = new SeckillOrderMessage();
        m.setOrderId(orderId);
        m.setActivityId((long) stage);
        m.setUserId(user);
        m.setProductCode("BENCH");
        m.setProductName("Benchmark item");
        m.setSeckillPrice(BigDecimal.ONE);
        m.setQuantity(1);
        m.setStockBucket(0);
        m.setCreateTime(LocalDateTime.now());
        m.setProducerSendMillis(System.currentTimeMillis());
        m.setReservationTracked(true);
        try {
            return json.writeValueAsString(m);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private void handle(HttpExchange exchange) throws IOException {
        int code = 0;
        Object value = null;
        int http = 200;
        try {
            String[] path = exchange.getRequestURI().getPath().split("/");
            Long user = jwt.parseUserId(exchange.getRequestHeaders().getFirst("Authorization"));
            if (user == null) throw new Rejection(401);
            if (path.length == 5 && path[2].equals("seckill") && path[4].equals("buy") && exchange.getRequestMethod().equals("POST")) {
                value = buy(Integer.parseInt(path[3]), user, exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            } else if (path.length == 4 && path[2].equals("orders") && exchange.getRequestMethod().equals("GET")) {
                var rows = db.queryForList("SELECT order_id AS orderId,user_id AS userId,activity_id AS activityId,product_code AS productCode," +
                        "product_name AS productName,seckill_price AS seckillPrice,quantity,total_amount AS totalAmount,coupon_id AS couponId," +
                        "discount_amount AS discountAmount,pay_amount AS payAmount,status,create_time AS createTime,pay_time AS payTime" +
                        " FROM orders WHERE order_id=? AND user_id=?", path[3], user);
                if (rows.isEmpty()) throw new Rejection(3001);
                value = rows.get(0);
            } else if (path.length == 3 && path[1].equals("stage") && user == 1L) {
                value = db.queryForObject("SELECT COUNT(*) FROM orders WHERE activity_id=?", Long.class, Integer.parseInt(path[2]));
            } else {
                throw new Rejection(404);
            }
        } catch (Rejection rejected) {
            code = rejected.code;
            if (code == 401 || code == 404) http = code;
        } catch (RuntimeException failure) {
            code = 500;
            http = 500;
        }
        var response = json.createObjectNode().put("code", code);
        response.set("data", json.valueToTree(value));
        byte[] bytes = json.writeValueAsBytes(response);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(http, bytes.length);
        try (var body = exchange.getResponseBody()) {
            body.write(bytes);
        } finally {
            exchange.close();
        }
    }

    private void runStages(int port) throws Exception {
        int rate = Integer.parseInt(System.getenv("MALL_BASELINE_RATE"));
        int seconds = Integer.parseInt(System.getenv("MALL_BASELINE_SECONDS"));
        int rounds = Integer.parseInt(System.getenv("MALL_BASELINE_ROUNDS"));
        var report = json.createObjectNode();
        report.set("database", json.valueToTree(db.queryForMap("""
                SELECT VERSION() AS version,@@innodb_flush_log_at_trx_commit AS flush_log_at_commit,
                  @@log_bin AS binlog,@@innodb_doublewrite AS doublewrite,@@innodb_buffer_pool_size AS buffer_pool_bytes
                """)));
        var results = report.putArray("stages");
        int stageId = 2;
        for (int round = 0; round <= rounds; round++) {
            for (boolean ledger : round % 2 == 0 ? List.of(false, true) : List.of(true, false)) {
                int rps = round == 0 ? Math.min(rate, 100) : rate;
                int length = round == 0 ? 8 : seconds;
                results.add(stage(port, stageId++, rps, length, ledger, round));
            }
        }
        report.put("completedUtc", java.time.Instant.now().toString());
        json.writerWithDefaultPrettyPrinter().writeValue(Path.of(System.getenv("MALL_BASELINE_RESULT")).toFile(), report);
    }

    private ObjectNode stage(int port, int stage, int rate, int seconds, boolean ledger, int round) throws Exception {
        int stock = rate * seconds + 300;
        prepare(stage, stock, ledger);
        var before = counters();
        Path output = Files.createTempFile(Path.of(System.getenv("MALL_BASELINE_SCRATCH")), "stage-", ".json");
        var node = new ProcessBuilder("node", System.getenv("MALL_BASELINE_DRIVER"), String.valueOf(port), String.valueOf(stage),
                String.valueOf(rate), String.valueOf(seconds), output.toString()).inheritIO().start();
        try {
            assertTrue(node.waitFor(seconds + 90L, TimeUnit.SECONDS));
            assertEquals(0, node.exitValue());
            ObjectNode result = (ObjectNode) json.readTree(output.toFile());
            var after = counters();
            var deltas = result.putObject("globalInnoDbCountersDelta");
            after.forEach((name, count) -> deltas.put(name, count - before.get(name)));
            JsonNode witnesses = result.remove("witnesses");
            var rows = db.queryForList("SELECT order_id,user_id FROM orders WHERE activity_id=?", stage);
            for (var row : rows) {
                assertEquals(row.get("order_id").toString(), witnesses.path(row.get("user_id").toString()).asText());
            }
            assertEquals(witnesses.size(), rows.size());
            int remaining = Optional.ofNullable(db.queryForObject("SELECT remaining FROM inventory WHERE activity_id=?", Integer.class, stage))
                    .orElseThrow();
            assertEquals(stock, remaining + rows.size());
            assertEquals(rows.size(), db.queryForObject("SELECT sold FROM inventory WHERE activity_id=?", Integer.class, stage));
            int count = db.queryForObject("SELECT COUNT(*) FROM receipts WHERE activity_id=?", Integer.class, stage);
            assertEquals(ledger ? rows.size() : 0, count);
            int mismatches = db.queryForObject("SELECT COUNT(*) FROM receipts r LEFT JOIN orders o ON o.order_id=r.order_id" +
                    " AND o.activity_id=r.activity_id AND o.user_id=r.user_id WHERE r.activity_id=? AND o.order_id IS NULL", Integer.class, stage);
            assertEquals(0, mismatches);
            assertFalse(result.path("memory_stopped").asBoolean());
            result.put("round", round).put("mode", ledger ? "MYSQL_WITH_RECEIPT" : "MYSQL_ORDER_ONLY")
                    .put("initialStock", stock).put("stockRemaining", remaining).put("receipts", count).put("matchedAcceptedOrders", rows.size());
            return result;
        } finally {
            if (node.isAlive()) node.destroyForcibly();
            Files.deleteIfExists(output);
        }
    }

    private Map<String, Long> counters() {
        var stats = new HashMap<String, Long>();
        var names = List.of("Innodb_row_lock_waits", "Innodb_row_lock_time", "Innodb_os_log_written", "Innodb_data_written", "Innodb_rows_inserted");
        for (var row : db.queryForList("SHOW GLOBAL STATUS WHERE Variable_name IN ('" + String.join("','", names) + "')")) {
            stats.put(row.get("Variable_name").toString(), Long.parseLong(row.get("Value").toString()));
        }
        assertEquals(names.size(), stats.size());
        return stats;
    }

    private static final class Rejection extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final int code;

        Rejection(int code) {
            this.code = code;
        }
    }
}
