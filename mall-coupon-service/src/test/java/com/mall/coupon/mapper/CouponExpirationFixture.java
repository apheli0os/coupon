package com.mall.coupon.mapper;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mall.coupon.domain.model.CouponExpirationCandidate;
import com.mall.coupon.domain.model.CouponExpirationCursor;
import com.mall.coupon.service.CouponService.ExpirationResult;
import com.mall.coupon.service.impl.CouponServiceImpl;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

public final class CouponExpirationFixture {

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(CouponExpirationFixture.class);
    private static final LocalDateTime CUTOFF = LocalDateTime.of(2099, 3, 8, 2, 30);
    private static final LocalDateTime ORIGINAL_UPDATE = CUTOFF.minusDays(1);
    private static final String OLD_UPDATE = "UPDATE user_coupon SET status = 2, update_time = NOW()"
            + " WHERE status = 0 AND expire_time <= ? LIMIT 500";
    private static final Pattern UPDATE_ROUTE = Pattern.compile(
            "Actual SQL: ds([01]) ::: UPDATE user_coupon_([0-3]) SET status = 2, .*user_id IN .* ::: \\[(.*)]");
    private static final Pattern ACTUAL_ROWS = Pattern.compile("actual time=[^)]* rows=(\\d+) loops=1");
    private final List<JdbcTemplate> databases;
    private final DataSource logical;
    private final SqlSessionFactory sessions;
    private final ListAppender<ILoggingEvent> sql;

    private CouponExpirationFixture(List<? extends DataSource> pools, DataSource logical, ListAppender<ILoggingEvent> sql) {
        databases = pools.stream().map(JdbcTemplate::new).toList();
        var configuration = new Configuration(new Environment("expiry", new JdbcTransactionFactory(), logical));
        configuration.addMapper(UserCouponMapper.class);
        sessions = new SqlSessionFactoryBuilder().build(configuration);
        this.logical = logical;
        this.sql = sql;
    }

    public static void verifyMysql(String host, int port, String password, boolean measure) throws Exception {
        String prefix = "jdbc:mysql://" + host + ":" + port + "/";
        String options = "?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&useSSL=false";
        var admin = new JdbcTemplate(new DriverManagerDataSource(prefix + "mysql" + options, "root", password));
        String schema = "coupon_expiry_" + UUID.randomUUID().toString().replace("-", "");
        List<String> created = new ArrayList<>();
        try {
            for (String name : List.of(schema + "_a", schema + "_b", schema + "_single")) {
                admin.execute("CREATE DATABASE " + name);
                created.add(name);
            }
            try (var first = mysqlPool(prefix + created.get(0) + options, password);
                 var second = mysqlPool(prefix + created.get(1) + options, password);
                 var single = mysqlPool(prefix + created.get(2) + options, password)) {
                if (measure) {
                    log.info("Expiration MySQL engine={} JVM={} timezone={}", admin.queryForObject("SELECT VERSION()", String.class),
                            Runtime.version(), java.time.ZoneId.systemDefault());
                }
                verifySharded(List.of(first, second), true, measure);
                createTables(single, List.of("user_coupon"), true);
                var fixture = new CouponExpirationFixture(List.of(single), single, null);
                fixture.verifyDrain(fixture.distributedRows(1001, true), 3, measure, "single-dispersed");
                fixture.verifyDrain(fixture.distributedRows(1001, false), 3, measure, "single-eight-users");
                fixture.verifyRaces();
                fixture.verifyExactWritePairs();
                fixture.verifyRestart();
                if (measure) {
                    fixture.recordSingleMysqlBaseline();
                }
            }
        } finally {
            for (String name : created) {
                admin.execute("DROP DATABASE " + name);
            }
        }
    }

    static void verifySharded(List<HikariDataSource> pools, boolean mysql, boolean recordMysql) throws Exception {
        for (var pool : pools) {
            createTables(pool, IntStream.range(0, 4).mapToObj(i -> "user_coupon_" + i).toList(), mysql);
        }
        String yaml = new ClassPathResource("sharding.yaml").getContentAsString(StandardCharsets.UTF_8);
        byte[] rules = yaml.substring(yaml.indexOf("rules:")).replace("sql-show: false", "sql-show: true")
                .getBytes(StandardCharsets.UTF_8);
        var logger = (Logger) LoggerFactory.getLogger("ShardingSphere-SQL");
        var capture = new ListAppender<ILoggingEvent>();
        capture.start();
        Level oldLevel = logger.getLevel();
        boolean wasAdditive = logger.isAdditive();
        logger.setLevel(Level.INFO);
        logger.setAdditive(false);
        logger.addAppender(capture);
        try (var logical = (ShardingSphereDataSource) YamlShardingSphereDataSourceFactory
                .createDataSource(Map.of("ds0", pools.get(0), "ds1", pools.get(1)), rules)) {
            var fixture = new CouponExpirationFixture(pools, logical, capture);
            for (int count : List.of(0, 500, 501, 1201)) {
                int writes = count / 500 * 8 + Math.min(count % 500, 8);
                fixture.verifyDrain(fixture.distributedRows(count, true), writes, recordMysql, "sharded-dispersed");
            }
            fixture.verifyDrain(fixture.distributedRows(1201, false), 24, recordMysql, "sharded-eight-users");
            fixture.verifyRaces();
            fixture.verifyExactWritePairs();
            fixture.verifyTargetedTouchRoute();
            fixture.verifyRestart();
            if (recordMysql) {
                fixture.verifyDrain(fixture.distributedRows(1001, true), 17, true, "sharded-dispersed");
                fixture.verifyDrain(fixture.distributedRows(1001, false), 17, true, "sharded-eight-users");
                fixture.recordMysqlPlans();
            }
        } finally {
            logger.detachAppender(capture);
            logger.setAdditive(wasAdditive);
            logger.setLevel(oldLevel);
            capture.stop();
        }
    }

    private static HikariDataSource mysqlPool(String url, String password) {
        var config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername("root");
        config.setPassword(password);
        config.setMaximumPoolSize(3);
        return new HikariDataSource(config);
    }

    private static void createTables(DataSource source, List<String> tables, boolean mysql) throws Exception {
        var jdbc = new JdbcTemplate(source);
        String migration = new ClassPathResource("db/migration/V1__init.sql").getContentAsString(StandardCharsets.UTF_8);
        int start = migration.indexOf("CREATE TABLE IF NOT EXISTS user_coupon (");
        String ddl = migration.substring(start, migration.indexOf(';', start));
        for (String table : tables) {
            String physicalDdl = ddl.replace("user_coupon (", table + " (");
            jdbc.execute(mysql ? physicalDdl : physicalDdl.replace("KEY idx_", "KEY " + table + "_idx_"));
        }
        for (int i = 0; i < 4; i++) {
            jdbc.execute("CREATE TABLE coupon_settlement_" + i + " (user_id BIGINT)");
        }
        jdbc.execute("CREATE TABLE coupon_template (id BIGINT)");
        jdbc.execute("CREATE TABLE coupon_claim_issue (claim_id BIGINT PRIMARY KEY)");
        jdbc.execute("CREATE TABLE coupon_stock_operation (operation_id VARCHAR(36) PRIMARY KEY)");
        jdbc.execute("CREATE TABLE coupon_template_audit_log (id BIGINT)");
        jdbc.execute("CREATE TABLE coupon_merchant_account (user_id BIGINT)");
    }

    private List<Row> distributedRows(int count, boolean dispersed) {
        return IntStream.range(0, count)
                .mapToObj(i -> new Row(sql == null ? i + 1 : i / 8 + 1, dispersed ? 8L + i : 8L + i % 8,
                        i == 0 ? CUTOFF.minusSeconds(1) : CUTOFF, 0)).toList();
    }

    private void verifyDrain(List<Row> due, int expectedWrites, boolean recordMysql, String scenario) {
        reset();
        List<Row> unchanged = List.of(new Row(9001, 8, CUTOFF.plusSeconds(1), 0),
                new Row(9002, 9, CUTOFF, 1), new Row(9003, 14, CUTOFF, 3), new Row(9004, 15, CUTOFF, 2));
        insert(due);
        insert(unchanged);
        if (recordMysql) {
            insertFutureRows();
        }
        try (var session = sessions.openSession(true)) {
            StatementCounts beforeSql = recordMysql ? statementCounts() : null;
            long before = System.nanoTime();
            var result = service(session.getMapper(UserCouponMapper.class)).expireDueCoupons(CUTOFF);
            long elapsed = System.nanoTime() - before;
            int readPages = (due.size() + 499) / 500 + 1;
            int expectedReads = readPages * (sql == null ? 1 : 8);
            if (recordMysql) {
                var afterSql = statementCounts();
                assertEquals(expectedReads, afterSql.reads() - beforeSql.reads());
                assertEquals(expectedWrites, afterSql.writes() - beforeSql.writes());
                log.info("Expiration {} rows={} pages={} physicalReads={} physicalWrites={} elapsedMs={}", scenario, due.size(), readPages,
                        expectedReads, expectedWrites, elapsed / 1_000_000.0);
            }
            assertEquals(new ExpirationResult(due.size(), due.size()), result);
            verifyStates(due, 2);
            for (Row row : unchanged) {
                assertEquals(row.status(), status(row));
                assertEquals(ORIGINAL_UPDATE, database(row).queryForObject(
                        "SELECT update_time FROM " + table(row) + " WHERE id = ?", LocalDateTime.class, row.id()));
            }
            List<String> reads = actualSql("SELECT expire_time, id, user_id");
            List<String> writes = actualSql("UPDATE user_coupon_");
            if (sql != null) {
                assertEquals(expectedReads, reads.size());
                assertEquals(expectedWrites, writes.size());
                writes.forEach(CouponExpirationFixture::verifyWriteRoute);
                if (due.size() == 501) {
                    String cursorRead = reads.get(8);
                    assertTrue(cursorRead.contains("[" + CUTOFF + ", " + CUTOFF + ", " + CUTOFF + ", 63, " + CUTOFF + ", 63, "),
                            cursorRead);
                    if (recordMysql) {
                        log.info("Expiration first read {}", reads.get(0));
                        log.info("Expiration cursor read {}", cursorRead);
                        log.info("Expiration final page update {}", writes.get(writes.size() - 1));
                    }
                }
            }
            assertEquals(new ExpirationResult(0, 0), service(session.getMapper(UserCouponMapper.class)).expireDueCoupons(CUTOFF));
        }
    }

    private StatementCounts statementCounts() {
        var counts = databases.stream().map(db -> db.queryForObject("""
                SELECT COALESCE(SUM(CASE WHEN DIGEST_TEXT LIKE 'SELECT%expire_time%FROM%user_coupon%ORDER BY%' THEN COUNT_STAR END), 0),
                       COALESCE(SUM(CASE WHEN DIGEST_TEXT LIKE 'UPDATE%user_coupon%SET%status%update_time%AND%expire_time%'
                                    THEN COUNT_STAR END), 0)
                FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME = DATABASE()
                """, (rs, row) -> new StatementCounts(rs.getLong(1), rs.getLong(2)))).toList();
        return new StatementCounts(counts.stream().mapToLong(StatementCounts::reads).sum(),
                counts.stream().mapToLong(StatementCounts::writes).sum());
    }

    private void verifyRaces() {
        reset();
        List<Row> due = distributedRows(501, true);
        insert(due);
        var raced = new HashSet<CouponExpirationCandidate>();
        try (var scan = sessions.openSession(true); var concurrent = sessions.openSession(true)) {
            var realMapper = scan.getMapper(UserCouponMapper.class);
            var raceMapper = concurrent.getMapper(UserCouponMapper.class);
            var mapper = mock(UserCouponMapper.class, delegatesTo(realMapper));
            doAnswer(call -> {
                List<CouponExpirationCandidate> first = realMapper.selectExpirationPage(CUTOFF, null);
                assertEquals(500, first.size());
                var after = CouponExpirationCursor.afterPage(first, null);
                var remaining = realMapper.selectExpirationPage(CUTOFF, after);
                assertEquals(1, remaining.size());
                assertTrue(Collections.disjoint(first, remaining));
                raced.addAll(first);
                var lockCutoff = LocalDateTime.now();
                for (var row : first) {
                    assertEquals(1, row.userId() % 2 == 0 ? raceMapper.lockCoupon(row.id(), row.userId(), "locked", lockCutoff)
                            : raceMapper.useCoupon(row.id(), row.userId(), "used"));
                }
                return first;
            }).when(mapper).selectExpirationPage(eq(CUTOFF), isNull());
            assertEquals(new ExpirationResult(501, 1), service(mapper).expireDueCoupons(CUTOFF));
            for (Row row : due) {
                boolean changedByCompetitor = raced.contains(new CouponExpirationCandidate(row.expiry(), row.id(), row.user()));
                assertEquals(changedByCompetitor ? (row.user() % 2 == 0 ? 3 : 1) : 2, status(row));
            }
            assertEquals(new ExpirationResult(0, 0), service(realMapper).expireDueCoupons(CUTOFF));
        }
    }

    private void verifyRestart() {
        reset();
        int completed = sql == null ? 500 : 1;
        List<Row> due = sql == null ? distributedRows(501, true)
                : List.of(new Row(1, 8, CUTOFF, 0), new Row(2, 9, CUTOFF, 0), new Row(3, 10, CUTOFF, 0));
        insert(due);
        try (var session = sessions.openSession(true)) {
            var realMapper = session.getMapper(UserCouponMapper.class);
            var mapper = mock(UserCouponMapper.class, delegatesTo(realMapper));
            doThrow(new IllegalStateException("interrupted between user groups"))
                    .when(mapper).expireCandidateGroup(eq(CUTOFF), eq(List.of(due.get(completed).user())), any());
            assertThrows(IllegalStateException.class, () -> service(mapper).expireDueCoupons(CUTOFF));
        }
        verifyStates(due.subList(0, completed), 2);
        verifyStates(due.subList(completed, due.size()), 0);
        try (var retry = sessions.openSession(true)) {
            var service = service(retry.getMapper(UserCouponMapper.class));
            int remaining = due.size() - completed;
            assertEquals(new ExpirationResult(remaining, remaining), service.expireDueCoupons(CUTOFF));
            verifyStates(due, 2);
            assertEquals(new ExpirationResult(0, 0), service.expireDueCoupons(CUTOFF));
        }
    }

    private void verifyExactWritePairs() {
        reset();
        var first = new Row(1, 8, CUTOFF, 0);
        var second = new Row(2, Long.MAX_VALUE - 7, CUTOFF, 0);
        insert(List.of(first, second));
        try (var session = sessions.openSession(true)) {
            var mapper = session.getMapper(UserCouponMapper.class);
            List<Long> users = List.of(first.user(), second.user());
            var crossed = List.of(new CouponExpirationCandidate(CUTOFF, first.id(), second.user()),
                    new CouponExpirationCandidate(CUTOFF, second.id(), first.user()));
            assertEquals(0, mapper.expireCandidateGroup(CUTOFF, users, crossed));
            var fractionalCutoff = CUTOFF.plusNanos(900_000_000);
            var page = mapper.selectExpirationPage(fractionalCutoff, null);
            assertEquals(List.of(new CouponExpirationCandidate(CUTOFF, first.id(), first.user()),
                    new CouponExpirationCandidate(CUTOFF, second.id(), second.user())), page);
            database(first).update("UPDATE " + table(first) + " SET expire_time = ? WHERE id = ?", CUTOFF.plusSeconds(1), first.id());
            assertEquals(1, mapper.expireCandidateGroup(fractionalCutoff, users, page));
            assertEquals(0, status(first));
            assertEquals(2, status(second));
        }
    }

    private void verifyTargetedTouchRoute() {
        reset();
        var past = LocalDateTime.of(2000, 1, 1, 0, 0);
        var otherOwner = new Row(4, 8, past, 0);
        var target = new Row(4, 13, past, 0);
        var future = new Row(5, 13, CUTOFF, 0);
        insert(List.of(otherOwner, target, future));
        try (var session = sessions.openSession(true)) {
            var mapper = session.getMapper(UserCouponMapper.class);
            var cutoff = LocalDateTime.now();
            assertTrue(mapper.selectForLock(target.id(), target.user(), cutoff).isDeadlineReached());
            assertEquals(1, mapper.expireUnusedCoupon(target.id(), target.user(), cutoff));
            var writes = actualSql("UPDATE user_coupon_");
            assertEquals(1, writes.size());
            assertTrue(writes.get(0).contains("ds1 ::: UPDATE user_coupon_1"), writes.get(0));
            assertEquals(0, mapper.expireUnusedCoupon(future.id(), future.user(), cutoff));
            assertEquals(0, mapper.expireUnusedCoupon(target.id(), target.user(), cutoff));
            assertEquals(2, status(target));
            assertEquals(0, status(otherOwner));
            assertEquals(0, status(future));
        }
    }

    private void recordMysqlPlans() {
        reset();
        LocalDateTime backlogExpiry = CUTOFF.minusDays(1);
        for (int start = 1; start <= 20_000; start += 5_000) {
            insert(IntStream.range(start, start + 5_000).mapToObj(i -> new Row(i, 8L * i, backlogExpiry, 0)).toList());
        }
        var db = databases.get(0);
        db.execute("ANALYZE TABLE user_coupon_0");
        String oldSelect = "EXPLAIN ANALYZE SELECT expire_time, id, user_id FROM user_coupon_0 WHERE status = 0 AND expire_time <= ?";
        String oldOrder = " ORDER BY expire_time, id, user_id LIMIT 500";
        var deepCursor = new CouponExpirationCursor(backlogExpiry, 17_500, List.of(140_000L));
        String oldFirst = db.queryForObject(oldSelect + oldOrder, String.class, CUTOFF);
        String oldDeep = db.queryForObject(oldSelect + " AND (expire_time > ? OR (expire_time = ? AND id > ?)"
                        + " OR (expire_time = ? AND id = ? AND user_id > ?))" + oldOrder, String.class,
                CUTOFF, backlogExpiry, backlogExpiry, deepCursor.id(), backlogExpiry, deepCursor.id(), deepCursor.seenUsers().get(0));
        String first = explainCandidatePage(db, null);
        String deep = explainCandidatePage(db, deepCursor);
        log.info("Expiration backlog 20000 old first plan\n{}", oldFirst);
        log.info("Expiration backlog 20000 old deep plan\n{}", oldDeep);
        log.info("Expiration backlog 20000 new first plan\n{}", first);
        log.info("Expiration backlog 20000 new deep plan\n{}", deep);
        verifyBoundedScan(first, 500);
        verifyBoundedScan(deep, 501);
        log.info("Expiration EXPLAIN grouped write {}", db.queryForList("EXPLAIN UPDATE user_coupon_0 SET status = 2, update_time = NOW()"
                + " WHERE user_id IN (8,16,24,32,40,48,56,64) AND status = 0 AND expire_time <= ?"
                + " AND (id,user_id) IN ((1,8),(2,16),(3,24),(4,32),(5,40),(6,48),(7,56),(8,64))", CUTOFF));
    }

    private String explainCandidatePage(JdbcTemplate db, CouponExpirationCursor after) {
        var configuration = sessions.getConfiguration();
        var statement = configuration.getMappedStatement(UserCouponMapper.class.getName() + ".selectExpirationPage");
        var arguments = new HashMap<String, Object>();
        arguments.put("cutoff", CUTOFF);
        arguments.put("after", after);
        var bound = statement.getBoundSql(arguments);
        String physicalSql = bound.getSql().replace("FROM user_coupon", "FROM user_coupon_0");
        return db.query(connection -> {
            var prepared = connection.prepareStatement("EXPLAIN ANALYZE " + physicalSql);
            statement.getLang().createParameterHandler(statement, arguments, bound).setParameters(prepared);
            return prepared;
        }, rs -> {
            assertTrue(rs.next());
            return rs.getString(1);
        });
    }

    private static void verifyBoundedScan(String plan, int upperBound) {
        assertTrue(!plan.contains("Sort:") && plan.contains("using idx_expire"), plan);
        var scan = plan.lines().filter(line -> line.contains("using idx_expire")).findFirst().orElseThrow();
        var rows = ACTUAL_ROWS.matcher(scan);
        assertTrue(rows.find() && Integer.parseInt(rows.group(1)) <= upperBound, plan);
    }

    private void recordSingleMysqlBaseline() {
        reset();
        insert(distributedRows(1001, true));
        insertFutureRows();
        var db = databases.get(0);
        db.execute("ANALYZE TABLE user_coupon");
        log.info("Expiration EXPLAIN old single update {}", db.queryForList("EXPLAIN " + OLD_UPDATE, CUTOFF));
        long before = System.nanoTime();
        List<Integer> updated = IntStream.range(0, 4).mapToObj(i -> db.update(OLD_UPDATE, CUTOFF)).toList();
        log.info("Expiration old single rows={} physicalWrites={} elapsedMs={}", updated, updated.size(),
                (System.nanoTime() - before) / 1_000_000.0);
        assertEquals(List.of(500, 500, 1, 0), updated);
    }

    private List<String> actualSql(String statement) {
        return sql == null ? List.of() : sql.list.stream().map(ILoggingEvent::getFormattedMessage)
                .filter(line -> line.startsWith("Actual SQL:") && line.contains(" ::: " + statement)).toList();
    }

    private static void verifyWriteRoute(String sql) {
        var route = UPDATE_ROUTE.matcher(sql);
        assertTrue(route.matches(), sql);
        List<String> parameters = Arrays.asList(route.group(3).split(", "));
        int cutoff = parameters.indexOf(CUTOFF.toString());
        assertTrue(cutoff > 0, sql);
        List<String> users = parameters.subList(0, cutoff);
        for (String userId : users) {
            long user = Long.parseLong(userId);
            assertEquals(Math.floorMod(user / 4, 2), Integer.parseInt(route.group(1)), sql);
            assertEquals(Math.floorMod(user, 4), Integer.parseInt(route.group(2)), sql);
        }
        for (int i = cutoff + 2; i < parameters.size(); i += 2) {
            assertTrue(users.contains(parameters.get(i)), sql);
        }
    }

    private void reset() {
        if (sql == null) {
            databases.get(0).update("DELETE FROM user_coupon");
            return;
        }
        for (var db : databases) {
            for (int i = 0; i < 4; i++) {
                db.update("DELETE FROM user_coupon_" + i);
            }
        }
        sql.list.clear();
    }

    private void insert(List<Row> rows) {
        rows.stream().collect(Collectors.groupingBy(row -> new PhysicalTable(database(row), table(row))))
                .forEach((target, batch) -> {
                    String values = String.join(", ", Collections.nCopies(batch.size(), "(?, ?, 1, ?, ?, ?, ?)"));
                    Object[] parameters = batch.stream().flatMap(row -> Stream.of(row.id(), row.user(), row.status(), row.expiry(),
                            ORIGINAL_UPDATE, ORIGINAL_UPDATE)).toArray();
                    target.db().update("INSERT INTO " + target.name()
                            + " (id, user_id, template_id, status, expire_time, create_time, update_time) VALUES " + values, parameters);
                });
    }

    private void insertFutureRows() {
        insert(IntStream.range(0, 4000).mapToObj(i -> new Row(10_000L + i, 8L + i, CUTOFF.plusSeconds(1), 0)).toList());
    }

    private void verifyStates(List<Row> rows, int expected) {
        for (Row row : rows) {
            assertEquals(expected, status(row), row.toString());
        }
    }

    private int status(Row row) {
        return database(row).queryForObject("SELECT status FROM " + table(row) + " WHERE id = ? AND user_id = ?",
                Integer.class, row.id(), row.user());
    }

    private JdbcTemplate database(Row row) {
        return databases.get(sql == null ? 0 : Math.floorMod(row.user() / 4, 2));
    }

    private String table(Row row) {
        return sql == null ? "user_coupon" : "user_coupon_" + Math.floorMod(row.user(), 4);
    }

    private CouponServiceImpl service(UserCouponMapper mapper) {
        return new CouponServiceImpl(null, mapper, null, null, logical);
    }

    private record Row(long id, long user, LocalDateTime expiry, int status) {
    }

    private record StatementCounts(long reads, long writes) {
    }

    private record PhysicalTable(JdbcTemplate db, String name) {
    }
}
