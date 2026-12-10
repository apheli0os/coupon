package com.mall.order.drill;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfEnvironmentVariable(named = "MALL_RECONCILIATION_MYSQL_PORT", matches = "[0-9]+")
class ReconciliationIndexFlywayTest {
    private static final IndexUpgrade ORDER = new IndexUpgrade(
            "order", "8", "9", "seckill_order", "order_id", "idx_cancel_restore_time",
            List.of("status", "stock_restored", "create_time"),
            """
            INSERT INTO seckill_order (order_id,user_id,seckill_price,total_amount,status,stock_restored,create_time)
            VALUES ('proof-order-1',4,10.25,10.25,2,0,'2026-12-01'),
                   ('proof-order-2',4,11.25,11.25,2,0,'2026-12-01')
            """);
    private static final IndexUpgrade COUPON = new IndexUpgrade(
            "coupon", "5", "6", "user_coupon", "id", "idx_template_user", List.of("template_id", "user_id"),
            """
            INSERT INTO user_coupon (id,user_id,template_id,expire_time,create_time,update_time)
            VALUES (101,99,17,'2028-01-01','2026-12-01','2026-12-01'),
                   (102,99,17,'2028-01-01','2026-12-01','2026-12-01')
            """);
    private final String url = "jdbc:mysql://127.0.0.1:"
            + Integer.parseInt(System.getenv("MALL_RECONCILIATION_MYSQL_PORT")) + "/";
    private final String password = System.getenv().getOrDefault("MALL_RECONCILIATION_MYSQL_PASSWORD", "");

    @Test
    void orderFlywayUpgradesHistoricalData() {
        verifyUpgrade(ORDER, false);
    }

    @Test
    void couponFlywayUpgradesHistoricalData() {
        verifyUpgrade(COUPON, false);
    }

    @Test
    void orderFlywayRejectsDriftAndReusesAnExplicitPrimaryKeyTail() {
        verifyUpgrade(ORDER, true);
    }

    @Test
    void couponFlywayRejectsDriftAndReusesAnExplicitPrimaryKeyTail() {
        verifyUpgrade(COUPON, true);
    }

    private void verifyUpgrade(IndexUpgrade upgrade, boolean existingAlias) {
        String nonce = UUID.randomUUID().toString().replace("-", "");
        String schema = "reconciliation" + upgrade.service() + nonce;
        String username = "rec_fly_" + nonce.substring(0, 16);
        String account = "'" + username + "'@'%'";
        String migrationPassword = UUID.randomUUID().toString();
        JdbcTemplate admin = new JdbcTemplate(dataSource("mysql", "root", password));
        admin.execute("CREATE DATABASE " + schema);
        try {
            admin.execute("CREATE USER " + account + " IDENTIFIED BY '" + migrationPassword + "'");
            try {
                admin.execute("GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, REFERENCES ON "
                        + schema + ".* TO " + account);
                DriverManagerDataSource data = dataSource(schema, username, migrationPassword);
                runMigrations(upgrade, existingAlias, data);
            } finally {
                admin.execute("DROP USER " + account);
            }
        } finally {
            admin.execute("DROP DATABASE " + schema);
        }
    }

    private static void runMigrations(IndexUpgrade upgrade, boolean existingAlias, DriverManagerDataSource data) {
        JdbcTemplate db = new JdbcTemplate(data);
        List<String> grants = db.queryForList("SHOW GRANTS FOR CURRENT_USER()", String.class);
        assertFalse(grants.stream().anyMatch(grant -> grant.contains("ROUTINE") || grant.contains("EXECUTE")));
        assertEquals(30, db.queryForObject("SELECT @@session.lock_wait_timeout", Integer.class));
        Flyway historical = flyway(data, upgrade.service(), upgrade.previous());
        assertTrue(historical.migrate().migrationsExecuted > 0);
        assertEquals(upgrade.previous(), historical.info().current().getVersion().getVersion());
        db.execute(upgrade.seed());
        List<Map<String, Object>> rows = rows(db, upgrade);
        List<Map<String, Object>> publishedHistory = history(db);
        Flyway latest = flyway(data, upgrade.service(), upgrade.next());
        String newName = existingAlias ? recoverFromConflict(db, upgrade, latest) : upgrade.index();
        List<Map<String, Object>> oldIndexes = indexes(db, upgrade, newName);

        assertEquals(1, latest.migrate().migrationsExecuted);
        latest.validate();
        assertEquals(upgrade.next(), latest.info().current().getVersion().getVersion());
        assertEquals(0, latest.migrate().migrationsExecuted);
        assertEquals(publishedHistory, history(db).subList(0, publishedHistory.size()));
        assertEquals(publishedHistory.size() + 1, history(db).size());
        assertEquals(rows, rows(db, upgrade));
        assertEquals(oldIndexes, indexes(db, upgrade, newName));
        assertIndex(db, upgrade, newName);
    }

    private static String recoverFromConflict(JdbcTemplate db, IndexUpgrade upgrade, Flyway latest) {
        String alter = "ALTER TABLE " + upgrade.table();
        List<String> wrongOrder = new ArrayList<>(upgrade.columns());
        Collections.swap(wrongOrder, 0, 1);
        rejectIndex(db, upgrade, latest, alter, String.join(",", wrongOrder));
        String explicitTail = String.join(",", upgrade.columns()) + "," + upgrade.primaryKey();
        rejectIndex(db, upgrade, latest, alter, explicitTail);
        String alias = "existing_reconciliation_key";
        db.execute(alter + " ADD INDEX " + alias + " (" + explicitTail + ")");
        return alias;
    }

    private static void rejectIndex(JdbcTemplate db, IndexUpgrade upgrade, Flyway latest, String alter, String columns) {
        db.execute(alter + " ADD INDEX " + upgrade.index() + " (" + columns + ")");
        FlywayException failure = assertThrows(FlywayException.class, latest::migrate);
        assertTrue(failure.getMessage().contains("Unexpected index definition: " + upgrade.index()), failure::getMessage);
        db.execute(alter + " DROP INDEX " + upgrade.index());
        latest.repair();
    }

    private static List<Map<String, Object>> rows(JdbcTemplate db, IndexUpgrade upgrade) {
        return db.queryForList("SELECT * FROM " + upgrade.table() + " ORDER BY " + upgrade.primaryKey());
    }

    private static List<Map<String, Object>> history(JdbcTemplate db) {
        return db.queryForList("SELECT version,script,checksum,success FROM flyway_schema_history ORDER BY installed_rank");
    }

    private static List<Map<String, Object>> indexes(JdbcTemplate db, IndexUpgrade upgrade, String exclude) {
        return db.queryForList("""
                SELECT index_name,seq_in_index,column_name,non_unique,is_visible,index_type,sub_part,collation
                FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name=? AND index_name<>?
                ORDER BY index_name,seq_in_index
                """, upgrade.table(), exclude);
    }

    private static void assertIndex(JdbcTemplate db, IndexUpgrade upgrade, String name) {
        String columns = String.join(",", upgrade.columns());
        String extended = columns + "," + upgrade.primaryKey();
        List<String> matching = db.queryForList("""
                SELECT CONCAT(index_name, ':', GROUP_CONCAT(column_name ORDER BY seq_in_index))
                FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name=? GROUP BY index_name
                HAVING GROUP_CONCAT(column_name ORDER BY seq_in_index) IN (?,?)
                    AND MIN(non_unique=1 AND is_visible='YES' AND index_type='BTREE' AND sub_part IS NULL AND collation='A')=1
                """, String.class, upgrade.table(), columns, extended);
        assertEquals(List.of(name + ":" + (name.equals(upgrade.index()) ? columns : extended)), matching);
    }

    private static Flyway flyway(DriverManagerDataSource data, String service, String target) {
        Path root = Path.of("").toAbsolutePath();
        if (!Files.isRegularFile(root.resolve("sql/init.sql"))) {
            root = root.getParent();
        }
        Path migrations = root.resolve("mall-" + service + "-service/src/main/resources/db/migration");
        assertTrue(Files.isDirectory(migrations), migrations::toString);
        return Flyway.configure().dataSource(data).locations("filesystem:" + migrations)
                .baselineOnMigrate(true).validateOnMigrate(true).target(target).load();
    }

    private DriverManagerDataSource dataSource(String schema, String username, String secret) {
        String options = "?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=UTC&sessionVariables=lock_wait_timeout=30";
        return new DriverManagerDataSource(url + schema + options, username, secret);
    }

    private record IndexUpgrade(String service, String previous, String next, String table, String primaryKey,
                                String index, List<String> columns, String seed) {}
}
