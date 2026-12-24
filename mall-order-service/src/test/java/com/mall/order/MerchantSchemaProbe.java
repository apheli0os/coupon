package com.mall.order;

import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.images.builder.Transferable;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class MerchantSchemaProbe {
    private MerchantSchemaProbe() {
    }

    static void verify(MySQLContainer<?> mysql) throws Exception {
        Path script = Path.of("sql", "migration-v13.sql");
        if (!Files.isRegularFile(script)) {
            script = Path.of("..").resolve(script);
        }
        String migration = Files.readString(script);
        String sharded = "SET @mall_order_layout='sharded';\n" + migration;
        var setup = new StringBuilder("CREATE DATABASE mall_seckill;\n");
        var tables = new ArrayList<String>();
        for (int db = 0; db < 2; db++) {
            String schema = "mall_order_" + db;
            setup.append("CREATE DATABASE ").append(schema).append(";\n");
            for (int shard = 0; shard < 4; shard++) {
                String name = schema + ".seckill_order_" + shard;
                tables.add(name);
                setup.append("CREATE TABLE ").append(name).append("""
                        (order_id VARCHAR(64) PRIMARY KEY, activity_id BIGINT NOT NULL, user_id BIGINT NOT NULL,
                         status TINYINT NOT NULL DEFAULT 0,
                         active_flag TINYINT GENERATED ALWAYS AS (CASE WHEN status IN (0,1) THEN 1 ELSE NULL END) STORED,
                         UNIQUE KEY uk_activity_user_active (activity_id,user_id,active_flag)) ENGINE=InnoDB;
                        """);
                setup.append("INSERT INTO ").append(name)
                        .append("(order_id,activity_id,user_id,status) VALUES ('old',1,2,1),('cancel',1,2,2);\n");
            }
        }
        String last = tables.get(tables.size() - 1);
        run(mysql, setup + "INSERT INTO " + last + "(order_id,activity_id,user_id,status) VALUES ('bad',1,2,3);", null);
        run(mysql, sharded, "Conflicting active orders");
        assertEquals("0", run(mysql, """
                SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema IN ('mall_order_0','mall_order_1') AND column_name='active_flag'
                  AND generation_expression LIKE '%3%';
                """, null));
        run(mysql, "DELETE FROM " + last + " WHERE order_id='bad';\n" + sharded, null);
        verifyAll(mysql, tables);
        run(mysql, sharded, null);
        run(mysql, "SET @mall_order_layout='single';\n" + migration, null);
        verifyAll(mysql, tables);
        run(mysql, "INSERT INTO " + last + "(order_id,activity_id,user_id,status) VALUES ('dup',1,2,3);",
                "Duplicate entry");
    }

    static void prepareShards(MySQLContainer<?> mysql) throws Exception {
        assertTrue(mysql.getUsername().matches("[a-zA-Z0-9_]+"));
        var sql = new StringBuilder();
        for (int db = 0; db < 2; db++) {
            String schema = "posting_" + db;
            sql.append("CREATE DATABASE ").append(schema).append(";\n");
            sql.append("GRANT SELECT, INSERT, UPDATE ON ").append(schema).append(".* TO '")
                    .append(mysql.getUsername()).append("'@'%';\n");
            for (String table : List.of("local_channel_charge", "order_payment_ledger", "seckill_release_receipt",
                    "coupon_experiment", "coupon_experiment_slot", "coupon_experiment_member",
                    "seckill_kafka_durable_record", "seckill_kafka_durable_quarantine")) {
                sql.append("CREATE TABLE ").append(schema).append('.').append(table)
                        .append(" LIKE mall_order.").append(table).append(";\n");
            }
            for (int shard = 0; shard < 4; shard++) {
                sql.append("CREATE TABLE ").append(schema).append(".seckill_order_")
                        .append(shard).append(" LIKE mall_order.seckill_order;\n");
            }
        }
        sql.append("ALTER TABLE posting_1.order_payment_ledger ADD CONSTRAINT block_one CHECK (user_id <> 5);");
        run(mysql, sql.toString(), null);
    }

    private static void verifyAll(MySQLContainer<?> mysql, List<String> tables) throws Exception {
        var checks = new ArrayList<String>();
        for (String table : tables) {
            checks.add("SELECT COUNT(*) FROM " + table + " WHERE (order_id='old' AND status=1 AND active_flag=1)"
                    + " OR (order_id='cancel' AND status=2 AND active_flag IS NULL)");
        }
        assertEquals("16", run(mysql, "SELECT SUM(n) FROM (" + String.join(" UNION ALL ", checks)
                .replace("COUNT(*)", "COUNT(*) AS n") + ") AS totals;", null));
    }

    private static String run(MySQLContainer<?> mysql, String sql, String expectedError) throws Exception {
        mysql.copyFileToContainer(Transferable.of(sql.getBytes(StandardCharsets.UTF_8)), "/tmp/merchant-check.sql");
        var result = mysql.execInContainer("sh", "-c",
                "MYSQL_PWD=\"$MYSQL_ROOT_PASSWORD\" mysql -uroot -B -N --default-character-set=utf8mb4 < /tmp/merchant-check.sql");
        if (expectedError == null) {
            assertEquals(0, result.getExitCode(), result.getStderr());
        } else {
            assertTrue(result.getExitCode() != 0 && result.getStderr().contains(expectedError), result.getStderr());
        }
        return result.getStdout().strip();
    }
}
