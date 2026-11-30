import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;

public class MysqlHaPoolProbe {
    public static void main(String[] args) throws Exception {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:mysql://127.0.0.1:" + Integer.parseInt(args[0]) + "/orders_drill"
                + "?connectTimeout=1200&socketTimeout=1200&sslMode=DISABLED&allowPublicKeyRetrieval=true");
        config.setUsername("ha_app");
        config.setPassword(System.getenv("MYSQL_PWD"));
        config.setMinimumIdle(2);
        config.setMaximumPoolSize(2);
        config.setConnectionTimeout(1600);
        config.setValidationTimeout(750);
        config.setInitializationFailTimeout(6500);
        String original = args[1];
        try (HikariDataSource pool = new HikariDataSource(config);
             BufferedReader commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            try (Connection first = pool.getConnection(); Connection second = pool.getConnection()) {
                if (!server(first).equals(original) || !server(second).equals(original)) {
                    throw new IllegalStateException("Pool opened against unexpected primary");
                }
            }
            System.out.println("READY");
            if (!"GO".equals(commands.readLine())) {
                throw new IllegalStateException("Missing pause confirmation");
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            do {
                try (Connection connection = pool.getConnection()) {
                    connection.setAutoCommit(false);
                    try (Statement update = connection.createStatement()) {
                        update.executeUpdate("INSERT INTO orders(id,flags) VALUES('after-pool',1) ON DUPLICATE KEY UPDATE flags=flags");
                    }
                    connection.commit();
                    String newServer = server(connection);
                    if (newServer.equals(original)) throw new IllegalStateException("Old primary confirmed write");
                    System.out.println("COMMITTED " + newServer);
                    return;
                } catch (SQLException error) {
                    System.out.println("UNCONFIRMED " + error.getSQLState() + " " + error.getErrorCode());
                    Thread.sleep(150);
                }
            } while (System.nanoTime() < deadline);
            throw new IllegalStateException("Hikari client recovery deadline exceeded");
        }
    }

    private static String server(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery("SELECT @@server_uuid")) {
            if (!rows.next()) throw new SQLException("Missing server UUID");
            return rows.getString(1);
        }
    }
}
