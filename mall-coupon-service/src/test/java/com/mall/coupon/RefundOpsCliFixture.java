package com.mall.coupon;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class RefundOpsCliFixture {
    private static final Logger log = LoggerFactory.getLogger(RefundOpsCliFixture.class);

    private final ObjectMapper json;
    private final Path workspace;
    private final Path directory;
    private final Path connection;
    private final Path registry;
    private final Path libraries;
    private final String python;

    RefundOpsCliFixture(ObjectMapper json, Path directory, String bootstrap, Map<String, Object> mysql) throws Exception {
        this.json = json;
        this.directory = directory;
        workspace = findWorkspace();
        connection = directory.resolve("connections.json");
        registry = directory.resolve("discovery.sqlite");
        libraries = directory.resolve("libraries");
        python = System.getProperty("os.name").startsWith("Windows") ? "python" : "python3";
        json.writeValue(connection.toFile(), Map.of("layout", "ordinary", "kafka", Map.of("bootstrap.servers", bootstrap),
                "order", List.of(mysql), "coupon", List.of(mysql)));
        var runtime = invoke(15, 0, List.of(python, "-c",
                "import sys, sysconfig; print(sys.version.split()[0], sysconfig.get_platform(), sys.executable)"));
        log.info("Refund A5 Python runtime {}", String.join(" ", runtime));
        invoke(120, 0, List.of(python, "-m", "pip", "install", "--target", libraries.toString(),
                "--no-cache-dir", "--no-compile", "--disable-pip-version-check", "--only-binary=:all:",
                "--requirement", workspace.resolve("scripts/requirements-refund-recovery.txt").toString()));
        var dependencies = invoke(15, 0, List.of(python, "-c",
                "import confluent_kafka, mysql.connector; print(confluent_kafka.__version__, mysql.connector.__version__)"));
        log.info("Refund A5 connector versions {}", String.join(" ", dependencies));
    }

    private static Path findWorkspace() {
        for (Path current = Path.of("").toAbsolutePath(); current != null; current = current.getParent()) {
            if (Files.isRegularFile(current.resolve("scripts/refund_coupon_recovery.py"))) {
                return current;
            }
        }
        throw new IllegalStateException("Refund recovery script not found in Maven working directory ancestry");
    }

    void initializePaymentTables(DataSource dataSource) {
        Path migrations = workspace.resolve("mall-order-service/src/main/resources/db/migration");
        var initializer = new ResourceDatabasePopulator(
                new FileSystemResource(migrations.resolve("V1__init.sql")),
                new FileSystemResource(migrations.resolve("V2__tier1_order_coupon_fields.sql")),
                new FileSystemResource(migrations.resolve("V6__local_channel_payments.sql")),
                new FileSystemResource(migrations.resolve("V8__sku_merchant_snapshot.sql")));
        initializer.setSqlScriptEncoding(StandardCharsets.UTF_8.name());
        initializer.execute(dataSource);
    }

    JsonNode registryCommand(int exit, String stage, String... arguments) throws Exception {
        var command = new ArrayList<>(List.of(arguments));
        command.addAll(List.of("--registry", registry.toString()));
        return stage(exit, stage, command.toArray(String[]::new));
    }

    JsonNode stage(int exit, String stage, String... arguments) throws Exception {
        var command = new ArrayList<>(List.of(python, workspace.resolve("scripts/refund_coupon_recovery.py").toString(),
                connection.toString()));
        command.addAll(List.of(arguments));
        JsonNode result = null;
        for (String line : invoke(45, exit, command)) {
            if (line.startsWith("{")) {
                var record = json.readTree(line);
                log.info("Refund A5 evidence {}", record);
                if (stage.equals(record.path("stage").asText())) {
                    result = record;
                }
            }
        }
        assertTrue(result != null && result.isObject(), () -> "Missing CLI evidence stage " + stage);
        return result;
    }

    private List<String> invoke(int seconds, int expectedExit, List<String> command) throws Exception {
        var output = directory.resolve("process-output.log");
        var launch = new ProcessBuilder(command).directory(workspace.toFile())
                .redirectErrorStream(true).redirectOutput(output.toFile());
        launch.environment().put("PYTHONPATH", libraries.toString());
        launch.environment().put("PYTHONDONTWRITEBYTECODE", "1");
        launch.environment().put("PYTHONUTF8", "1");
        var process = launch.start();
        try {
            assertTrue(process.waitFor(seconds, TimeUnit.SECONDS), () -> "Refund CLI process timed out: " + command.get(1));
            var lines = Files.readAllLines(output, StandardCharsets.UTF_8);
            assertEquals(expectedExit, process.exitValue(), () -> String.join("\n", lines));
            return lines;
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }
}
