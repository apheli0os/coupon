package com.mall.order.drill;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.consumer.PaymentCapturedConsumer;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.service.LocalPaymentTransactions;
import com.mysql.cj.jdbc.MysqlDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.MySQLContainer;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public final class MerchantShardProbe {
    private static final List<Long> BUYERS = List.of(8L, 4L, 9L, 5L);

    private MerchantShardProbe() {
    }

    public static void verify(MySQLContainer<?> mysql) throws Exception {
        var sources = Map.<String, DataSource>of("ds0", source(mysql, 0), "ds1", source(mysql, 1));
        String config;
        try (var in = MerchantShardProbe.class.getResourceAsStream("/sharding.yaml")) {
            assertNotNull(in);
            config = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        byte[] rules = config.substring(config.indexOf("rules:")).getBytes(StandardCharsets.UTF_8);
        var shard = (ShardingSphereDataSource) YamlShardingSphereDataSourceFactory.createDataSource(sources, rules);
        try (var router = new OrderShardAcceptanceTest.Router(shard, new ObjectMapper())) {
            var tx = router.context.getBean(LocalPaymentTransactions.class);
            var meters = router.context.getBean(MeterRegistry.class);
            var consumer = new PaymentCapturedConsumer(tx, router.context.getEnvironment(), meters, 8);
            var events = new ArrayList<ConsumerRecord<String, PaymentCapturedMessage>>();
            for (long user : BUYERS) {
                String id = "buyer-" + user;
                int db = user >= 8 ? 0 : 1;
                var jdbc = new JdbcTemplate(sources.get("ds" + db));
                jdbc.update("INSERT INTO seckill_order_" + user % 4
                        + "(order_id,user_id,activity_id,seckill_price,total_amount,pay_amount,status,create_time)"
                        + " VALUES(?,?,94905,12.30,12.30,12.30,0,NOW())", id, user);
                assertEquals(LocalPaymentTransactions.PostingAction.PUBLISH,
                        tx.captureForDelivery(user, id, new ConfirmedPayment(new BigDecimal("12.30"), null)));
                events.add(new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, events.size(), id,
                        new PaymentCapturedMessage(user, id)));
            }
            assertThrows(IllegalArgumentException.class, () ->
                    tx.postCapturedBatch(List.of(new Delivery(8, "buyer-8"), new Delivery(4, "buyer-4"))));
            verifyCounts(sources, 0, 0);
            assertThrows(IllegalStateException.class, () -> consumer.consume(events));
            verifyCounts(sources, 2, 1);
            assertEquals(3, router.orders.paymentStatus("buyer-5", 5));
            assertEquals(1, meters.get("mall.order.payment.merchant.split").counter().count());
            var fixed = mysql.execInContainer("sh", "-c",
                    "MYSQL_PWD=\"$MYSQL_ROOT_PASSWORD\" mysql -uroot -e 'ALTER TABLE posting_1.order_payment_ledger DROP CHECK block_one'");
            assertEquals(0, fixed.getExitCode(), fixed.getStderr());
            consumer.consume(events);
            consumer.consume(events);
            verifyCounts(sources, 2, 2);
            assertEquals(4, meters.get("mall.order.payment.merchant.posted").counter().count());
        }
    }

    private static MysqlDataSource source(MySQLContainer<?> mysql, int index) {
        var dataSource = new MysqlDataSource();
        dataSource.setURL(mysql.getJdbcUrl().replace("/mall_order", "/posting_" + index));
        dataSource.setUser(mysql.getUsername());
        dataSource.setPassword(mysql.getPassword());
        return dataSource;
    }

    private static void verifyCounts(Map<String, DataSource> sources, int first, int second) {
        for (int db = 0; db < 2; db++) {
            var jdbc = new JdbcTemplate(sources.get("ds" + db));
            int expected = db == 0 ? first : second;
            assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM local_channel_charge", Integer.class));
            assertEquals(expected, jdbc.queryForObject("SELECT COUNT(*) FROM order_payment_ledger", Integer.class));
            assertEquals(2 - expected, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM local_channel_charge WHERE next_attempt IS NOT NULL", Integer.class));
            int matched = 0;
            for (int shard = 0; shard < 2; shard++) {
                matched += jdbc.queryForObject("SELECT COUNT(*) FROM seckill_order_" + shard + " o "
                        + "JOIN local_channel_charge c ON c.order_id=o.order_id AND c.user_id=o.user_id "
                        + "JOIN order_payment_ledger l ON l.order_id=o.order_id AND l.user_id=o.user_id "
                        + "WHERE o.status=1 AND o.event_flags=2 AND c.next_attempt IS NULL AND l.state='PAID' "
                        + "AND o.pay_time=c.captured_at AND c.captured_at=l.paid_at AND c.captured_amount=l.captured_amount",
                        Integer.class);
            }
            assertEquals(expected, matched);
        }
    }
}
