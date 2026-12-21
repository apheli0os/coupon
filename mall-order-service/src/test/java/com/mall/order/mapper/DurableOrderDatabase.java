package com.mall.order.mapper;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import javax.sql.DataSource;

public final class DurableOrderDatabase implements AutoCloseable {
    private final SingleConnectionDataSource source = new SingleConnectionDataSource("jdbc:h2:mem:;MODE=MySQL", "sa", "", true);
    private final JdbcTemplate jdbc = new JdbcTemplate(source);

    public DurableOrderDatabase() {
        jdbc.execute("""
                CREATE TABLE seckill_release_receipt(user_id BIGINT, activity_id BIGINT, order_id VARCHAR(64), reason VARCHAR(64))
                """);
        jdbc.execute("""
                CREATE TABLE seckill_order(order_id VARCHAR(64) PRIMARY KEY, user_id BIGINT, activity_id BIGINT,
                  product_code VARCHAR(64), merchant_id BIGINT, product_name VARCHAR(128), seckill_price DECIMAL(12,2),
                  quantity INT, total_amount DECIMAL(12,2), discount_amount DECIMAL(12,2), pay_amount DECIMAL(12,2),
                  stock_bucket INT, status INT, stock_restored INT, event_flags INT, create_time TIMESTAMP)
                """);
        jdbc.execute("""
                CREATE TABLE seckill_kafka_durable_record(order_id VARCHAR(64) PRIMARY KEY, activity_id BIGINT,
                  user_id BIGINT, request_key VARCHAR(64), admission_epoch BIGINT, allocation_slot INT, allocation_version INT,
                  allocation_seq BIGINT, stock_bucket INT, allocation_sig VARCHAR(128), state VARCHAR(32), kafka_partition INT,
                  kafka_offset BIGINT, quarantine_reason VARCHAR(96), UNIQUE(activity_id,user_id,request_key),
                  UNIQUE(activity_id,admission_epoch,allocation_slot,allocation_version))
                """);
        jdbc.execute("""
                CREATE TABLE seckill_kafka_durable_quarantine AS SELECT * FROM seckill_kafka_durable_record WHERE 1=0
                """);
    }

    public JdbcTemplate jdbc() {
        return jdbc;
    }

    public DataSource source() {
        return source;
    }

    @Override
    public void close() {
        source.close();
    }
}
