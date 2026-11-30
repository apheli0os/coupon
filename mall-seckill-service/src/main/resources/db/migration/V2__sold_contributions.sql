CREATE TABLE IF NOT EXISTS seckill_sold_contribution (
    activity_id BIGINT NOT NULL,
    order_id VARCHAR(64) NOT NULL,
    quantity INT NOT NULL,
    PRIMARY KEY (activity_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
