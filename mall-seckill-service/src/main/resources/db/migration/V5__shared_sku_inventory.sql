CREATE TABLE IF NOT EXISTS sku_inventory (
    product_code VARCHAR(64) NOT NULL,
    product_name VARCHAR(128) NOT NULL,
    merchant_id BIGINT NULL,
    price DECIMAL(12,2) NOT NULL,
    total_stock INT NOT NULL,
    available INT NOT NULL,
    verified BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (product_code),
    CHECK (available >= 0 AND available <= total_stock),
    CHECK (price > 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sku_activity_allocation (
    activity_id BIGINT NOT NULL,
    product_code VARCHAR(64) NOT NULL,
    quantity INT NOT NULL,
    closed BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (activity_id),
    KEY idx_sku_allocation (product_code,closed),
    CHECK (quantity > 0)
) ENGINE=InnoDB;

ALTER TABLE seckill_admission_receipt
    DROP INDEX uk_receipt_owner,
    MODIFY COLUMN active_user BIGINT GENERATED ALWAYS AS (IF(active AND activity_id <> 0, user_id, NULL)) STORED,
    ADD UNIQUE KEY uk_receipt_owner (activity_id, active_user);

INSERT INTO sku_inventory(product_code,product_name,price,total_stock,available,verified)
SELECT product_code,MAX(product_name),MAX(original_price),SUM(total_stock),0,FALSE
FROM seckill_activity GROUP BY product_code;

INSERT INTO sku_activity_allocation(activity_id,product_code,quantity)
SELECT id,product_code,total_stock FROM seckill_activity;
