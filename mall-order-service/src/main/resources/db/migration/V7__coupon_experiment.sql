CREATE TABLE IF NOT EXISTS coupon_experiment (
    experiment_id CHAR(36) NOT NULL PRIMARY KEY,
    allocation_salt CHAR(36) NOT NULL,
    template_id BIGINT NOT NULL,
    enrollment_hours INT NOT NULL,
    purchase_days INT NOT NULL,
    refund_days INT NOT NULL,
    cost_per_purchase DECIMAL(12,2) NOT NULL,
    cost_per_offer DECIMAL(12,2) NOT NULL,
    started_at DATETIME(6) NOT NULL,
    enroll_until DATETIME(6) NOT NULL,
    report_after DATETIME(6) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS coupon_experiment_slot (
    slot_id INT NOT NULL PRIMARY KEY,
    active_experiment CHAR(36) NULL
) ENGINE=InnoDB;

INSERT INTO coupon_experiment_slot (slot_id) VALUES (1)
ON DUPLICATE KEY UPDATE slot_id = 1;

CREATE TABLE IF NOT EXISTS coupon_experiment_member (
    experiment_id CHAR(36) NOT NULL,
    user_id BIGINT NOT NULL,
    treatment TINYINT NOT NULL,
    assigned_at DATETIME(6) NOT NULL,
    enroll_until DATETIME(6) NOT NULL,
    purchase_until DATETIME(6) NOT NULL,
    refund_until DATETIME(6) NOT NULL,
    exposed_at DATETIME(6) NULL,
    PRIMARY KEY (experiment_id, user_id)
) ENGINE=InnoDB;
