CREATE TABLE IF NOT EXISTS coupon_template_bucket (
    template_id BIGINT NOT NULL,
    bucket_id INT NOT NULL,
    quota INT NOT NULL,
    issued INT NOT NULL DEFAULT 0,
    confirmed INT NOT NULL DEFAULT 0,
    PRIMARY KEY (template_id, bucket_id),
    CHECK (bucket_id >= 0 AND quota >= 0 AND issued >= 0 AND confirmed >= 0
           AND issued <= quota AND confirmed <= issued)
) ENGINE=InnoDB;
