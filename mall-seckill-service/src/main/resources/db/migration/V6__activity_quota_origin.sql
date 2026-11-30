ALTER TABLE sku_activity_allocation
    ADD COLUMN legacy_quota BOOLEAN NOT NULL DEFAULT TRUE;
