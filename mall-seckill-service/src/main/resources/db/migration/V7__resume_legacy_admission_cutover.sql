ALTER TABLE seckill_admission_inventory
    ADD COLUMN cutover_pending BOOLEAN NOT NULL DEFAULT FALSE;
