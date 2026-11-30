SET @activity_page_ddl = IF(
    EXISTS (SELECT 1 FROM information_schema.statistics
            WHERE table_schema = DATABASE() AND table_name = 'seckill_activity' AND index_name = 'idx_activity_status_id'),
    'SELECT 1',
    'ALTER TABLE seckill_activity ADD INDEX idx_activity_status_id (status, id), ALGORITHM=INPLACE, LOCK=NONE'
);
PREPARE activity_page_stmt FROM @activity_page_ddl;
EXECUTE activity_page_stmt;
DEALLOCATE PREPARE activity_page_stmt;
