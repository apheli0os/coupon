USE mall_order;

DELIMITER $$

DROP PROCEDURE IF EXISTS mall_add_order_create_time_index $$
CREATE PROCEDURE mall_add_order_create_time_index()
BEGIN
    DECLARE shard_number INT DEFAULT -1;
    DECLARE target_schema VARCHAR(64);
    DECLARE target_table VARCHAR(64);

    WHILE shard_number < 8 DO
        IF shard_number = -1 THEN
            SET target_schema = 'mall_order';
            SET target_table = 'seckill_order';
        ELSE
            SET target_schema = CONCAT('mall_order_', shard_number DIV 4);
            SET target_table = CONCAT('seckill_order_', MOD(shard_number, 4));
        END IF;
        IF EXISTS (
            SELECT 1 FROM information_schema.TABLES t
            WHERE t.TABLE_SCHEMA = target_schema AND t.TABLE_NAME = target_table AND t.TABLE_TYPE = 'BASE TABLE'
        ) AND NOT EXISTS (
            SELECT 1 FROM information_schema.STATISTICS s
            WHERE s.TABLE_SCHEMA = target_schema AND s.TABLE_NAME = target_table AND s.INDEX_NAME = 'idx_order_create_time'
        ) THEN
            SET @order_index_sql = CONCAT('ALTER TABLE `', target_schema, '`.`', target_table,
                '` ADD INDEX idx_order_create_time (create_time)');
            PREPARE order_index_statement FROM @order_index_sql;
            EXECUTE order_index_statement;
            DEALLOCATE PREPARE order_index_statement;
        END IF;
        SET shard_number = shard_number + 1;
    END WHILE;
END $$

DELIMITER ;

CALL mall_add_order_create_time_index();
DROP PROCEDURE mall_add_order_create_time_index;
