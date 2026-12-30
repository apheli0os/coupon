SELECT COUNT(*),
       COALESCE(SUM(CASE
           WHEN column_name IN ('credited_event_due_at', 'credited_event_sent_at')
               AND data_type = 'datetime' AND datetime_precision = 3 AND is_nullable = 'YES' THEN 1
           WHEN column_name = 'credited_event_lease_token' AND column_type = 'char(36)'
               AND collation_name = 'ascii_bin' AND is_nullable = 'YES' THEN 1
           WHEN column_name = 'credited_event_attempts' AND column_type = 'int unsigned'
               AND is_nullable = 'NO' AND column_default = '0' THEN 1
           ELSE 0 END), 0)
INTO @mall_credited_columns, @mall_credited_valid_columns
FROM information_schema.columns
WHERE table_schema = DATABASE() AND table_name = 'coupon_claim_issue'
  AND column_name IN ('credited_event_due_at', 'credited_event_sent_at',
                      'credited_event_lease_token', 'credited_event_attempts');

SET @mall_credited_ddl = CASE
    WHEN @mall_credited_columns = 0 THEN CONCAT(
        'ALTER TABLE coupon_claim_issue ',
        'ADD COLUMN credited_event_due_at DATETIME(3) NULL, ',
        'ADD COLUMN credited_event_sent_at DATETIME(3) NULL, ',
        'ADD COLUMN credited_event_lease_token CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL, ',
        'ADD COLUMN credited_event_attempts INT UNSIGNED NOT NULL DEFAULT 0, ALGORITHM=INSTANT')
    WHEN @mall_credited_valid_columns = 4 THEN 'DO 0'
    ELSE 'SELECT `Unexpected coupon_claim_issue credited event columns`'
END;
PREPARE mall_credited_stmt FROM @mall_credited_ddl;
EXECUTE mall_credited_stmt;
DEALLOCATE PREPARE mall_credited_stmt;

SELECT COUNT(*),
       COALESCE(SUM(CASE WHEN non_unique = 1 AND is_visible = 'YES' AND index_type = 'BTREE' AND sub_part IS NULL
               AND ((seq_in_index = 1 AND column_name = 'credited_event_due_at')
                   OR (seq_in_index = 2 AND column_name = 'claim_id')) THEN 1 ELSE 0 END), 0)
INTO @mall_credited_index_parts, @mall_credited_valid_parts
FROM information_schema.statistics
WHERE table_schema = DATABASE() AND table_name = 'coupon_claim_issue' AND index_name = 'idx_issue_credited_due';

SET @mall_credited_ddl = CASE
    WHEN @mall_credited_index_parts = 0 THEN CONCAT(
        'ALTER TABLE coupon_claim_issue ADD INDEX idx_issue_credited_due (credited_event_due_at, claim_id), ',
        'ALGORITHM=INPLACE, LOCK=NONE')
    WHEN @mall_credited_index_parts = 2 AND @mall_credited_valid_parts = 2 THEN 'DO 0'
    ELSE 'SELECT `Unexpected coupon_claim_issue idx_issue_credited_due definition`'
END;
PREPARE mall_credited_stmt FROM @mall_credited_ddl;
EXECUTE mall_credited_stmt;
DEALLOCATE PREPARE mall_credited_stmt;

SET @mall_credited_columns = NULL, @mall_credited_valid_columns = NULL, @mall_credited_ddl = NULL,
    @mall_credited_index_parts = NULL, @mall_credited_valid_parts = NULL;

CREATE TABLE IF NOT EXISTS coupon_credit_notice (
    claim_id BIGINT NOT NULL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    template_id BIGINT NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    KEY idx_credit_notice_user (user_id, claim_id),
    KEY idx_credit_notice_template (template_id, claim_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
