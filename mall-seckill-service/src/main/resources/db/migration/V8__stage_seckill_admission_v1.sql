DELIMITER $$
CREATE PROCEDURE IF NOT EXISTS mall_stage_seckill_admission_v1(
    IN p_activity BIGINT, IN p_user BIGINT, IN p_request VARBINARY(64),
    IN p_order VARCHAR(64) CHARACTER SET ascii, IN p_code VARCHAR(64), IN p_payload JSON
)
SQL SECURITY INVOKER
MODIFIES SQL DATA
BEGIN
    DECLARE v_reserved, v_verified, v_frozen, v_staged BOOLEAN DEFAULT FALSE;
    DECLARE v_status, v_remaining INT;
    DECLARE v_revision, v_merchant BIGINT;
    DECLARE v_start, v_end DATETIME(6);
    DECLARE v_prior, v_active VARCHAR(64) CHARACTER SET ascii;

    UPDATE seckill_admission_inventory SET remaining=remaining-1,revision=revision+1
    WHERE activity_id=p_activity AND frozen=FALSE AND remaining>0;
    SET v_reserved = ROW_COUNT() = 1;

    SELECT COALESCE(a.status,-1),a.start_time,a.end_time,s.merchant_id,COALESCE(s.verified,FALSE),
           prior_receipt.order_id,current_hold.order_id,COALESCE(i.remaining,0),COALESCE(i.revision,0),COALESCE(i.frozen,TRUE)
    INTO v_status,v_start,v_end,v_merchant,v_verified,v_prior,v_active,v_remaining,v_revision,v_frozen
    FROM (SELECT p_activity AS id) requested
    LEFT JOIN seckill_activity a ON a.id=requested.id
    LEFT JOIN seckill_admission_inventory i ON i.activity_id=requested.id
    LEFT JOIN sku_inventory s ON s.product_code=p_code AND CAST(a.product_code AS BINARY)=CAST(p_code AS BINARY)
    LEFT JOIN seckill_admission_receipt prior_receipt
        ON prior_receipt.activity_id=a.id AND prior_receipt.user_id=p_user AND prior_receipt.request_key=p_request
    LEFT JOIN seckill_admission_receipt current_hold ON current_hold.activity_id=a.id AND current_hold.active_user=p_user;

    IF v_reserved AND v_status=1 AND v_verified AND v_prior IS NULL AND v_active IS NULL THEN
        INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,request_key,payload,retry_at)
        VALUES(p_order,p_activity,p_user,p_request,
               JSON_SET(p_payload,'$.merchantId',CAST(v_merchant AS CHAR CHARACTER SET utf8mb4)),CURRENT_TIMESTAMP(3));
        SET v_staged = TRUE;
    END IF;

    SELECT v_reserved AS reserved,v_status AS status,v_start AS start_time,v_end AS end_time,v_prior AS previous_order,
           v_active AS active_order,v_remaining AS remaining,v_revision AS revision,v_frozen AS frozen,v_staged AS staged;
END$$
DELIMITER ;
