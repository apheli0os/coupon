package com.mall.coupon.mapper;

import com.mall.coupon.domain.vo.CouponStockReceipt;
import com.mall.coupon.domain.vo.CouponStockReceipt.State;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

@Mapper
public interface CouponStockOperationMapper {
    record Operation(String operationId, long templateId, long operatorId, String operatorRole, Long merchantId,
                     int delta, int beforeTotal, int afterTotal, State state) {
        public CouponStockReceipt receipt() {
            return new CouponStockReceipt(operationId, afterTotal, state);
        }
    }

    record Work(String operationId, long templateId) { }

    record Backlog(long pending, long ageMicros) { }

    String COLUMNS = "operation_id,template_id,operator_id,operator_role,merchant_id,delta,before_total,after_total,state";

    @Select("SELECT " + COLUMNS + " FROM coupon_stock_operation WHERE template_id=#{id} AND request_key=#{key}")
    @Options(flushCache = Options.FlushCachePolicy.TRUE, useCache = false)
    Operation byRequest(@Param("id") long templateId, @Param("key") String key);

    @Select("SELECT " + COLUMNS + " FROM coupon_stock_operation WHERE operation_id=#{operationId}")
    Operation byId(@Param("operationId") String operationId);

    @Select("SELECT MAX(after_total) FROM coupon_stock_operation WHERE template_id=#{id}")
    Integer lastTotal(@Param("id") long templateId);

    @Select("SELECT COUNT(*) FROM coupon_stock_operation WHERE template_id=#{id} AND after_total=#{total} AND state='PENDING'")
    int pendingAt(@Param("id") long templateId, @Param("total") int total);

    @Insert("""
            INSERT INTO coupon_stock_operation
              (operation_id,template_id,request_key,operator_id,operator_role,merchant_id,delta,before_total,after_total)
            VALUES (#{op.operationId},#{op.templateId},#{key},#{op.operatorId},#{op.operatorRole},#{op.merchantId},
                    #{op.delta},#{op.beforeTotal},#{op.afterTotal})
            """)
    int insert(@Param("op") Operation operation, @Param("key") String key);

    @Update("""
            UPDATE coupon_stock_operation SET state='APPLIED',applied_at=CURRENT_TIMESTAMP(3),retry_at=NULL
            WHERE operation_id=#{operationId} AND state='PENDING'
            """)
    int applied(@Param("operationId") String operationId);

    @Select("""
            SELECT operation_id,template_id FROM coupon_stock_operation
            WHERE state='PENDING' AND retry_at<=CURRENT_TIMESTAMP(3)
            ORDER BY retry_at,operation_id LIMIT #{limit}
            """)
    List<Work> due(@Param("limit") int limit);

    @Update("""
            UPDATE coupon_stock_operation SET retry_at=CURRENT_TIMESTAMP(3) + INTERVAL '10' SECOND
            WHERE operation_id=#{operationId} AND state='PENDING' AND retry_at<=CURRENT_TIMESTAMP(3)
            """)
    int lease(@Param("operationId") String operationId);

    @Select("""
            SELECT COUNT(*) AS pending,COALESCE(TIMESTAMPDIFF(MICROSECOND,MIN(created_at),CURRENT_TIMESTAMP(3)),0) AS age_micros
            FROM coupon_stock_operation WHERE state='PENDING'
            """)
    Backlog backlog();
}
