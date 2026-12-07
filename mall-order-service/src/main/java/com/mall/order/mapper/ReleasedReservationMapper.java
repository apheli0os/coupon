package com.mall.order.mapper;

import com.mall.common.seckill.ReleaseReason;
import com.mall.common.seckill.SeckillReservationStore.ReleasedReservation;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

@Mapper
public interface ReleasedReservationMapper {

    @Insert("""
            INSERT INTO seckill_release_receipt (user_id, activity_id, order_id, reason)
            VALUES (#{userId}, #{activityId}, #{orderId}, #{reason})
            ON DUPLICATE KEY UPDATE reason = reason
            """)
    int archive(ReleasedReservation receipt);

    @Insert("""
            <script>
            INSERT INTO seckill_release_receipt (user_id, activity_id, order_id, reason) VALUES
            <foreach collection="receipts" item="receipt" separator=",">
              (#{receipt.userId}, #{receipt.activityId}, #{receipt.orderId}, #{receipt.reason})
            </foreach>
            ON DUPLICATE KEY UPDATE reason = reason
            </script>
            """)
    int archiveBatch(@Param("receipts") List<ReleasedReservation> receipts);

    @Select("""
            SELECT reason FROM seckill_release_receipt
            WHERE user_id = #{userId} AND activity_id = #{activityId} AND order_id = #{orderId}
            """)
    ReleaseReason find(@Param("userId") long userId, @Param("activityId") long activityId, @Param("orderId") String orderId);
}
