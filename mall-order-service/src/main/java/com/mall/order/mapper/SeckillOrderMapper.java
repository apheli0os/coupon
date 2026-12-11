package com.mall.order.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.mall.order.domain.entity.SeckillOrder;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface SeckillOrderMapper extends BaseMapper<SeckillOrder> {
    @Select("SELECT COUNT(*) FROM seckill_order WHERE activity_id=#{id} AND (status IN (0,1) OR (status=2 AND stock_restored=0))")
    long outstandingStockCountForCutover(long id);

    String PAYMENT_CUTOFF = "DATE_SUB(NOW(), INTERVAL 15 MINUTE)";
    String CANCEL_PENDING = "UPDATE seckill_order SET status = 2, stock_restored = 0, event_flags = event_flags + 4 " +
            "WHERE order_id = #{orderId} AND user_id = #{userId} AND status = 0";

    default List<SeckillOrder> findPage(Long userId, Integer status, LocalDateTime beforeTime, String beforeId, int limit) {
        return findPageWithinDates(userId, status, beforeTime, beforeId, limit, null, null);
    }

    @Select("""
            <script>
            SELECT order_id, user_id, product_name, total_amount, pay_amount, status, create_time
            FROM seckill_order
            <where>
                <if test="userId != null">user_id = #{userId}</if>
                <if test="status != null">AND status = #{status}</if>
                <if test="fromTime != null">AND create_time &gt;= #{fromTime}</if>
                <if test="untilTime != null">AND create_time &lt; #{untilTime}</if>
                <if test="beforeTime != null">
                    AND (create_time &lt; #{beforeTime}
                        OR (create_time = #{beforeTime} AND order_id &lt; #{beforeId}))
                </if>
            </where>
            ORDER BY create_time DESC, order_id DESC
            LIMIT #{limit}
            </script>
            """)
    List<SeckillOrder> findPageWithinDates(
            @Param("userId") Long userId,
            @Param("status") Integer status,
            @Param("beforeTime") LocalDateTime beforeTime,
            @Param("beforeId") String beforeId,
            @Param("limit") int limit,
            @Param("fromTime") LocalDateTime fromTime,
            @Param("untilTime") LocalDateTime untilTime);

    @Select("""
            <script>SELECT * FROM seckill_order WHERE event_flags = #{flags}
            <if test="after != null">AND order_id &gt; #{after}</if>
            <if test="through != null">AND order_id &lt;= #{through}</if>
            ORDER BY order_id LIMIT #{limit}</script>
            """)
    List<SeckillOrder> pendingEvents(@Param("flags") int flags, @Param("after") String after,
            @Param("through") String through, @Param("limit") int limit);

    @Select("SELECT order_id FROM seckill_order WHERE event_flags=#{flags} ORDER BY order_id DESC LIMIT 1")
    String lastPendingOrder(int flags);

    @Update("""
            <script>UPDATE seckill_order SET event_flags = event_flags - #{flag}
            WHERE (event_flags &amp; #{flag}) != 0 AND order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order.orderId}</foreach>
            AND user_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order.userId}</foreach>
            </script>
            """)
    int acknowledgeEvents(@Param("flag") int flag, @Param("orders") List<SeckillOrder> orders);

    /** 优先返回有效订单（status=0/1），若全部取消则返回最新一条取消单 */
    @Select("SELECT * FROM seckill_order WHERE activity_id = #{activityId} AND user_id = #{userId} " +
            "ORDER BY status ASC, create_time DESC LIMIT 1")
    SeckillOrder findByActivityAndUser(@Param("activityId") Long activityId, @Param("userId") Long userId);

    @Select("SELECT * FROM seckill_order WHERE user_id = #{userId} AND order_id = #{orderId} AND activity_id = #{activityId}")
    SeckillOrder findByReceipt(@Param("activityId") Long activityId, @Param("userId") Long userId,
                               @Param("orderId") String orderId);

    @Select("SELECT * FROM seckill_order WHERE order_id = #{orderId} AND user_id = #{userId}")
    SeckillOrder findOwned(@Param("orderId") String orderId, @Param("userId") long userId);

    String BATCH_ORDER_VALUES = """
            seckill_order (
              order_id, user_id, activity_id, product_code, merchant_id, product_name, seckill_price,
              quantity, total_amount, discount_amount, pay_amount, stock_bucket, status, stock_restored,
              event_flags, create_time
            ) VALUES
            <foreach collection="orders" item="order" separator=",">
              (#{order.orderId}, #{order.userId}, #{order.activityId}, #{order.productCode}, #{order.merchantId},
               #{order.productName}, #{order.seckillPrice}, #{order.quantity}, #{order.totalAmount},
               #{order.discountAmount}, #{order.payAmount}, #{order.stockBucket}, #{order.status},
               #{order.stockRestored}, #{order.eventFlags}, #{order.createTime})
            </foreach>
            """;

    @Insert("<script>INSERT IGNORE INTO " + BATCH_ORDER_VALUES + "</script>")
    int insertBatchIgnore(@Param("orders") List<SeckillOrder> orders);

    @Insert("<script>INSERT INTO " + BATCH_ORDER_VALUES + "</script>")
    int insertBatchStrict(@Param("orders") List<SeckillOrder> orders);

    @Select("""
            <script>
            SELECT order_id, user_id, activity_id, stock_bucket FROM seckill_order
            WHERE order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order.orderId}</foreach>
            AND user_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order.userId}</foreach>
            </script>
            """)
    List<SeckillOrder> findOwnedBatch(@Param("orders") List<SeckillOrder> orders);

    @Select("SELECT order_id FROM seckill_order WHERE order_id = #{orderId} AND user_id = #{userId} FOR UPDATE")
    String lockOwnedForPayment(@Param("orderId") String orderId, @Param("userId") long userId);

    @Select("SELECT order_id FROM seckill_order WHERE order_id = #{orderId} AND user_id = #{userId} " +
            "AND status = 0 AND create_time > " + PAYMENT_CUTOFF)
    String payableOrder(@Param("orderId") String orderId, @Param("userId") long userId);

    /** 扫描超时未支付订单（命中 idx_status_create_time 复合索引） */
    @Select("SELECT * FROM seckill_order WHERE status = 0 AND create_time <= " + PAYMENT_CUTOFF + " " +
            "ORDER BY create_time ASC LIMIT #{limit}")
    List<SeckillOrder> findExpiredUnpaid(@Param("limit") int limit);

    /** 扫描已取消但 Redis 库存尚未归还的订单，用于异常后补偿重试 */
    @Select("SELECT * FROM seckill_order WHERE status = 2 AND stock_restored = 0 " +
            "ORDER BY create_time ASC LIMIT #{limit}")
    List<SeckillOrder> findPendingStockRestore(@Param("limit") int limit);

    @Update("UPDATE seckill_order SET status = 1, pay_time = NOW(6), event_flags = event_flags + 2 " +
            "WHERE order_id = #{orderId} AND user_id = #{userId} AND status = 0 AND create_time > " + PAYMENT_CUTOFF)
    int pay(@Param("orderId") String orderId, @Param("userId") long userId);

    @Update(CANCEL_PENDING)
    int cancel(@Param("orderId") String orderId, @Param("userId") long userId);

    @Update(CANCEL_PENDING + " AND create_time <= " + PAYMENT_CUTOFF)
    int cancelExpired(@Param("orderId") String orderId, @Param("userId") long userId);

    @Update("UPDATE seckill_order SET stock_restored = 1 " +
            "WHERE order_id = #{orderId} AND user_id = #{userId} AND status = 2 AND stock_restored = 0")
    int markStockRestored(@Param("orderId") String orderId, @Param("userId") long userId);

    @Update("UPDATE seckill_order " +
            "SET coupon_id = #{couponId}, discount_amount = #{discountAmount}, pay_amount = #{payAmount} " +
            "WHERE order_id = #{orderId} AND user_id = #{userId} AND status = 0 AND coupon_id IS NULL " +
            "AND create_time > " + PAYMENT_CUTOFF)
    int applyCoupon(
            @Param("orderId") String orderId,
            @Param("userId") Long userId,
            @Param("couponId") Long couponId,
            @Param("discountAmount") BigDecimal discountAmount,
            @Param("payAmount") BigDecimal payAmount);
}
