package com.mall.coupon.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.model.CouponLockPrefetch;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface CouponSettlementMapper extends BaseMapper<CouponSettlement> {

    record SettlementKey(long userId, String orderId, long couponId) { }

    String GROUP_WALLETS = """
            SELECT c.* FROM user_coupon c FORCE INDEX (PRIMARY)
            WHERE c.id IN
            <foreach collection="keys" item="k" open="(" separator="," close=")">#{k.couponId}</foreach>
            AND (c.id, c.user_id) IN
            <foreach collection="keys" item="k" open="(" separator="," close=")">(#{k.couponId},#{k.userId})</foreach>
            """;

    @Select("<script>" + GROUP_WALLETS + """
            AND NOT EXISTS (SELECT 1 FROM coupon_settlement s
                WHERE s.user_coupon_id=c.id AND s.user_id=c.user_id AND s.order_id=CASE c.id
                <foreach collection="keys" item="k">WHEN #{k.couponId} THEN #{k.orderId} </foreach>
                END)
            ORDER BY c.id
            </script>
            """)
    @Options(useCache = false)
    List<UserCoupon> readGroupWallets(@Param("keys") List<SettlementKey> keys);

    @Select("<script>" + GROUP_WALLETS + " ORDER BY c.id FOR UPDATE</script>")
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    List<UserCoupon> lockGroupWallets(@Param("keys") List<SettlementKey> keys);

    @Insert("""
            <script>
            INSERT INTO coupon_settlement (id,user_id,order_id,user_coupon_id,template_id,issuer_merchant_id,
                order_merchant_id,status,order_amount,discount_amount,pay_amount,lock_time,create_time,update_time) VALUES
            <foreach collection="rows" item="r" separator=",">
                (#{r.id},#{r.userId},#{r.orderId},#{r.userCouponId},#{r.templateId},#{r.issuerMerchantId},
                 #{r.orderMerchantId},#{r.status},#{r.orderAmount},#{r.discountAmount},#{r.payAmount},
                 #{r.lockTime},#{r.createTime},#{r.updateTime})
            </foreach>
            </script>
            """)
    int insertGroupLocks(@Param("rows") List<CouponSettlement> rows);

    @Update("""
            <script>
            UPDATE user_coupon FORCE INDEX (PRIMARY)
            SET status=3, update_time=NOW(), order_id=CASE id
                <foreach collection="keys" item="k">WHEN #{k.couponId} THEN #{k.orderId} </foreach>
                ELSE order_id END
            WHERE status=0 AND order_id IS NULL AND use_time IS NULL
                AND expire_time &gt; NOW(6) AND expire_time &gt; #{cutoff}
                AND id IN <foreach collection="keys" item="k" open="(" separator="," close=")">#{k.couponId}</foreach>
                AND (id, user_id) IN
                <foreach collection="keys" item="k" open="(" separator="," close=")">(#{k.couponId},#{k.userId})</foreach>
            </script>
            """)
    int markGroupLocked(@Param("keys") List<SettlementKey> keys, @Param("cutoff") LocalDateTime cutoff);

    @Select("""
            <script>
            SELECT * FROM coupon_settlement WHERE user_id IN
            <foreach collection="users" item="u" open="(" separator="," close=")">#{u}</foreach>
            AND (user_id, order_id, user_coupon_id) IN
            <foreach collection="keys" item="k" open="(" separator="," close=")">(#{k.userId}, #{k.orderId}, #{k.couponId})</foreach>
            </script>
            """)
    List<CouponSettlement> selectByOrdersAndCoupons(@Param("users") List<Long> users, @Param("keys") List<SettlementKey> keys);

    @Update("""
            <script>
            UPDATE coupon_settlement SET status = 1, settle_time = NOW(), update_time = NOW()
            WHERE status = 0 AND user_id IN
            <foreach collection="users" item="u" open="(" separator="," close=")">#{u}</foreach>
            AND (id, user_id) IN
            <foreach collection="rows" item="row" open="(" separator="," close=")">(#{row.id}, #{row.userId})</foreach>
            </script>
            """)
    int advanceBatchToSettled(@Param("users") List<Long> users, @Param("rows") List<CouponSettlement> rows);

    @Select("SELECT * FROM coupon_settlement WHERE user_id = #{userId} AND order_id = #{orderId} " +
            "ORDER BY id FOR UPDATE")
    List<CouponSettlement> lockForRefund(@Param("userId") long userId, @Param("orderId") String orderId);

    @Update("UPDATE coupon_settlement SET status = 3, refund_id = #{refundId}, update_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND status IN (0,1)")
    int refund(@Param("id") long id, @Param("userId") long userId, @Param("refundId") String refundId);

    @Select("SELECT * FROM coupon_settlement WHERE user_id = #{userId} AND order_id = #{orderId} " +
            "AND user_coupon_id = #{userCouponId} LIMIT 1")
    CouponSettlement selectByOrderAndCoupon(
            @Param("userId") Long userId,
            @Param("orderId") String orderId,
            @Param("userCouponId") Long userCouponId);

    @Select("""
            SELECT
                c.id AS coupon_id,
                c.user_id AS coupon_user_id,
                c.template_id AS coupon_template_id,
                c.merchant_id AS coupon_merchant_id,
                c.type AS coupon_type,
                c.discount_value AS coupon_discount_value,
                c.max_discount_amount AS coupon_max_discount_amount,
                c.threshold AS coupon_threshold,
                c.target AS coupon_target,
                c.product_code AS coupon_product_code,
                c.status AS coupon_status,
                c.expire_time <= #{cutoff} AS coupon_deadline_reached,
                s.id AS settlement_id,
                s.user_id AS settlement_user_id,
                s.order_id AS settlement_order_id,
                s.user_coupon_id AS settlement_user_coupon_id,
                s.template_id AS settlement_template_id,
                s.issuer_merchant_id AS settlement_issuer_merchant_id,
                s.status AS settlement_status,
                s.discount_amount AS settlement_discount_amount,
                s.pay_amount AS settlement_pay_amount
            FROM user_coupon c
            LEFT JOIN coupon_settlement s
                ON s.user_id = #{userId}
                AND s.user_id = c.user_id
                AND s.order_id = #{orderId}
                AND s.user_coupon_id = c.id
                AND s.user_coupon_id = #{userCouponId}
            WHERE c.id = #{userCouponId}
                AND c.user_id = #{userId}
            LIMIT 1
            """)
    @Results(id = "couponLockPrefetchMap", value = {
            @Result(column = "coupon_id", property = "couponId"),
            @Result(column = "coupon_user_id", property = "couponUserId"),
            @Result(column = "coupon_template_id", property = "couponTemplateId"),
            @Result(column = "coupon_merchant_id", property = "couponMerchantId"),
            @Result(column = "coupon_type", property = "couponType"),
            @Result(column = "coupon_discount_value", property = "couponDiscountValue"),
            @Result(column = "coupon_max_discount_amount", property = "couponMaxDiscountAmount"),
            @Result(column = "coupon_threshold", property = "couponThreshold"),
            @Result(column = "coupon_target", property = "couponTarget"),
            @Result(column = "coupon_product_code", property = "couponProductCode"),
            @Result(column = "coupon_status", property = "couponStatus"),
            @Result(column = "coupon_deadline_reached", property = "couponDeadlineReached"),
            @Result(column = "settlement_id", property = "settlementId"),
            @Result(column = "settlement_user_id", property = "settlementUserId"),
            @Result(column = "settlement_order_id", property = "settlementOrderId"),
            @Result(column = "settlement_user_coupon_id", property = "settlementUserCouponId"),
            @Result(column = "settlement_template_id", property = "settlementTemplateId"),
            @Result(column = "settlement_issuer_merchant_id", property = "settlementIssuerMerchantId"),
            @Result(column = "settlement_status", property = "settlementStatus"),
            @Result(column = "settlement_discount_amount", property = "settlementDiscountAmount"),
            @Result(column = "settlement_pay_amount", property = "settlementPayAmount")
    })
    CouponLockPrefetch selectLockPrefetch(
            @Param("userId") Long userId,
            @Param("orderId") String orderId,
            @Param("userCouponId") Long userCouponId,
            @Param("cutoff") LocalDateTime cutoff);

    @Select("SELECT * FROM coupon_settlement WHERE order_id = #{orderId} AND user_coupon_id = #{userCouponId} LIMIT 1")
    CouponSettlement selectByOrderAndCouponWithoutUser(
            @Param("orderId") String orderId,
            @Param("userCouponId") Long userCouponId);

    @Select("SELECT * FROM coupon_settlement WHERE user_id = #{userId} AND order_id = #{orderId} " +
            "AND status = 0 ORDER BY lock_time DESC")
    List<CouponSettlement> selectLockedByOrderAndUser(@Param("userId") Long userId, @Param("orderId") String orderId);

    @Select("SELECT * FROM coupon_settlement WHERE order_id = #{orderId} AND status = 0 ORDER BY lock_time DESC")
    List<CouponSettlement> selectLockedByOrderId(@Param("orderId") String orderId);

    @Update("UPDATE coupon_settlement SET status = 1, settle_time = NOW(), update_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND status = 0")
    int advanceToSettled(@Param("id") Long id, @Param("userId") Long userId);

    @Update("UPDATE coupon_settlement SET status = 2, update_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND status = 0")
    int advanceToCancelled(@Param("id") Long id, @Param("userId") Long userId);

    @Select("""
            <script>
            SELECT * FROM coupon_settlement WHERE status = 0 AND lock_time &lt;= #{deadline}
            <if test="afterTime != null">
              AND (lock_time &gt; #{afterTime} OR (lock_time = #{afterTime} AND id &gt; #{afterId}))
            </if>
            ORDER BY lock_time, id LIMIT #{limit}
            </script>
            """)
    List<CouponSettlement> findExpiredLocked(@Param("deadline") LocalDateTime deadline,
            @Param("afterTime") LocalDateTime afterTime, @Param("afterId") Long afterId, @Param("limit") int limit);
}
