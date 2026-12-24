package com.mall.coupon.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.model.CouponExpirationCandidate;
import com.mall.coupon.domain.model.CouponExpirationCursor;
import org.apache.ibatis.annotations.Arg;
import org.apache.ibatis.annotations.ConstructorArgs;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

@Mapper
public interface UserCouponMapper extends BaseMapper<UserCoupon> {

    String ISSUANCE_USERS = "<foreach collection='users' item='u' open='(' separator=',' close=')'>#{u}</foreach>";

    @Select("<script>SELECT user_id, COUNT(*) AS total FROM user_coupon WHERE template_id=#{template} AND user_id IN "
            + ISSUANCE_USERS + " GROUP BY user_id</script>")
    List<CouponIssueMapper.Position> issuanceCounts(@Param("template") long template, @Param("users") List<Long> users);

    @Select("<script>SELECT * FROM user_coupon WHERE user_id IN " + ISSUANCE_USERS
            + " AND id IN " + CouponIssueMapper.IDS + "</script>")
    List<UserCoupon> issuedCoupons(@Param("users") List<Long> users, @Param("ids") List<Long> ids);

    @Update("UPDATE user_coupon SET status = CASE WHEN expire_time > NOW() THEN 0 ELSE 2 END, " +
            "order_id = NULL, use_time = NULL, update_time = NOW() WHERE id = #{id} AND user_id = #{userId} " +
            "AND order_id = #{orderId} AND merchant_id <=> #{issuer} AND status IN (1,3)")
    int returnAfterRefund(@Param("id") long id, @Param("userId") long userId, @Param("orderId") String orderId,
                          @Param("issuer") Long issuer);

    @Select("SELECT * FROM user_coupon WHERE user_id = #{userId} " +
            "AND (id = #{couponId,jdbcType=BIGINT} OR order_id = #{orderId}) ORDER BY id FOR UPDATE")
    List<UserCoupon> lockWalletsForRefund(@Param("userId") long userId, @Param("orderId") String orderId,
                                          @Param("couponId") Long couponId);

    /** 核销：仅当未使用且未过期时才能占用，天然幂等 */
    @Update("UPDATE user_coupon SET status = 1, order_id = #{orderId}, use_time = NOW(), update_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND status = 0 AND expire_time > NOW()")
    int useCoupon(@Param("id") Long id, @Param("userId") Long userId, @Param("orderId") String orderId);

    @Update("UPDATE user_coupon " +
            "SET status = CASE WHEN expire_time > NOW() THEN 0 ELSE 2 END, " +
            "order_id = NULL, use_time = NULL, update_time = NOW() " +
            "WHERE user_id = #{userId} AND order_id = #{orderId} AND status = 1")
    int refundByOrderAndUser(@Param("userId") Long userId, @Param("orderId") String orderId);

    @Update("UPDATE user_coupon " +
            "SET status = CASE WHEN expire_time > NOW() THEN 0 ELSE 2 END, " +
            "order_id = NULL, use_time = NULL, update_time = NOW() " +
            "WHERE order_id = #{orderId} AND status = 1")
    int refundByOrderId(@Param("orderId") String orderId);

    @Select("<script>SELECT user_id FROM user_coupon WHERE order_id=#{orderId} AND status=1 "
            + "<if test='userId != null'>AND user_id=#{userId}</if> LIMIT 1</script>")
    List<Long> usedOwners(@Param("userId") Long userId, @Param("orderId") String orderId);

    @Select("SELECT DISTINCT user_id FROM user_coupon WHERE order_id = #{orderId} AND status = 1")
    List<Long> selectUsedUserIdsByOrderId(@Param("orderId") String orderId);

    @Update("UPDATE user_coupon " +
            "SET status = CASE WHEN expire_time > NOW() THEN 0 ELSE 2 END, " +
            "order_id = NULL, use_time = NULL, update_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND order_id = #{orderId} AND status = 1")
    int releaseCoupon(@Param("id") Long id, @Param("userId") Long userId, @Param("orderId") String orderId);

    @Update("UPDATE user_coupon SET status = 3, order_id = #{orderId}, update_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND status = 0 AND expire_time > NOW() AND expire_time > #{cutoff}")
    int lockCoupon(@Param("id") Long id, @Param("userId") Long userId,
                   @Param("orderId") String orderId, @Param("cutoff") LocalDateTime cutoff);

    @Update("UPDATE user_coupon SET status = 2, update_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND status = 0 AND expire_time <= #{cutoff}")
    int expireUnusedCoupon(@Param("id") Long id, @Param("userId") Long userId, @Param("cutoff") LocalDateTime cutoff);

    @Update("UPDATE user_coupon SET status = 1, use_time = NOW(), update_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND order_id = #{orderId} AND status = 3")
    int settleLockedCoupon(@Param("id") Long id, @Param("userId") Long userId, @Param("orderId") String orderId);

    @Update("""
            <script>
            UPDATE user_coupon SET status = 1, use_time = NOW(), update_time = NOW()
            WHERE status = 3 AND user_id IN
            <foreach collection="users" item="u" open="(" separator="," close=")">#{u}</foreach>
            AND (id, user_id, order_id) IN
            <foreach collection="rows" item="row" open="(" separator="," close=")">(#{row.userCouponId}, #{row.userId}, #{row.orderId})</foreach>
            </script>
            """)
    int settleLockedCouponBatch(@Param("users") List<Long> users, @Param("rows") List<com.mall.coupon.domain.entity.CouponSettlement> rows);

    @Update("UPDATE user_coupon " +
            "SET status = CASE WHEN expire_time > NOW() THEN 0 ELSE 2 END, " +
            "order_id = NULL, use_time = NULL, update_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND order_id = #{orderId} AND status = 3")
    int unlockLockedCoupon(@Param("id") Long id, @Param("userId") Long userId, @Param("orderId") String orderId);

    @Select("SELECT * FROM user_coupon WHERE id = #{id} AND user_id = #{userId}")
    UserCoupon selectByIdAndUser(@Param("id") Long id, @Param("userId") Long userId);

    @Select("SELECT *, expire_time <= #{cutoff} AS deadlineReached FROM user_coupon " +
            "WHERE id = #{id} AND user_id = #{userId}")
    UserCoupon selectForLock(@Param("id") Long id, @Param("userId") Long userId, @Param("cutoff") LocalDateTime cutoff);

    @Select({"<script>",
            "SELECT expire_time, id, user_id FROM user_coupon WHERE status = 0 AND expire_time &lt;= #{cutoff}",
            "<if test='after != null'>",
            "AND (expire_time &gt; #{after.expireTime}",
            "OR (expire_time = #{after.expireTime} AND id &gt;= #{after.id}))",
            "AND (expire_time != #{after.expireTime} OR id != #{after.id} OR user_id NOT IN",
            "<foreach collection='after.seenUsers' item='user' open='(' separator=',' close=')'>#{user}</foreach>)",
            "</if>",
            "ORDER BY expire_time, id LIMIT 500",
            "</script>"})
    @ConstructorArgs({@Arg(column = "expire_time", javaType = String.class),
            @Arg(column = "id", javaType = long.class), @Arg(column = "user_id", javaType = long.class)})
    List<CouponExpirationCandidate> selectExpirationPage(@Param("cutoff") LocalDateTime cutoff,
                                                         @Param("after") CouponExpirationCursor after);

    @Update({"<script>",
            "UPDATE user_coupon SET status = 2, update_time = NOW()",
            "WHERE user_id IN",
            "<foreach collection='users' item='user' open='(' separator=',' close=')'>#{user}</foreach>",
            "AND status = 0 AND expire_time &lt;= #{cutoff} AND (id, user_id) IN",
            "<foreach collection='candidates' item='row' open='(' separator=',' close=')'>(#{row.id}, #{row.userId})</foreach>",
            "</script>"})
    int expireCandidateGroup(@Param("cutoff") LocalDateTime cutoff, @Param("users") List<Long> users,
                             @Param("candidates") List<CouponExpirationCandidate> candidates);

    /** 统计用户在某模板下已领取数量（DB 兜底校验 / 对账用） */
    @Select("SELECT COUNT(1) FROM user_coupon WHERE user_id = #{userId} AND template_id = #{templateId}")
    long countByUserAndTemplate(@Param("userId") Long userId, @Param("templateId") Long templateId);

    @Select("SELECT COUNT(1) FROM user_coupon WHERE template_id = #{templateId}")
    long countByTemplate(@Param("templateId") Long templateId);

    @Select("SELECT user_id AS userId, COUNT(1) AS cnt FROM user_coupon " +
            "WHERE template_id = #{templateId} GROUP BY user_id")
    List<Map<String, Object>> countGroupedByUser(@Param("templateId") Long templateId);

    @Select({"<script>",
            "SELECT user_id AS userId, COUNT(1) AS cnt FROM user_coupon WHERE template_id = #{templateId}",
            "<if test='after != null'>AND user_id &gt; #{after}</if>",
            "GROUP BY user_id ORDER BY user_id LIMIT #{limit}",
            "</script>"})
    List<Map<String, Object>> pageClaimCounts(@Param("templateId") long templateId,
                                             @Param("after") Long after, @Param("limit") int limit);

    @Select({"<script>",
            "SELECT DISTINCT user_id FROM user_coupon WHERE template_id = #{templateId} AND user_id IN",
            "<foreach collection='users' item='user' open='(' separator=',' close=')'>#{user}</foreach>",
            "</script>"})
    List<Long> existingClaimUsers(@Param("templateId") long templateId, @Param("users") List<Long> users);

    /**
     * 批量幂等落库：主键为雪花 ID，重复消费时 INSERT IGNORE 直接跳过。
     * 返回实际新增行数，供调用方精确累加模板 received，避免重复消费导致计数虚高。
     */
    @Insert({"<script>",
            "INSERT IGNORE INTO user_coupon (id, user_id, template_id, merchant_id, coupon_name, type, " +
                    "discount_value, max_discount_amount, threshold, target, product_code, " +
                    "status, expire_time, create_time, update_time) VALUES ",
            "<foreach collection='list' item='e' separator=','>",
            "(#{e.id}, #{e.userId}, #{e.templateId}, #{e.merchantId}, #{e.couponName}, #{e.type}, " +
                    "#{e.discountValue}, #{e.maxDiscountAmount}, #{e.threshold}, " +
                    "COALESCE(#{e.target}, 0), #{e.productCode}, " +
                    "#{e.status}, #{e.expireTime}, #{e.createTime}, #{e.updateTime})",
            "</foreach>",
            "</script>"})
    int batchInsertIgnore(@Param("list") List<UserCoupon> list);
}
