package com.mall.seckill.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

@Mapper
public interface AdmissionMapper {
    record Inventory(long activityId, int remaining, long revision, boolean frozen) { }
    record SkuInfo(Long merchantId, boolean verified) { }
    record ActivityInfo(int status, LocalDateTime startTime, LocalDateTime endTime, String productCode,
                        Long merchantId, boolean verified, boolean legacyQuota) { }
    record RequestKey(long userId, String key) { }
    record ExistingReceipt(long userId, String requestKey, String orderId, boolean activeOwner) { }
    record Winner(String orderId, long activityId, long userId, String requestKey, String payload) { }
    record Dispatch(String orderId, String payload) { }

    @Select("""
            SELECT COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(accepted_at), CURRENT_TIMESTAMP(3)) DIV 1000, 0)
            FROM seckill_admission_receipt WHERE delivery_pending=TRUE
            """)
    long oldestPendingMillis();

    @Select("SELECT activity_id,remaining,revision,frozen FROM seckill_admission_inventory WHERE activity_id=#{id} FOR UPDATE")
    Inventory lock(long id);

    @Select("""
            SELECT a.status,a.start_time,a.end_time,a.product_code,
                   s.merchant_id,COALESCE(s.verified,FALSE) AS verified,
                   COALESCE(q.legacy_quota,FALSE) AS legacy_quota
            FROM seckill_activity a
            LEFT JOIN sku_inventory s ON s.product_code=#{code} AND a.product_code=#{code}
            LEFT JOIN sku_activity_allocation q ON q.activity_id=a.id
            WHERE a.id=#{id}
            """)
    ActivityInfo activityInfoForCode(@Param("id") long id, @Param("code") String code);

    @Select("SELECT merchant_id,COALESCE(verified,FALSE) AS verified FROM sku_inventory WHERE product_code=#{productCode}")
    SkuInfo skuInfo(@Param("productCode") String productCode);

    default ActivityInfo activityInfo(long id, String hintedCode) {
        ActivityInfo info = activityInfoForCode(id, hintedCode);
        if (info == null || info.productCode() == null || Objects.equals(hintedCode, info.productCode())) {
            return info;
        }
        SkuInfo sku = skuInfo(info.productCode());
        return new ActivityInfo(info.status(), info.startTime(), info.endTime(), info.productCode(),
                sku == null ? null : sku.merchantId(), sku != null && sku.verified(), info.legacyQuota());
    }

    @Select("""
            <script>
            <choose>
            <when test="users != null and !users.isEmpty()">
            SELECT active_user AS user_id,NULL AS request_key,order_id,TRUE AS active_owner
            FROM seckill_admission_receipt WHERE activity_id=#{id} AND active_user IN
            <foreach collection="users" item="user" open="(" separator="," close=")">#{user}</foreach>
            </when>
            <otherwise>
            SELECT user_id,NULL AS request_key,order_id,TRUE AS active_owner
            FROM seckill_admission_receipt WHERE FALSE
            </otherwise>
            </choose>
            <if test="keys != null and !keys.isEmpty()">
            UNION ALL
            SELECT user_id,CAST(request_key AS CHAR CHARACTER SET utf8mb4),order_id,FALSE
            FROM seckill_admission_receipt WHERE activity_id=#{id} AND (user_id,request_key) IN
            <foreach collection="keys" item="key" open="(" separator="," close=")">
              (#{key.userId},CAST(#{key.key} AS BINARY))
            </foreach>
            </if>
            </script>
            """)
    List<ExistingReceipt> existingReceipts(@Param("id") long id, @Param("users") Collection<Long> users,
                                           @Param("keys") Collection<RequestKey> keys);

    @Insert("INSERT INTO seckill_admission_inventory(activity_id,remaining) VALUES(#{id},#{stock})")
    void initialize(@Param("id") long id, @Param("stock") int stock);

    @Insert("INSERT INTO seckill_admission_inventory(activity_id,remaining,frozen,cutover_pending) VALUES(#{id},#{stock},TRUE,TRUE)")
    void initializeCutover(@Param("id") long id, @Param("stock") int stock);

    @Select("SELECT cutover_pending FROM seckill_admission_inventory WHERE activity_id=#{id}")
    boolean cutoverPending(long id);

    @Update("UPDATE seckill_admission_inventory SET cutover_pending=FALSE WHERE activity_id=#{id} AND cutover_pending=TRUE")
    void finishCutover(long id);

    @Update("UPDATE seckill_admission_inventory SET revision=revision+1,frozen=FALSE,cutover_pending=FALSE WHERE activity_id=#{id}")
    void reopen(long id);

    @Insert("""
            INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,payload,retry_at)
            VALUES(#{order},#{id},#{user},JSON_OBJECT(),NULL)
            ON DUPLICATE KEY UPDATE order_id=seckill_admission_receipt.order_id
            """)
    void importOwner(@Param("order") String order, @Param("id") long id, @Param("user") long user);

    @Update("UPDATE seckill_admission_inventory SET frozen=TRUE WHERE activity_id=#{id}")
    void freeze(long id);

    @Update("UPDATE seckill_admission_inventory SET remaining=#{remaining},revision=revision+1,frozen=#{frozen} WHERE activity_id=#{id}")
    void advance(@Param("id") long id, @Param("remaining") int remaining, @Param("frozen") boolean frozen);

    @Select("SELECT order_id FROM seckill_admission_receipt WHERE activity_id=#{id} AND user_id=#{user} AND request_key=#{key}")
    String receipt(@Param("id") long id, @Param("user") long user, @Param("key") String key);

    @Select("SELECT order_id FROM seckill_admission_receipt WHERE activity_id=#{id} AND active_user=#{user}")
    String active(@Param("id") long id, @Param("user") long user);

    @Select("SELECT COUNT(*) FROM seckill_admission_receipt WHERE activity_id=#{id} AND active=TRUE")
    int activeCount(long id);

    @Insert("""
            INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,request_key,payload,retry_at)
            VALUES(#{order},#{id},#{user},#{key},#{payload},CURRENT_TIMESTAMP(3))
            """)
    void accept(@Param("id") long id, @Param("user") long user, @Param("key") String key,
            @Param("order") String order, @Param("payload") String payload);

    @Insert("""
            <script>
            INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,request_key,payload,retry_at) VALUES
            <foreach collection="rows" item="row" separator=",">
              (#{row.orderId},#{row.activityId},#{row.userId},#{row.requestKey},#{row.payload},
               TIMESTAMPADD(MICROSECOND,#{retryDelayMillis} * 1000,CURRENT_TIMESTAMP(3)))
            </foreach>
            </script>
            """)
    void acceptBatch(@Param("rows") List<Winner> rows, @Param("retryDelayMillis") long retryDelayMillis);

    @Select("SELECT active FROM seckill_admission_receipt WHERE activity_id=#{id} AND user_id=#{user} AND order_id=#{order} FOR UPDATE")
    Boolean owns(@Param("id") long id, @Param("user") long user, @Param("order") String order);

    @Update("UPDATE seckill_admission_receipt SET active=FALSE,retry_at=NULL WHERE order_id=#{order}")
    void release(String order);

    @Insert("""
            INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,payload,active,retry_at)
            VALUES(#{order},#{id},#{user},JSON_OBJECT(),FALSE,NULL)
            """)
    void recordClosedStockReturn(@Param("id") long id, @Param("user") long user, @Param("order") String order);

    @Select("""
            SELECT order_id,payload FROM seckill_admission_receipt WHERE retry_at <= CURRENT_TIMESTAMP(3)
            ORDER BY retry_at,order_id LIMIT #{limit} FOR UPDATE SKIP LOCKED
            """)
    List<Dispatch> due(@Param("limit") int limit);

    @Update("""
            <script>UPDATE seckill_admission_receipt SET retry_at=CURRENT_TIMESTAMP(3)
            WHERE retry_at IS NOT NULL AND order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order}</foreach>
            </script>
            """)
    void expediteRetry(@Param("orders") List<String> orders);

    @Update("""
            <script>UPDATE seckill_admission_receipt SET retry_at=TIMESTAMPADD(SECOND,30,CURRENT_TIMESTAMP(3))
            WHERE order_id IN <foreach collection="rows" item="row" open="(" separator="," close=")">#{row.orderId}</foreach></script>
            """)
    void lease(@Param("rows") List<Dispatch> rows);

    @Update("""
            <script>UPDATE seckill_admission_receipt SET retry_at=NULL WHERE activity_id=#{id} AND order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order}</foreach> AND retry_at IS NOT NULL</script>
            """)
    void delivered(@Param("id") long id, @Param("orders") List<String> orders);
}
