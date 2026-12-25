package com.mall.seckill.mapper;

import com.mall.common.message.AdmissionOwner;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.Collection;
import java.util.List;

@Mapper
public interface AdmissionMapper {
    record Inventory(long activityId, int remaining, long revision, boolean frozen) { }
    record ActivityInfo(int status, LocalDateTime startTime, LocalDateTime endTime, String productCode,
                        Long merchantId, boolean verified) { }
    record RequestKey(long userId, String key) { }
    record ExistingReceipt(long userId, String requestKey, String orderId, boolean activeOwner, boolean provisional) { }
    record LegacyRequest(long userId, String requestKey, String orderId) { }
    record Winner(String orderId, long activityId, long userId, String requestKey, String payload) { }
    record Dispatch(String orderId, String payload, boolean isolated) { }
    record ReleaseRow(String orderId, long userId, boolean active) { }

    @Select("""
            <script>SELECT order_id,user_id,activity_id FROM seckill_admission_receipt
            WHERE order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order}</foreach>
            AND JSON_EXTRACT(payload,'$.durableAdmission') = TRUE</script>
            """)
    List<AdmissionOwner> owners(@Param("orders") List<String> orders);

    record BacklogSample(
            long queryStartMillis,
            long sampleEndMillis,
            String oldestOrderId,
            Long oldestAcceptedMillis,
            Long queryStartAgeMillis,
            Long sampleEndAgeMillis) { }

    @Select("""
            SELECT
                TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', CURRENT_TIMESTAMP(3)) DIV 1000 AS queryStartMillis,
                TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', SYSDATE(3)) DIV 1000 AS sampleEndMillis,
                p.order_id AS oldestOrderId,
                TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', p.accepted_at) DIV 1000 AS oldestAcceptedMillis,
                TIMESTAMPDIFF(MICROSECOND, p.accepted_at, CURRENT_TIMESTAMP(3)) DIV 1000 AS queryStartAgeMillis,
                TIMESTAMPDIFF(MICROSECOND, p.accepted_at, SYSDATE(3)) DIV 1000 AS sampleEndAgeMillis
            FROM (SELECT 1) AS anchor
            LEFT JOIN (
                SELECT order_id, accepted_at
                FROM seckill_admission_receipt
                WHERE delivery_pending=TRUE
                ORDER BY accepted_at ASC, order_id ASC
                LIMIT 1
            ) AS p ON TRUE
            """)
    BacklogSample sampleBacklog();

    record Overdue(long activityId, boolean isolated) { }

    @Select("""
            SELECT r.activity_id, (i.order_id IS NOT NULL) AS isolated
            FROM seckill_admission_receipt r
            LEFT JOIN seckill_admission_isolation i
              ON i.order_id=r.order_id AND i.activity_id=r.activity_id AND i.user_id=r.user_id
            WHERE r.delivery_pending=TRUE AND r.accepted_at <= TIMESTAMPADD(MICROSECOND,-(#{maxAgeMs}+1)*1000,SYSDATE(3))
            ORDER BY r.accepted_at LIMIT #{limit}
            """)
    List<Overdue> overdue(@Param("maxAgeMs") long maxAgeMs, @Param("limit") int limit);

    @Insert("""
            INSERT INTO seckill_admission_isolation(order_id,activity_id,user_id,dlq_partition,dlq_offset)
            SELECT r.order_id,r.activity_id,r.user_id,#{partition},#{offset}
            FROM seckill_admission_receipt r
            WHERE r.order_id=#{order} AND r.activity_id=#{activity} AND r.user_id=#{user} AND r.retry_at IS NOT NULL
            ON DUPLICATE KEY UPDATE observed_at=CURRENT_TIMESTAMP(3),dlq_partition=#{partition},dlq_offset=#{offset}
            """)
    int isolate(@Param("order") String order, @Param("activity") long activity, @Param("user") long user,
                @Param("partition") int partition, @Param("offset") long offset);

    @Select("SELECT activity_id,remaining,revision,frozen FROM seckill_admission_inventory WHERE activity_id=#{id} FOR UPDATE")
    Inventory lock(long id);

    @Select("""
            SELECT a.status,a.start_time,a.end_time,a.product_code,s.merchant_id,COALESCE(s.verified,FALSE) AS verified
            FROM seckill_activity a
            LEFT JOIN sku_inventory s ON s.product_code = a.product_code COLLATE utf8mb4_unicode_ci
            WHERE a.id=#{id}
            """)
    ActivityInfo activityInfo(long id);

    String KEYED_RECEIPTS = """
            SELECT user_id,CAST(request_key AS CHAR CHARACTER SET utf8mb4) AS request_key,order_id,FALSE AS active_owner,FALSE AS provisional
            FROM seckill_admission_receipt WHERE activity_id=#{id} AND (user_id,request_key) IN
            <foreach collection="keys" item="key" open="(" separator="," close=")">
              (#{key.userId},CAST(#{key.key} AS BINARY))
            </foreach>
            UNION ALL
            SELECT user_id,CAST(request_key AS CHAR CHARACTER SET utf8mb4),order_id,FALSE,TRUE
            FROM seckill_legacy_request WHERE activity_id=#{id} AND (user_id,request_key) IN
            <foreach collection="keys" item="key" open="(" separator="," close=")">
              (#{key.userId},CAST(#{key.key} AS BINARY))
            </foreach>
            """;

    @Select("<script>" + KEYED_RECEIPTS + "</script>")
    List<ExistingReceipt> keyedReceipts(@Param("id") long id, @Param("keys") Collection<RequestKey> keys);

    @Select("""
            <script>
            SELECT active_user AS user_id,NULL AS request_key,order_id,TRUE AS active_owner,FALSE AS provisional
            FROM seckill_admission_receipt WHERE activity_id=#{id} AND active_user IN
            <foreach collection="users" item="user" open="(" separator="," close=")">#{user}</foreach>
            <if test="keys != null and !keys.isEmpty()"> UNION ALL
            """ + KEYED_RECEIPTS + "</if></script>")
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

    @Insert("""
            <script>INSERT INTO seckill_legacy_request(activity_id,user_id,request_key,order_id) VALUES
            <foreach collection="requests" item="row" separator=",">
              (#{id},#{row.userId},#{row.requestKey},#{row.orderId})
            </foreach>
            ON DUPLICATE KEY UPDATE order_id=IF(order_id=VALUES(order_id),order_id,NULL)</script>
            """)
    void archiveRequests(@Param("id") long id, @Param("requests") List<LegacyRequest> requests);

    @Select("SELECT order_id FROM seckill_legacy_request WHERE activity_id=#{id} AND user_id=#{user} AND request_key=#{key}")
    String archivedReceipt(@Param("id") long id, @Param("user") long user, @Param("key") String key);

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

    @Select("""
            <script>SELECT order_id,user_id,active FROM seckill_admission_receipt FORCE INDEX (PRIMARY)
            WHERE activity_id=#{id} AND order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order}</foreach>
            ORDER BY order_id FOR UPDATE</script>
            """)
    List<ReleaseRow> lockReceipts(@Param("id") long id, @Param("orders") Collection<String> orders);

    @Update("""
            <script>UPDATE seckill_admission_receipt FORCE INDEX (PRIMARY) SET active=FALSE,retry_at=NULL
            WHERE activity_id=#{id} AND active=TRUE AND order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order}</foreach>
            </script>
            """)
    int releaseBatch(@Param("id") long id, @Param("orders") List<String> orders);

    @Update("UPDATE seckill_admission_receipt SET active=FALSE,retry_at=NULL WHERE order_id=#{order}")
    void release(String order);

    @Insert("""
            INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,payload,active,retry_at)
            VALUES(#{order},#{id},#{user},JSON_OBJECT(),FALSE,NULL)
            """)
    void recordClosedStockReturn(@Param("id") long id, @Param("user") long user, @Param("order") String order);

    @Select("SELECT EXISTS(SELECT 1 FROM seckill_admission_receipt WHERE retry_at <= CURRENT_TIMESTAMP(3))")
    @Options(useCache = false)
    boolean hasDueDispatch();

    @Select("""
            SELECT r.order_id,r.payload,
                   EXISTS(SELECT 1 FROM seckill_admission_isolation i
                          WHERE i.order_id=r.order_id AND i.activity_id=r.activity_id AND i.user_id=r.user_id) AS isolated
            FROM seckill_admission_receipt r WHERE r.retry_at <= CURRENT_TIMESTAMP(3)
            ORDER BY r.retry_at,r.order_id LIMIT #{limit} FOR UPDATE SKIP LOCKED
            """)
    List<Dispatch> due(@Param("limit") int limit);

    @Update("""
            <script>UPDATE seckill_admission_receipt FORCE INDEX (PRIMARY) SET retry_at=CURRENT_TIMESTAMP(3)
            WHERE retry_at IS NOT NULL AND order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order}</foreach>
            </script>
            """)
    void expediteRetry(@Param("orders") List<String> orders);

    @Update("""
            <script>UPDATE seckill_admission_receipt FORCE INDEX (PRIMARY) SET retry_at=TIMESTAMPADD(SECOND,30,CURRENT_TIMESTAMP(3))
            WHERE order_id IN <foreach collection="rows" item="row" open="(" separator="," close=")">#{row.orderId}</foreach></script>
            """)
    void lease(@Param("rows") List<Dispatch> rows);

    @Update("""
            <script>UPDATE seckill_admission_receipt FORCE INDEX (PRIMARY) SET retry_at=NULL
            WHERE activity_id=#{id} AND order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order}</foreach> AND retry_at IS NOT NULL</script>
            """)
    void delivered(@Param("id") long id, @Param("orders") List<String> orders);
}
