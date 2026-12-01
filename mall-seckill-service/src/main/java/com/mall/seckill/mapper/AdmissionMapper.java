package com.mall.seckill.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface AdmissionMapper {
    record Inventory(long activityId, int remaining, long revision, boolean frozen) { }
    record StagedPurchase(boolean reserved, int status, LocalDateTime startTime, LocalDateTime endTime,
                          String previousOrder, String activeOrder, int remaining, long revision, boolean frozen, boolean staged) { }
    record Dispatch(String orderId, String payload) { }

    @Select("""
            SELECT GREATEST(0, COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(accepted_at), CURRENT_TIMESTAMP(3)) DIV 1000, 0))
            FROM seckill_admission_receipt WHERE delivery_pending=TRUE
            """)
    long oldestPendingMillis();

    @Select("SELECT activity_id,remaining,revision,frozen FROM seckill_admission_inventory WHERE activity_id=#{id} FOR UPDATE")
    Inventory lock(long id);

    @Select(value = "CALL mall_stage_seckill_admission_v1(#{id},#{user},#{key},#{order},#{code},#{payload})", affectData = true)
    @Options(flushCache = Options.FlushCachePolicy.TRUE, useCache = false)
    StagedPurchase stage(@Param("id") long id, @Param("user") long user, @Param("key") String key,
                         @Param("order") String order, @Param("code") String code, @Param("payload") String payload);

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

    @Update("UPDATE seckill_admission_inventory SET frozen=TRUE WHERE activity_id=#{id} AND revision=#{revision}")
    int freezeAt(@Param("id") long id, @Param("revision") long revision);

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

    @Select("SELECT active FROM seckill_admission_receipt WHERE activity_id=#{id} AND user_id=#{user} AND order_id=#{order} FOR UPDATE")
    Boolean owns(@Param("id") long id, @Param("user") long user, @Param("order") String order);

    @Update("UPDATE seckill_admission_receipt SET active=FALSE,retry_at=NULL WHERE order_id=#{order}")
    void release(String order);

    @Select("""
            SELECT order_id,payload FROM seckill_admission_receipt WHERE retry_at <= CURRENT_TIMESTAMP(3)
            ORDER BY retry_at,order_id LIMIT 128 FOR UPDATE SKIP LOCKED
            """)
    List<Dispatch> due();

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
