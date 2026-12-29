package com.mall.seckill.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillActivityCounts;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.cursor.Cursor;
import org.apache.ibatis.mapping.ResultSetType;

import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface SeckillActivityMapper extends BaseMapper<SeckillActivity> {

    @Select("SELECT * FROM seckill_activity ORDER BY create_time DESC")
    @Options(fetchSize = Integer.MIN_VALUE, resultSetType = ResultSetType.FORWARD_ONLY, useCache = false)
    Cursor<SeckillActivity> scanByCreationTime();

    @Select("SELECT COUNT(*) AS total, COUNT(CASE WHEN status = 1 THEN 1 END) AS running FROM seckill_activity")
    SeckillActivityCounts counts();

    @Select("""
            <script>
            SELECT * FROM seckill_activity
            <where>
              <if test="activeOnly">status = 1 AND start_time &lt;= NOW() AND end_time &gt; NOW()</if>
              <if test="beforeId != null">AND id &lt; #{beforeId}</if>
            </where>
            ORDER BY id DESC LIMIT #{limit}
            </script>
            """)
    List<SeckillActivity> findPage(@Param("activeOnly") boolean activeOnly, @Param("beforeId") Long beforeId,
            @Param("limit") int limit);

    @Select("SELECT * FROM seckill_activity WHERE id = #{id} FOR UPDATE")
    SeckillActivity findForPublish(long id);

    @Select("""
            SELECT a.id FROM seckill_activity a JOIN seckill_admission_inventory i ON i.activity_id=a.id
            WHERE a.status=0 AND i.frozen=FALSE AND a.start_time<=#{now} AND a.end_time>#{now}
            """)
    List<Long> duePreheats(LocalDateTime now);

    @Select("""
            SELECT a.id FROM seckill_activity a
            JOIN sku_activity_allocation q ON q.activity_id=a.id AND q.closed=FALSE AND q.legacy_quota=FALSE
            LEFT JOIN seckill_admission_inventory i ON i.activity_id=a.id
            WHERE a.status=0 AND a.sold_count=0 AND i.activity_id IS NULL
              AND a.start_time<=#{now} AND a.end_time>#{now}
            """)
    List<Long> dueShardedPreheats(LocalDateTime now);

    record ExpiryCandidate(long id, LocalDateTime endTime, boolean published) { }

    String EXPIRY_WINDOW = """
            SELECT a.id, a.end_time, (a.status=1 OR i.activity_id IS NOT NULL) AS published
            FROM seckill_activity a
            LEFT JOIN seckill_admission_inventory i ON i.activity_id=a.id
            LEFT JOIN sku_activity_allocation q ON q.activity_id=a.id
            WHERE a.id>#{after} AND a.id<=#{through} AND a.end_time<=#{now}
            """;

    @Select("SELECT COALESCE(MAX(id),0) FROM seckill_activity")
    long highestActivityId();

    @Select(EXPIRY_WINDOW + """
            AND (a.status=1 OR (a.status=0 AND (i.activity_id IS NOT NULL
                OR (a.sold_count=0 AND q.closed=FALSE AND q.legacy_quota=FALSE))))
            ORDER BY a.id LIMIT #{limit}
            """)
    List<ExpiryCandidate> dueExpiries(@Param("now") LocalDateTime now, @Param("after") long after,
            @Param("through") long through, @Param("limit") int limit);

    @Select(EXPIRY_WINDOW + """
            AND a.status=0 AND i.activity_id IS NULL
            AND (q.activity_id IS NULL OR q.legacy_quota=TRUE OR (q.closed=FALSE AND a.sold_count>0))
            ORDER BY a.id LIMIT #{limit}
            """)
    List<ExpiryCandidate> legacyExpiryProbes(@Param("now") LocalDateTime now, @Param("after") long after,
            @Param("through") long through, @Param("limit") int limit);

    @Update("UPDATE seckill_activity SET status = #{next}, update_time = NOW() WHERE id = #{id} AND status = #{previous}")
    int changeStatus(@Param("id") long id, @Param("previous") int previous, @Param("next") int next);

    @Select("SELECT id FROM seckill_activity WHERE id = #{activityId} FOR UPDATE")
    Long lockActivity(long activityId);

    @Select("""
            <script>SELECT order_id, quantity FROM seckill_sold_contribution
            WHERE activity_id = #{activityId} AND order_id IN
            <foreach collection="ids" item="id" open="(" separator="," close=")">#{id}</foreach>
            </script>
            """)
    List<SoldContribution> contributions(@Param("activityId") long activityId, @Param("ids") List<String> ids);

    @Insert("""
            <script>INSERT INTO seckill_sold_contribution (activity_id, order_id, quantity) VALUES
            <foreach collection="rows" item="row" separator=",">(#{activityId}, #{row.orderId}, #{row.quantity})</foreach>
            </script>
            """)
    int insertContributions(@Param("activityId") long activityId, @Param("rows") List<SoldContribution> rows);

    @Update("""
            <script>UPDATE seckill_sold_contribution SET quantity=0
            WHERE activity_id=#{activityId} AND quantity &gt; 0 AND order_id IN
            <foreach collection="ids" item="id" open="(" separator="," close=")">#{id}</foreach>
            </script>
            """)
    int cancelContributions(@Param("activityId") long activityId, @Param("ids") List<String> ids);

    @Update("UPDATE seckill_activity SET sold_count=sold_count+#{delta} "
            + "WHERE id=#{activityId} AND sold_count<=total_stock-#{delta}")
    int tryAddSales(@Param("activityId") long activityId, @Param("delta") int delta);

    @Update("UPDATE seckill_activity SET sold_count = sold_count + #{delta} WHERE id = #{activityId}")
    int addContributions(@Param("activityId") long activityId, @Param("delta") int delta);

    /** DB 侧兜底，防止 soldCount 超过 totalStock */
    @Update("UPDATE seckill_activity SET sold_count = sold_count + 1 " +
            "WHERE id = #{id} AND sold_count < total_stock")
    int incrSold(@Param("id") Long id);

    /** 批量累加展示销量，带 total_stock 上限兜底 */
    @Update("UPDATE seckill_activity SET sold_count = LEAST(total_stock, sold_count + #{delta}), update_time = NOW() " +
            "WHERE id = #{id} AND sold_count < total_stock")
    int incrSoldBy(@Param("id") Long id, @Param("delta") int delta);

    /** 取消订单时批量扣减展示销量，保底为 0 */
    @Update("UPDATE seckill_activity SET sold_count = GREATEST(0, sold_count - #{delta}), update_time = NOW() " +
            "WHERE id = #{id} AND sold_count > 0")
    int decrSoldBy(@Param("id") Long id, @Param("delta") int delta);
}
