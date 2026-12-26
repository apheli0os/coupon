package com.mall.coupon.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

@Mapper
public interface CouponTemplateBucketMapper {

    record BucketRow(long templateId, int bucketId, int quota, int issued, int confirmed) {
        public int remaining() {
            return quota - issued;
        }
    }

    record BucketDelta(int bucketId, int delta) { }

    record Usage(int bucketId, long issued, long confirmed) { }

    @Select("""
            SELECT MOD(user_id, #{count}) AS bucket_id, COUNT(*) AS issued, COUNT(delivered_at) AS confirmed
            FROM coupon_claim_issue WHERE template_id = #{templateId}
            GROUP BY bucket_id
            """)
    List<Usage> usage(@Param("templateId") long templateId, @Param("count") int count);

    @Select("""
            <script>
            SELECT bucket_id FROM coupon_template_bucket
            WHERE template_id = #{templateId} AND bucket_id IN
            <foreach collection="ids" item="id" open="(" separator="," close=")">#{id}</foreach>
            ORDER BY bucket_id FOR UPDATE
            </script>
            """)
    List<Integer> lockForConfirmation(@Param("templateId") long templateId, @Param("ids") List<Integer> ids);

    @Insert("""
            <script>
            INSERT INTO coupon_template_bucket(template_id, bucket_id, quota, issued, confirmed) VALUES
            <foreach collection="rows" item="row" separator=",">
                (#{row.templateId}, #{row.bucketId}, #{row.quota}, #{row.issued}, #{row.confirmed})
            </foreach>
            </script>
            """)
    int insertBuckets(@Param("rows") List<BucketRow> rows);

    @Select("""
            SELECT template_id, bucket_id, quota, issued, confirmed
            FROM coupon_template_bucket
            WHERE template_id = #{templateId} AND bucket_id = #{bucketId}
            FOR UPDATE
            """)
    BucketRow lockBucket(@Param("templateId") long templateId, @Param("bucketId") int bucketId);

    @Select("""
            SELECT template_id, bucket_id, quota, issued, confirmed
            FROM coupon_template_bucket
            WHERE template_id = #{templateId}
            ORDER BY bucket_id
            FOR UPDATE
            """)
    List<BucketRow> lockAllBuckets(@Param("templateId") long templateId);

    @Select("""
            SELECT template_id, bucket_id, quota, issued, confirmed
            FROM coupon_template_bucket
            WHERE template_id = #{templateId}
            ORDER BY bucket_id
            """)
    List<BucketRow> listBuckets(@Param("templateId") long templateId);

    @Update("""
            UPDATE coupon_template_bucket
            SET issued = issued + #{delta}
            WHERE template_id = #{templateId} AND bucket_id = #{bucketId}
              AND issued + #{delta} <= quota
            """)
    int reserveQuota(@Param("templateId") long templateId, @Param("bucketId") int bucketId, @Param("delta") int delta);

    @Update("""
            UPDATE coupon_template_bucket
            SET confirmed = confirmed + #{delta}
            WHERE template_id = #{templateId} AND bucket_id = #{bucketId}
              AND confirmed + #{delta} <= issued
            """)
    int confirmIssued(@Param("templateId") long templateId, @Param("bucketId") int bucketId, @Param("delta") int delta);

    @Update("""
            <script>
            UPDATE coupon_template_bucket
            SET confirmed = confirmed + CASE bucket_id
            <foreach collection="deltas" item="item">
                WHEN #{item.bucketId} THEN #{item.delta}
            </foreach>
            END
            WHERE template_id = #{templateId}
              AND bucket_id IN
            <foreach collection="deltas" item="item" open="(" separator="," close=")">#{item.bucketId}</foreach>
              AND confirmed + CASE bucket_id
            <foreach collection="deltas" item="item">
                WHEN #{item.bucketId} THEN #{item.delta}
            </foreach>
            END &lt;= issued
            </script>
            """)
    int confirmIssuedBatch(@Param("templateId") long templateId, @Param("deltas") List<BucketDelta> deltas);

    @Update("""
            UPDATE coupon_template_bucket
            SET quota = quota + #{delta}
            WHERE template_id = #{templateId} AND bucket_id = #{bucketId}
              AND quota + #{delta} >= issued
            """)
    int adjustQuota(@Param("templateId") long templateId, @Param("bucketId") int bucketId, @Param("delta") int delta);

    @Select("SELECT COALESCE(SUM(quota), 0) FROM coupon_template_bucket WHERE template_id = #{templateId}")
    long sumQuota(@Param("templateId") long templateId);

    @Select("SELECT COALESCE(SUM(issued), 0) FROM coupon_template_bucket WHERE template_id = #{templateId}")
    long sumIssued(@Param("templateId") long templateId);

    @Select("SELECT COALESCE(SUM(confirmed), 0) FROM coupon_template_bucket WHERE template_id = #{templateId}")
    long sumConfirmed(@Param("templateId") long templateId);
}
