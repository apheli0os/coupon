package com.mall.coupon.mapper;

import com.mall.coupon.domain.model.CouponIssue;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

@Mapper
public interface CouponIssueMapper {

    String FIELDS = "claim_id,template_id,user_id,merchant_id,request_key,user_ordinal,payload,trace_id,attempts,"
            + "(delivered_at IS NOT NULL) AS delivered";
    String BY_REQUEST = " FROM coupon_claim_issue WHERE template_id=#{template} AND user_id=#{user} AND request_key=#{key}";
    String IDS = "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>";
    String CONFIRM_PENDING = "WHERE claim_id IN " + IDS + " AND template_id=#{template} AND delivered_at IS NULL "
            + "AND accepted_at &lt;= CURRENT_TIMESTAMP(3)</script>";

    record Position(long userId, long total) { }

    record Quota(long pending, long lastOrdinal, Long previousClaim) { }

    record BatchQuota(Long userId, Long lastOrdinal, Long pending) { }

    record ReceiptStatus(long claimId, boolean delivered) { }

    record RequestKey(long buyer, String key) { }

    record TemplateSummary(long id, Long merchantId) { }

    record ExpediteState(long claimId, long templateId, long userId, Long merchantId, String requestKey,
                         long userOrdinal, String payload, String traceId, int attempts,
                         boolean delivered, boolean quarantined, boolean recoveryLeased, boolean clockDeferred) {

        public CouponIssue issue() {
            return new CouponIssue(claimId, templateId, userId, merchantId, requestKey,
                    userOrdinal, payload, traceId, attempts, delivered);
        }
    }

    record BacklogSample(
            long queryStartMillis,
            long sampleEndMillis,
            Long oldestClaimId,
            Long oldestAcceptedMillis,
            Long queryStartAgeMillis,
            Long sampleEndAgeMillis) { }

    @Select("<script>SELECT " + FIELDS + " FROM coupon_claim_issue WHERE template_id=#{template} AND "
            + "<foreach collection='keys' item='r' open='(' separator=' OR ' close=')'>"
            + "(user_id=#{r.buyer} AND request_key=#{r.key})</foreach></script>")
    List<CouponIssue> requests(@Param("template") long template, @Param("keys") List<RequestKey> keys);

    @Select("""
            SELECT COUNT(*) AS pending,
                   COALESCE((SELECT MAX(p.user_ordinal) FROM coupon_claim_issue p
                             WHERE p.template_id=#{template} AND p.user_id=#{user}),0) AS last_ordinal,
                   (SELECT r.claim_id FROM coupon_claim_issue r
                    WHERE r.template_id=#{template} AND r.user_id=#{user} AND r.request_key=#{key}) AS previous_claim
            FROM coupon_claim_issue s WHERE s.template_id=#{template} AND s.delivered_at IS NULL
            """)
    Quota quota(@Param("template") long template, @Param("user") long user, @Param("key") String key);

    @Select("SELECT " + FIELDS + BY_REQUEST)
    CouponIssue request(@Param("template") long template, @Param("user") long user, @Param("key") String key);

    @Select("SELECT claim_id,(delivered_at IS NOT NULL) AS delivered" + BY_REQUEST)
    ReceiptStatus receiptStatus(@Param("template") long template, @Param("user") long user, @Param("key") String key);

    @Select("SELECT id,merchant_id FROM coupon_template WHERE id=#{template}")
    TemplateSummary templateSummary(@Param("template") long template);

    @Select("SELECT " + FIELDS + ",(last_failure IS NOT NULL) AS quarantined,"
            + "(delivered_at IS NULL AND attempts > 0 AND retry_at > CURRENT_TIMESTAMP(3)) AS recovery_leased,"
            + "(delivered_at IS NULL AND accepted_at > CURRENT_TIMESTAMP(3)) AS clock_deferred" + BY_REQUEST)
    ExpediteState expediteState(@Param("template") long template, @Param("user") long user, @Param("key") String key);

    @Update("UPDATE coupon_claim_issue SET retry_at=CURRENT_TIMESTAMP(3) + INTERVAL '30' SECOND,"
            + "attempts=attempts+1 WHERE claim_id=#{claimId} AND template_id=#{template} "
            + "AND user_id=#{user} AND request_key=#{key} AND delivered_at IS NULL "
            + "AND last_failure IS NULL AND accepted_at <= CURRENT_TIMESTAMP(3) "
            + "AND attempts=#{expectedAttempts} AND (attempts=0 OR retry_at <= CURRENT_TIMESTAMP(3))")
    int leaseForExpedite(@Param("template") long template, @Param("user") long user,
                         @Param("key") String key, @Param("claimId") long claimId,
                         @Param("expectedAttempts") int expectedAttempts);

    @Update("<script>UPDATE coupon_claim_issue "
            + "SET retry_at=CURRENT_TIMESTAMP(3) + "
            + "<choose>"
            + "<when test='backoffSeconds &lt;= 2'>INTERVAL '2' SECOND</when>"
            + "<when test='backoffSeconds == 3'>INTERVAL '3' SECOND</when>"
            + "<when test='backoffSeconds == 4'>INTERVAL '4' SECOND</when>"
            + "<otherwise>INTERVAL '5' SECOND</otherwise>"
            + "</choose> "
            + "WHERE claim_id=#{claimId} AND template_id=#{template} "
            + "AND user_id=#{user} AND request_key=#{key} AND delivered_at IS NULL "
            + "AND last_failure IS NULL AND accepted_at &lt;= CURRENT_TIMESTAMP(3) "
            + "AND attempts=#{expectedAttempts}+1 "
            + "AND retry_at &gt; CURRENT_TIMESTAMP(3) + "
            + "<choose>"
            + "<when test='backoffSeconds &lt;= 2'>INTERVAL '2' SECOND</when>"
            + "<when test='backoffSeconds == 3'>INTERVAL '3' SECOND</when>"
            + "<when test='backoffSeconds == 4'>INTERVAL '4' SECOND</when>"
            + "<otherwise>INTERVAL '5' SECOND</otherwise>"
            + "</choose></script>")
    int releaseExpediteLease(@Param("template") long template, @Param("user") long user,
                             @Param("key") String key, @Param("claimId") long claimId,
                             @Param("expectedAttempts") int expectedAttempts,
                             @Param("backoffSeconds") int backoffSeconds);

    @Select("SELECT " + FIELDS + " FROM coupon_claim_issue WHERE claim_id=#{id}")
    CouponIssue find(@Param("id") long id);

    @Select("<script>SELECT " + FIELDS + " FROM coupon_claim_issue WHERE claim_id IN " + IDS + "</script>")
    List<CouponIssue> entries(@Param("ids") List<Long> ids);

    @Select("<script>SELECT user_id, MAX(user_ordinal) AS total FROM coupon_claim_issue "
            + "WHERE template_id=#{template} AND user_id IN " + IDS + " GROUP BY user_id</script>")
    List<Position> positions(@Param("template") long template, @Param("ids") List<Long> ids);

    @Select("<script>SELECT NULL AS user_id, NULL AS last_ordinal, COUNT(*) AS pending "
            + "FROM coupon_claim_issue WHERE template_id=#{template} AND delivered_at IS NULL "
            + "UNION ALL SELECT user_id, MAX(user_ordinal), NULL FROM coupon_claim_issue "
            + "WHERE template_id=#{template} AND user_id IN " + IDS + " GROUP BY user_id</script>")
    List<BatchQuota> batchQuota(@Param("template") long template, @Param("ids") List<Long> ids);

    @Select("SELECT COUNT(*) FROM coupon_claim_issue WHERE template_id=#{template} AND delivered_at IS NULL")
    long pending(@Param("template") long template);

    @Select("SELECT COUNT(*) FROM coupon_claim_issue WHERE delivered_at IS NULL")
    long outstanding();

    @Select("SELECT COALESCE(FLOOR(TIMESTAMPDIFF(MICROSECOND,MIN(accepted_at),CURRENT_TIMESTAMP(3)) / 1000),0)"
            + " FROM coupon_claim_issue WHERE delivered_at IS NULL")
    long oldestMillis();

    @Select("""
            SELECT
                FLOOR(TIMESTAMPDIFF(MICROSECOND, TIMESTAMP '1970-01-01 00:00:00', CURRENT_TIMESTAMP(3)) / 1000) AS queryStartMillis,
                FLOOR(TIMESTAMPDIFF(MICROSECOND, TIMESTAMP '1970-01-01 00:00:00', SYSDATE(3)) / 1000) AS sampleEndMillis,
                p.claim_id AS oldestClaimId,
                FLOOR(TIMESTAMPDIFF(MICROSECOND, TIMESTAMP '1970-01-01 00:00:00', p.accepted_at) / 1000) AS oldestAcceptedMillis,
                FLOOR(TIMESTAMPDIFF(MICROSECOND, p.accepted_at, CURRENT_TIMESTAMP(3)) / 1000) AS queryStartAgeMillis,
                FLOOR(TIMESTAMPDIFF(MICROSECOND, p.accepted_at, SYSDATE(3)) / 1000) AS sampleEndAgeMillis
            FROM (SELECT 1 AS anchor_row) AS anchor
            LEFT JOIN (
                SELECT claim_id, accepted_at
                FROM coupon_claim_issue
                WHERE delivered_at IS NULL
                ORDER BY accepted_at ASC, claim_id ASC
                LIMIT 1
            ) AS p ON 1 = 1
            """)
    BacklogSample sampleBacklog();

    @Insert("""
            <script>INSERT INTO coupon_claim_issue
              (claim_id,template_id,user_id,merchant_id,request_key,user_ordinal,payload,trace_id,retry_at) VALUES
            <foreach collection='issues' item='r' separator=','>
              (#{r.claimId},#{r.templateId},#{r.userId},#{r.merchantId},#{r.requestKey},#{r.userOrdinal},
               #{r.payload},#{r.traceId},TIMESTAMPADD(SECOND,5,CURRENT_TIMESTAMP(3)))
            </foreach></script>
            """)
    int insert(@Param("issues") List<CouponIssue> issues);

    @Update("<script>UPDATE coupon_claim_issue SET delivered_at=CURRENT_TIMESTAMP(3),retry_at=NULL,last_failure=NULL "
            + CONFIRM_PENDING)
    int confirm(@Param("template") long template, @Param("ids") List<Long> ids);

    @Update("<script>UPDATE coupon_claim_issue SET delivered_at=CURRENT_TIMESTAMP(3),retry_at=NULL,last_failure=NULL,"
            + "credited_event_due_at=CURRENT_TIMESTAMP(3) " + CONFIRM_PENDING)
    int confirmWithCreditedEvent(@Param("template") long template, @Param("ids") List<Long> ids);

    @Update("<script>UPDATE coupon_claim_issue SET retry_at=accepted_at WHERE template_id=#{template} "
            + "AND claim_id IN " + IDS + " AND delivered_at IS NULL AND attempts=0 AND retry_at &gt; accepted_at</script>")
    int expediteClockRetry(@Param("template") long template, @Param("ids") List<Long> ids);

    @Update("""
            <script>UPDATE coupon_claim_issue SET retry_at=accepted_at
            WHERE template_id=#{template} AND delivered_at IS NULL AND retry_at &gt; accepted_at AND
            <foreach collection="snapshots" item="row" open="(" separator=" OR " close=")">
              (claim_id=#{row.claimId} AND attempts=#{row.attempts}+1)
            </foreach></script>
            """)
    int rescheduleLeasedClockRetry(@Param("template") long template,
                                   @Param("snapshots") List<CouponIssue> preLeaseSnapshots);

    @Select("SELECT " + FIELDS + " FROM coupon_claim_issue WHERE retry_at <= CURRENT_TIMESTAMP(3) "
            + "AND accepted_at <= CURRENT_TIMESTAMP(3) "
            + "ORDER BY retry_at,claim_id LIMIT #{limit} FOR UPDATE SKIP LOCKED")
    List<CouponIssue> due(@Param("limit") int limit);

    @Update("<script>UPDATE coupon_claim_issue SET retry_at=CURRENT_TIMESTAMP(3) + INTERVAL '30' SECOND,"
            + "attempts=attempts+1 WHERE claim_id IN " + IDS + " AND delivered_at IS NULL</script>")
    int lease(@Param("ids") List<Long> ids);

    @Update("UPDATE coupon_claim_issue SET last_failure=#{reason} WHERE claim_id=#{id} AND delivered_at IS NULL")
    int recordFailure(@Param("id") long id, @Param("reason") String reason);
}
