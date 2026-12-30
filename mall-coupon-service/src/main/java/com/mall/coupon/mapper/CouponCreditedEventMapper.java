package com.mall.coupon.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

@Mapper
public interface CouponCreditedEventMapper {
    String IDS = "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>";
    String AVAILABLE = "delivered_at IS NOT NULL AND credited_event_due_at &lt;= CURRENT_TIMESTAMP(3)";
    String LEASED = "credited_event_lease_token=#{token} AND claim_id IN " + IDS + "</script>";

    @Select("""
            SELECT claim_id
            FROM coupon_claim_issue
            WHERE delivered_at IS NOT NULL AND credited_event_due_at <= CURRENT_TIMESTAMP(3)
            ORDER BY credited_event_due_at, claim_id
            LIMIT #{limit} FOR UPDATE SKIP LOCKED
            """)
    List<Long> due(@Param("limit") int limit);

    @Update("<script>UPDATE coupon_claim_issue SET credited_event_lease_token=#{token},"
            + "credited_event_due_at=TIMESTAMPADD(SECOND,30,CURRENT_TIMESTAMP(3)),"
            + "credited_event_attempts=LEAST(credited_event_attempts+1,6)"
            + " WHERE claim_id IN " + IDS + " AND " + AVAILABLE + "</script>")
    int lease(@Param("token") String token, @Param("ids") List<Long> ids);

    @Update("<script>UPDATE coupon_claim_issue SET credited_event_lease_token=NULL,credited_event_due_at=NULL,"
            + "credited_event_sent_at=CURRENT_TIMESTAMP(3) WHERE " + LEASED)
    int markSent(@Param("token") String token, @Param("ids") List<Long> ids);

    @Update("<script>UPDATE coupon_claim_issue SET credited_event_lease_token=NULL,"
            + "credited_event_due_at=TIMESTAMPADD(SECOND,LEAST(60,POWER(2,credited_event_attempts)),CURRENT_TIMESTAMP(3))"
            + " WHERE " + LEASED)
    int retry(@Param("token") String token, @Param("ids") List<Long> ids);
}
