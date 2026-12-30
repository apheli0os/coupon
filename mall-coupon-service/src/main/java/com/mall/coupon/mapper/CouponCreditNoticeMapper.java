package com.mall.coupon.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

@Mapper
public interface CouponCreditNoticeMapper {
    record Grant(long claimId, long userId, long templateId) { }

    @Select("<script>SELECT claim_id,user_id,template_id FROM coupon_claim_issue WHERE claim_id IN "
            + CouponIssueMapper.IDS + " AND delivered_at IS NOT NULL "
            + "AND (credited_event_due_at IS NOT NULL OR credited_event_sent_at IS NOT NULL)</script>")
    List<Grant> confirmed(@Param("ids") List<Long> ids);

    @Insert("<script>INSERT INTO coupon_credit_notice(claim_id,user_id,template_id) VALUES "
            + "<foreach collection='grants' item='grant' separator=','>"
            + "(#{grant.claimId},#{grant.userId},#{grant.templateId})</foreach> "
            + "ON DUPLICATE KEY UPDATE claim_id=claim_id</script>")
    int recordGrants(@Param("grants") List<Grant> grants);

    @Select("SELECT claim_id,user_id,template_id FROM coupon_credit_notice "
            + "WHERE user_id=#{user} AND claim_id < #{before} ORDER BY claim_id DESC LIMIT #{limit}")
    List<Grant> inbox(@Param("user") long user, @Param("before") long before, @Param("limit") int limit);

    @Select("SELECT COUNT(*) FROM coupon_credit_notice WHERE template_id=#{template}")
    long credited(@Param("template") long template);
}
