package com.mall.coupon.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

@Mapper
public interface CouponMerchantMapper {

    @Select("SELECT merchant_id FROM coupon_merchant_account WHERE user_id = #{userId} AND binding_version = #{version}")
    Long findMerchant(@Param("userId") long userId, @Param("version") String version);

    @Select("SELECT credential_hash, binding_version FROM coupon_merchant_account WHERE user_id = #{userId}")
    Credential credentials(@Param("userId") long userId);

    record Credential(String hash, String version) { }

    @Insert("INSERT INTO coupon_merchant_account(user_id, merchant_id, credential_hash, binding_version) " +
            "VALUES(#{userId}, #{merchantId}, #{hash}, #{version}) ON DUPLICATE KEY UPDATE " +
            "merchant_id = VALUES(merchant_id), credential_hash = VALUES(credential_hash), binding_version = VALUES(binding_version)")
    int bind(@Param("userId") long userId, @Param("merchantId") long merchantId, @Param("hash") String hash,
             @Param("version") String version);
}
