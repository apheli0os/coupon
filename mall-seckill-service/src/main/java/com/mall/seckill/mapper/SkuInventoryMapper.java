package com.mall.seckill.mapper;

import com.mall.seckill.domain.vo.CatalogSku;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface SkuInventoryMapper {
    record Allocation(String productCode, int quantity, boolean closed, boolean legacyQuota) { }
    record Hold(String orderId, String productCode, int quantity, boolean active) { }

    @Select("SELECT product_code,product_name,merchant_id,price,total_stock,available,verified FROM sku_inventory WHERE product_code=#{code}")
    CatalogSku find(String code);

    @Select("SELECT product_code,product_name,merchant_id,price,total_stock,available,verified " +
            "FROM sku_inventory WHERE product_code=#{code} FOR UPDATE")
    CatalogSku lock(String code);

    @Insert("""
            INSERT INTO sku_inventory(product_code,product_name,merchant_id,price,total_stock,available,verified)
            VALUES(#{productCode},#{productName},#{merchantId},#{price},#{totalStock},#{available},#{verified})
            """)
    void register(CatalogSku sku);

    @Update("UPDATE sku_inventory SET verified=TRUE,total_stock=#{total},available=#{free} WHERE product_code=#{code} AND verified=FALSE")
    void verify(@Param("code") String code, @Param("total") int total, @Param("free") int free);

    @Update("UPDATE sku_inventory SET total_stock=total_stock+#{qty},verified=FALSE WHERE product_code=#{code}")
    void quarantineLegacyQuota(@Param("code") String code, @Param("qty") int qty);

    @Update("UPDATE sku_inventory SET available=available-#{qty} WHERE product_code=#{code} AND available>=#{qty}")
    int take(@Param("code") String code, @Param("qty") int qty);

    @Update("UPDATE sku_inventory SET available=available+#{qty} WHERE product_code=#{code}")
    int giveBack(@Param("code") String code, @Param("qty") int qty);

    @Insert("INSERT INTO sku_activity_allocation(activity_id,product_code,quantity,legacy_quota) VALUES(#{id},#{code},#{qty},#{legacy})")
    void allocate(@Param("id") long id, @Param("code") String code, @Param("qty") int qty, @Param("legacy") boolean legacy);

    @Select("SELECT product_code,quantity,closed,legacy_quota FROM sku_activity_allocation WHERE activity_id=#{id} FOR UPDATE")
    Allocation allocation(long id);

    @Update("UPDATE sku_activity_allocation SET closed=TRUE WHERE activity_id=#{id} AND closed=FALSE")
    void close(long id);

    @Select("""
            SELECT order_id,JSON_UNQUOTE(JSON_EXTRACT(payload,'$.productCode')) AS product_code,
            CAST(JSON_EXTRACT(payload,'$.quantity') AS SIGNED) AS quantity,active
            FROM seckill_admission_receipt WHERE activity_id=0 AND user_id=#{user} AND request_key=#{key} FOR UPDATE
            """)
    Hold byRequest(@Param("user") long user, @Param("key") String key);

    @Select("""
            SELECT JSON_UNQUOTE(JSON_EXTRACT(payload,'$.productCode'))
            FROM seckill_admission_receipt WHERE activity_id=0 AND user_id=#{user} AND order_id=#{order}
            """)
    String reservedProduct(@Param("user") long user, @Param("order") String order);

    @Select("""
            SELECT order_id,JSON_UNQUOTE(JSON_EXTRACT(payload,'$.productCode')) AS product_code,
            CAST(JSON_EXTRACT(payload,'$.quantity') AS SIGNED) AS quantity,active
            FROM seckill_admission_receipt WHERE activity_id=0 AND user_id=#{user} AND order_id=#{order} FOR UPDATE
            """)
    Hold byOrder(@Param("user") long user, @Param("order") String order);
}
