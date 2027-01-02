package com.mall.order.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.mall.common.message.OrderQueryResult;
import com.mall.order.domain.dto.CheckoutOrderView;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.OrderSweepPage;
import com.mall.order.domain.entity.SeckillOrder;
import org.apache.ibatis.annotations.Arg;
import org.apache.ibatis.annotations.ConstructorArgs;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Lang;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface SeckillOrderMapper extends BaseMapper<SeckillOrder> {
    @Select("SELECT COUNT(*) FROM seckill_order WHERE activity_id=#{id} AND (status IN (0,1,3) OR (status=2 AND stock_restored=0))")
    long outstandingStockCountForCutover(long id);

    String PAYMENT_CUTOFF = "DATE_SUB(NOW(), INTERVAL 15 MINUTE)";
    String PAYMENT_BATCH_KEYS = """
            user_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">
                #{order.userId}
            </foreach>
            AND
            <foreach collection="orders" item="order" open="(" separator=" OR " close=")">
                (order_id = #{order.orderId} AND user_id = #{order.userId}
                 AND CAST(order_id AS BINARY) = CAST(#{order.orderId} AS BINARY))
            </foreach>
            """;
    String CANCEL_PENDING = "UPDATE seckill_order SET status = 2, stock_restored = 0, event_flags = event_flags + 4 " +
            "WHERE order_id = #{orderId} AND user_id = #{userId} AND status = 0";

    default List<SeckillOrder> findPage(Long userId, Integer status, LocalDateTime beforeTime, String beforeId, int limit) {
        return findPageWithinDates(userId, status, beforeTime, beforeId, limit, null, null);
    }

    @Select("""
            <script>
            SELECT order_id, user_id, product_name, total_amount, pay_amount, status, create_time
            FROM seckill_order
            <where>
                <if test="userId != null">user_id = #{userId}</if>
                <if test="status != null">AND status = #{status}</if>
                <if test="fromTime != null">AND create_time &gt;= #{fromTime}</if>
                <if test="untilTime != null">AND create_time &lt; #{untilTime}</if>
                <if test="beforeTime != null">
                    AND (create_time &lt; #{beforeTime}
                        OR (create_time = #{beforeTime} AND order_id &lt; #{beforeId}))
                </if>
            </where>
            ORDER BY create_time DESC, order_id DESC
            LIMIT #{limit}
            </script>
            """)
    List<SeckillOrder> findPageWithinDates(
            @Param("userId") Long userId,
            @Param("status") Integer status,
            @Param("beforeTime") LocalDateTime beforeTime,
            @Param("beforeId") String beforeId,
            @Param("limit") int limit,
            @Param("fromTime") LocalDateTime fromTime,
            @Param("untilTime") LocalDateTime untilTime);

    @Select("""
            <script>SELECT * FROM seckill_order WHERE event_flags = #{flags}
            <if test="after != null">AND order_id &gt; #{after}</if>
            <if test="through != null">AND order_id &lt;= #{through}</if>
            ORDER BY order_id LIMIT #{limit}</script>
            """)
    List<SeckillOrder> pendingEvents(@Param("flags") int flags, @Param("after") String after,
            @Param("through") String through, @Param("limit") int limit);

    @Select("""
            SELECT order_id, user_id, activity_id, quantity, stock_bucket, create_time, coupon_id, pay_time, event_flags
            FROM seckill_order WHERE event_flags IN (1,2,3,4,5)
            ORDER BY event_flags, order_id LIMIT #{limit}
            """)
    List<SeckillOrder> pendingEventWindow(int limit);

    @Select("SELECT order_id FROM seckill_order WHERE event_flags=#{flags} ORDER BY order_id DESC LIMIT 1")
    String lastPendingOrder(int flags);

    record EventAck(String orderId, long userId, int eventFlags) {
        public EventAck {
            if (orderId == null || orderId.isBlank() || userId <= 0 || eventFlags < 1 || eventFlags > 7) {
                throw new IllegalArgumentException("Invalid order event acknowledgment");
            }
        }
    }

    @Select("<script>SELECT order_id AS orderId, user_id AS userId, event_flags AS eventFlags "
            + "FROM seckill_order FORCE INDEX (PRIMARY) WHERE event_flags != 0 AND " + PAYMENT_BATCH_KEYS
            + "ORDER BY order_id FOR UPDATE SKIP LOCKED</script>")
    @Lang(CheckoutBatchLanguageDriver.class)
    List<SeckillOrder> lockPendingEventOwners(@Param("orders") List<EventAck> orders);

    @Update("<script>UPDATE seckill_order SET event_flags = event_flags - (event_flags &amp; CASE "
            + "<foreach collection='orders' item='row' separator=' '>"
            + "WHEN user_id = #{row.userId} AND CAST(order_id AS BINARY) = CAST(#{row.orderId} AS BINARY) "
            + "THEN #{row.eventFlags} </foreach> ELSE 0 END) WHERE " + PAYMENT_BATCH_KEYS + "</script>")
    @Lang(CheckoutBatchLanguageDriver.class)
    int acknowledgeEventMasks(@Param("orders") List<EventAck> orders);

    @Select("<script>SELECT order_id, user_id FROM seckill_order "
            + "WHERE (event_flags &amp; #{flag}) != 0 AND " + PAYMENT_BATCH_KEYS
            + "ORDER BY order_id FOR UPDATE SKIP LOCKED</script>")
    @Lang(CheckoutBatchLanguageDriver.class)
    List<SeckillOrder> lockAcknowledgeableEvents(@Param("flag") int flag, @Param("orders") List<SeckillOrder> orders);

    @Update("<script>UPDATE seckill_order SET event_flags = event_flags - #{flag} "
            + "WHERE (event_flags &amp; #{flag}) != 0 AND " + PAYMENT_BATCH_KEYS + "</script>")
    @Lang(CheckoutBatchLanguageDriver.class)
    int acknowledgeEvents(@Param("flag") int flag, @Param("orders") List<SeckillOrder> orders);

    /** 优先返回有效订单（status=0/1），若全部取消则返回最新一条取消单 */
    @Select("SELECT * FROM seckill_order WHERE activity_id = #{activityId} AND user_id = #{userId} " +
            "ORDER BY status ASC, create_time DESC LIMIT 1")
    SeckillOrder findByActivityAndUser(@Param("activityId") Long activityId, @Param("userId") Long userId);

    String OWNED_RESULT = "SELECT order_id AS orderId, user_id AS userId, status, stock_restored AS stockRestored, "
            + "product_code AS productCode, merchant_id AS merchantId, product_name AS productName, "
            + "total_amount AS totalAmount, coupon_id AS couponId, discount_amount AS discountAmount, pay_amount AS payAmount "
            + "FROM seckill_order WHERE user_id = #{userId} AND order_id = #{orderId}";

    @Select(OWNED_RESULT)
    OrderQueryResult readOwnedResult(@Param("orderId") String orderId, @Param("userId") long userId);

    @Select(OWNED_RESULT + " AND activity_id = #{activityId}")
    OrderQueryResult readReceiptResult(@Param("activityId") Long activityId, @Param("userId") Long userId,
                                       @Param("orderId") String orderId);

    @Select("SELECT * FROM seckill_order WHERE user_id = #{userId} AND order_id = #{orderId} AND activity_id = #{activityId}")
    SeckillOrder findByReceipt(@Param("activityId") Long activityId, @Param("userId") Long userId,
                               @Param("orderId") String orderId);

    @Select("SELECT * FROM seckill_order WHERE order_id = #{orderId} AND user_id = #{userId}")
    SeckillOrder findOwned(@Param("orderId") String orderId, @Param("userId") long userId);

    record OwnedOrderPrecheck(
            String orderId,
            Long userId,
            Long activityId,
            String productCode,
            Long merchantId,
            String productName,
            BigDecimal seckillPrice,
            Integer quantity,
            BigDecimal totalAmount,
            Long couponId,
            BigDecimal discountAmount,
            BigDecimal payAmount,
            Integer stockBucket,
            Integer status,
            Integer stockRestored,
            Integer eventFlags,
            LocalDateTime createTime,
            LocalDateTime payTime,
            boolean charged) {
        public SeckillOrder toOrder() {
            SeckillOrder order = new SeckillOrder();
            order.setOrderId(orderId);
            order.setUserId(userId);
            order.setActivityId(activityId);
            order.setProductCode(productCode);
            order.setMerchantId(merchantId);
            order.setProductName(productName);
            order.setSeckillPrice(seckillPrice);
            order.setQuantity(quantity);
            order.setTotalAmount(totalAmount);
            order.setCouponId(couponId);
            order.setDiscountAmount(discountAmount);
            order.setPayAmount(payAmount);
            order.setStockBucket(stockBucket);
            order.setStatus(status);
            order.setStockRestored(stockRestored);
            order.setEventFlags(eventFlags);
            order.setCreateTime(createTime);
            order.setPayTime(payTime);
            return order;
        }
    }

    String OWNED_ORDER_FIELDS = "SELECT o.order_id, o.user_id, o.activity_id, o.product_code, o.merchant_id, "
            + "o.product_name, o.seckill_price, o.quantity, o.total_amount, o.coupon_id, o.discount_amount, "
            + "o.pay_amount, o.stock_bucket, o.status, o.stock_restored, o.event_flags, o.create_time, o.pay_time, ";

    @Select(OWNED_ORDER_FIELDS
            + "l.user_id AS posting_user, l.order_id AS posting_order, l.captured_amount AS posting_amount, "
            + "l.paid_at AS posted_at, l.refunded_amount AS reversed_amount, l.refunded_at AS reversed_at, "
            + "l.state AS posting_state, l.reason AS posting_reason "
            + "FROM seckill_order o LEFT JOIN order_payment_ledger l "
            + "ON l.user_id = o.user_id AND l.order_id = #{orderId} "
            + "WHERE o.order_id = #{orderId} AND o.user_id = #{userId}")
    CheckoutOrderView checkoutView(@Param("orderId") String orderId, @Param("userId") long userId);

    String OWNED_WITH_CHARGE = OWNED_ORDER_FIELDS + "(c.order_id IS NOT NULL) AS charged "
            + "FROM seckill_order o "
            + "LEFT JOIN local_channel_charge c ON c.user_id = o.user_id AND c.order_id = #{orderId} "
            + "WHERE o.order_id = #{orderId} AND o.user_id = #{userId}";

    @Select(OWNED_WITH_CHARGE)
    @ConstructorArgs({
            @Arg(column = "order_id", javaType = String.class),
            @Arg(column = "user_id", javaType = Long.class),
            @Arg(column = "activity_id", javaType = Long.class),
            @Arg(column = "product_code", javaType = String.class),
            @Arg(column = "merchant_id", javaType = Long.class),
            @Arg(column = "product_name", javaType = String.class),
            @Arg(column = "seckill_price", javaType = BigDecimal.class),
            @Arg(column = "quantity", javaType = Integer.class),
            @Arg(column = "total_amount", javaType = BigDecimal.class),
            @Arg(column = "coupon_id", javaType = Long.class),
            @Arg(column = "discount_amount", javaType = BigDecimal.class),
            @Arg(column = "pay_amount", javaType = BigDecimal.class),
            @Arg(column = "stock_bucket", javaType = Integer.class),
            @Arg(column = "status", javaType = Integer.class),
            @Arg(column = "stock_restored", javaType = Integer.class),
            @Arg(column = "event_flags", javaType = Integer.class),
            @Arg(column = "create_time", javaType = LocalDateTime.class),
            @Arg(column = "pay_time", javaType = LocalDateTime.class),
            @Arg(column = "charged", javaType = boolean.class)
    })
    OwnedOrderPrecheck findOwnedWithCharge(@Param("orderId") String orderId, @Param("userId") long userId);

    String BATCH_ORDER_VALUES = """
            seckill_order (
              order_id, user_id, activity_id, product_code, merchant_id, product_name, seckill_price,
              quantity, total_amount, discount_amount, pay_amount, stock_bucket, status, stock_restored,
              event_flags, create_time
            ) VALUES
            (#{order.orderId}, #{order.userId}, #{order.activityId}, #{order.productCode}, #{order.merchantId},
             #{order.productName}, #{order.seckillPrice}, #{order.quantity}, #{order.totalAmount},
             #{order.discountAmount}, #{order.payAmount}, #{order.stockBucket}, #{order.status},
             #{order.stockRestored}, #{order.eventFlags}, #{order.createTime})
            """;

    @Lang(OrderBatchLanguageDriver.class)
    @Insert("INSERT IGNORE INTO " + BATCH_ORDER_VALUES)
    int insertBatchIgnore(@Param("orders") List<SeckillOrder> orders);

    @Lang(OrderBatchLanguageDriver.class)
    @Insert("INSERT INTO " + BATCH_ORDER_VALUES)
    int insertBatchStrict(@Param("orders") List<SeckillOrder> orders);

    @Insert("INSERT INTO " + BATCH_ORDER_VALUES)
    int insertSingleStrict(@Param("order") SeckillOrder order);

    @Select("""
            <script>
            SELECT order_id, user_id, activity_id, stock_bucket FROM seckill_order
            WHERE order_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order.orderId}</foreach>
            AND user_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">#{order.userId}</foreach>
            </script>
            """)
    List<SeckillOrder> findOwnedBatch(@Param("orders") List<SeckillOrder> orders);

    record LockedPaymentOrder(
            String orderId,
            Long userId,
            Integer status,
            BigDecimal totalAmount,
            BigDecimal payAmount,
            LocalDateTime payTime,
            boolean payable) { }

    record LockedConfirmedOrder(
            String orderId,
            Long userId,
            Integer status,
            Long couponId,
            BigDecimal totalAmount,
            BigDecimal payAmount,
            LocalDateTime payTime,
            boolean payable) { }

    @Select("SELECT order_id, user_id, status, total_amount, pay_amount, pay_time, " +
            "(status = 0 AND create_time > " + PAYMENT_CUTOFF + ") AS payable " +
            "FROM seckill_order WHERE order_id = #{orderId} AND user_id = #{userId} FOR UPDATE")
    LockedPaymentOrder lockOrderForPayment(@Param("orderId") String orderId, @Param("userId") long userId);

    @Select("SELECT order_id, user_id, status, coupon_id, total_amount, pay_amount, pay_time, " +
            "(status = 0 AND create_time > " + PAYMENT_CUTOFF + ") AS payable " +
            "FROM seckill_order WHERE order_id = #{orderId} AND user_id = #{userId} FOR UPDATE")
    LockedConfirmedOrder lockConfirmedOrder(@Param("orderId") String orderId, @Param("userId") long userId);

    @Select("<script>SELECT order_id, user_id, status, coupon_id, total_amount, pay_amount, pay_time, "
            + "(status = 0 AND create_time > " + PAYMENT_CUTOFF + ") AS payable "
            + "FROM seckill_order FORCE INDEX (PRIMARY) WHERE " + PAYMENT_BATCH_KEYS
            + " ORDER BY order_id FOR UPDATE</script>")
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    @Lang(CheckoutBatchLanguageDriver.class)
    List<LockedConfirmedOrder> lockPaymentBatch(@Param("orders") List<Delivery> orders);

    @Select("SELECT order_id FROM seckill_order WHERE order_id = #{orderId} AND user_id = #{userId} FOR UPDATE")
    String lockOwnedForPayment(@Param("orderId") String orderId, @Param("userId") long userId);

    @Select("SELECT order_id FROM seckill_order WHERE order_id = #{orderId} AND user_id = #{userId} " +
            "AND status = 0 AND create_time > " + PAYMENT_CUTOFF)
    String payableOrder(@Param("orderId") String orderId, @Param("userId") long userId);

    String SWEEP_PAGE = """
            <if test="page.after != null">
                AND (create_time &gt; #{page.after.created}
                    OR (create_time = #{page.after.created} AND order_id &gt; #{page.after.orderId}))
            </if>
            <if test="page.through != null">
                AND (create_time &lt; #{page.through.created}
                    OR (create_time = #{page.through.created} AND order_id &lt;= #{page.through.orderId}))
            </if>
            <choose>
                <when test="page.descending">ORDER BY create_time DESC, order_id DESC</when>
                <otherwise>ORDER BY create_time ASC, order_id ASC</otherwise>
            </choose>
            LIMIT #{page.limit}</script>
            """;

    default List<SeckillOrder> findExpiredUnpaid(int limit) {
        return expiredUnpaidPage(OrderSweepPage.first(limit));
    }

    @Select("<script>SELECT * FROM seckill_order FORCE INDEX (idx_status_create_time) "
            + "WHERE status = 0 AND create_time &lt;= " + PAYMENT_CUTOFF + " " + SWEEP_PAGE)
    List<SeckillOrder> expiredUnpaidPage(@Param("page") OrderSweepPage page);

    default List<SeckillOrder> findPendingStockRestore(int limit) {
        return pendingStockRestorePage(OrderSweepPage.first(limit));
    }

    @Select("<script>SELECT * FROM seckill_order WHERE status = 2 AND stock_restored = 0 " + SWEEP_PAGE)
    List<SeckillOrder> pendingStockRestorePage(@Param("page") OrderSweepPage page);

    @Update("UPDATE seckill_order SET status = 1, pay_time = NOW(6), event_flags = event_flags + 2 " +
            "WHERE order_id = #{orderId} AND user_id = #{userId} AND status = 0 AND create_time > " + PAYMENT_CUTOFF)
    int pay(@Param("orderId") String orderId, @Param("userId") long userId);

    @Update("""
            <script>
            UPDATE seckill_order SET status=3
            WHERE order_id=#{orderId} AND user_id=#{userId}
            AND CAST(order_id AS BINARY)=CAST(#{orderId} AS BINARY)
            AND status=0 AND total_amount &gt;= 0
            <choose>
              <when test="couponId == null">
                AND coupon_id IS NULL AND COALESCE(pay_amount, total_amount)=#{amount}
              </when>
              <otherwise>
                AND coupon_id=#{couponId} AND pay_amount=#{amount} AND pay_amount &lt;= total_amount
              </otherwise>
            </choose>
            AND create_time &gt;
            """ + PAYMENT_CUTOFF + "</script>")
    int markConfirmedCapture(@Param("orderId") String orderId, @Param("userId") long userId,
                             @Param("amount") BigDecimal amount, @Param("couponId") Long couponId);

    @Update("UPDATE seckill_order SET status=3 WHERE order_id=#{orderId} AND user_id=#{userId} " +
            "AND status=0 AND create_time > " + PAYMENT_CUTOFF)
    int markCaptured(@Param("orderId") String orderId, @Param("userId") long userId);

    @Update("<script>UPDATE seckill_order FORCE INDEX (PRIMARY) SET status=3 "
            + "WHERE status=0 AND create_time &gt; " + PAYMENT_CUTOFF + " AND " + PAYMENT_BATCH_KEYS + "</script>")
    @Lang(CheckoutBatchLanguageDriver.class)
    int markCapturedBatch(@Param("orders") List<Delivery> orders);

    @Select("SELECT active_flag FROM seckill_order WHERE order_id=#{orderId} AND user_id=#{userId} "
            + "AND status=3 AND CAST(order_id AS BINARY)=CAST(#{orderId} AS BINARY) AND create_time > " + PAYMENT_CUTOFF)
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    Integer confirmedActiveWithinDeadline(@Param("orderId") String orderId, @Param("userId") long userId);

    @Select("SELECT active_flag FROM seckill_order WHERE order_id=#{orderId} AND user_id=#{userId} AND status=3")
    Integer capturedActiveFlag(@Param("orderId") String orderId, @Param("userId") long userId);

    @Select("<script>SELECT COUNT(*) FROM seckill_order FORCE INDEX (PRIMARY) "
            + "WHERE status=3 AND active_flag=1 AND " + PAYMENT_BATCH_KEYS + "</script>")
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    @Lang(CheckoutBatchLanguageDriver.class)
    int countCapturedActiveFlags(@Param("orders") List<Delivery> orders);

    @Select("SELECT status FROM seckill_order WHERE order_id=#{orderId} AND user_id=#{userId}")
    Integer paymentStatus(@Param("orderId") String orderId, @Param("userId") long userId);

    @Select("SELECT COUNT(*) FROM seckill_order WHERE status=3")
    long pendingMerchantPostings();

    @Update("UPDATE seckill_order SET status=1, pay_time=#{paidAt}, event_flags=event_flags+2 " +
            "WHERE order_id=#{orderId} AND user_id=#{userId} AND status=3")
    int postCaptured(@Param("orderId") String orderId, @Param("userId") long userId, @Param("paidAt") LocalDateTime paidAt);

    @Update("""
            <script>
            UPDATE seckill_order FORCE INDEX (PRIMARY) SET status=1, event_flags=event_flags+2,
                pay_time=CASE order_id
                  <foreach collection="orders" item="row">
                      WHEN #{row.orderId} THEN #{row.capturedAt}
                  </foreach>
                  ELSE pay_time END
            WHERE status=3 AND
            """ + PAYMENT_BATCH_KEYS + "</script>")
    @Lang(CheckoutBatchLanguageDriver.class)
    int postCapturedTogether(@Param("orders") List<LocalPaymentMapper.PostingRow> rows);

    @Update("UPDATE seckill_order SET status=2, stock_restored=0, event_flags=event_flags+4 " +
            "WHERE order_id=#{orderId} AND user_id=#{userId} AND status=3")
    int reverseCaptured(@Param("orderId") String orderId, @Param("userId") long userId);

    @Update(CANCEL_PENDING)
    int cancel(@Param("orderId") String orderId, @Param("userId") long userId);

    @Update(CANCEL_PENDING + " AND create_time <= " + PAYMENT_CUTOFF)
    int cancelExpired(@Param("orderId") String orderId, @Param("userId") long userId);

    String BATCH_ORDER_SCOPE = """
            AND stock_bucket &gt;= -1 AND activity_id = #{activity}
            AND user_id IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">
              #{order.userId}
            </foreach>
            AND (order_id, user_id, stock_bucket) IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">
              (#{order.orderId}, #{order.userId}, #{order.stockBucket})
            </foreach></script>
            """;

    @Update("<script>UPDATE seckill_order SET status=2, stock_restored=0, event_flags=event_flags+4 "
            + "WHERE status=0 AND create_time &lt;= " + PAYMENT_CUTOFF + " " + BATCH_ORDER_SCOPE)
    int cancelExpiredBatch(@Param("activity") long activity, @Param("orders") List<SeckillOrder> orders);

    @Update("<script>UPDATE seckill_order SET stock_restored=1 WHERE status=2 AND stock_restored=0 " + BATCH_ORDER_SCOPE)
    int markRestoredBatch(@Param("activity") long activity, @Param("orders") List<SeckillOrder> orders);

    @Update("UPDATE seckill_order SET stock_restored = 1 " +
            "WHERE order_id = #{orderId} AND user_id = #{userId} AND status = 2 AND stock_restored = 0")
    int markStockRestored(@Param("orderId") String orderId, @Param("userId") long userId);

    record BatchCouponBind(String orderId, long userId, long couponId, BigDecimal discountAmount, BigDecimal payAmount) { }

    record DirectCouponBind(String orderId, long userId, long couponId, BigDecimal totalAmount,
                            BigDecimal discountAmount, BigDecimal payAmount) { }

    String COUPON_ASSIGNMENT = "UPDATE seckill_order "
            + "SET coupon_id = #{couponId}, discount_amount = #{discountAmount}, pay_amount = #{payAmount} "
            + "WHERE order_id = #{orderId} AND user_id = #{userId} AND status = 0 AND coupon_id IS NULL "
            + "AND create_time > " + PAYMENT_CUTOFF;

    @Update(COUPON_ASSIGNMENT + " AND NOT EXISTS (SELECT 1 FROM local_channel_charge "
            + "WHERE user_id = #{userId} AND order_id = #{orderId})")
    int applyCouponIfUncharged(BatchCouponBind bind);

    @Update(COUPON_ASSIGNMENT + " AND total_amount = #{totalAmount}"
            + " AND NOT EXISTS (SELECT 1 FROM local_channel_charge "
            + "WHERE user_id = #{userId} AND order_id = #{orderId})")
    int applyCouponDirectly(DirectCouponBind bind);

    @Update(COUPON_ASSIGNMENT)
    int applyCoupon(
            @Param("orderId") String orderId,
            @Param("userId") Long userId,
            @Param("couponId") Long couponId,
            @Param("discountAmount") BigDecimal discountAmount,
            @Param("payAmount") BigDecimal payAmount);

    @Select("<script>SELECT COUNT(*) FROM seckill_order FORCE INDEX (PRIMARY) "
            + "WHERE status = 0 AND create_time &gt; " + PAYMENT_CUTOFF + " AND " + PAYMENT_BATCH_KEYS + "</script>")
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    @Lang(CheckoutBatchLanguageDriver.class)
    int countPayableBatch(@Param("orders") List<Delivery> orders);

    @Select("<script>SELECT COUNT(*) FROM seckill_order FORCE INDEX (PRIMARY) "
            + "WHERE status = 0 AND coupon_id IS NULL AND create_time &gt; " + PAYMENT_CUTOFF
            + " AND " + PAYMENT_BATCH_KEYS + "</script>")
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    @Lang(CheckoutBatchLanguageDriver.class)
    int countBindableBatch(@Param("orders") List<Delivery> orders);

    @Update("<script>"
            + "UPDATE seckill_order FORCE INDEX (PRIMARY) "
            + "SET coupon_id = CASE order_id "
            + "<foreach collection=\"binds\" item=\"bind\">WHEN #{bind.orderId} THEN #{bind.couponId} </foreach>"
            + "ELSE coupon_id END, "
            + "discount_amount = CASE order_id "
            + "<foreach collection=\"binds\" item=\"bind\">WHEN #{bind.orderId} THEN #{bind.discountAmount} </foreach>"
            + "ELSE discount_amount END, "
            + "pay_amount = CASE order_id "
            + "<foreach collection=\"binds\" item=\"bind\">WHEN #{bind.orderId} THEN #{bind.payAmount} </foreach>"
            + "ELSE pay_amount END "
            + "WHERE status = 0 AND coupon_id IS NULL AND create_time &gt; " + PAYMENT_CUTOFF
            + " AND user_id IN <foreach collection=\"binds\" item=\"bind\" open=\"(\" separator=\",\" close=\")\">#{bind.userId}</foreach>"
            + " AND ("
            + "<foreach collection=\"binds\" item=\"bind\" separator=\" OR \">"
            + "(order_id = #{bind.orderId} AND user_id = #{bind.userId} "
            + "AND CAST(order_id AS BINARY) = CAST(#{bind.orderId} AS BINARY))"
            + "</foreach>)"
            + "</script>")
    int applyCouponBatch(@Param("binds") List<BatchCouponBind> binds);
}
