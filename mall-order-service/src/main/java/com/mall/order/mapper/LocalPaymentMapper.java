package com.mall.order.mapper;

import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.ConfirmationRead;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.DetailRead;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.dto.LocalPayment.State;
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
public interface LocalPaymentMapper {

    record BatchCharge(long userId, String orderId, BigDecimal amount) { }

    record PostingRow(long userId, String orderId, BigDecimal capturedAmount, LocalDateTime capturedAt) { }

    String POSTING_KEYS = """
            <foreach collection="rows" item="row" separator="," open="(" close=")">
                (#{row.userId}, #{row.orderId})
            </foreach>
            """;
    String POSTING_USERS = """
            <foreach collection="rows" item="row" separator="," open="(" close=")">
                #{row.userId}
            </foreach>
            """;
    String BATCH_USERS = """
            <foreach collection="orders" item="order" separator="," open="(" close=")">
                #{order.userId}
            </foreach>
            """;

    @Select("""
            <script>
            SELECT c.user_id,c.order_id,c.captured_amount,c.captured_at
            FROM local_channel_charge c
            LEFT JOIN order_payment_ledger l ON l.user_id=c.user_id AND l.order_id=c.order_id
            WHERE c.refunded_at IS NULL AND c.next_attempt IS NOT NULL AND l.order_id IS NULL
              AND c.user_id IN """ + POSTING_USERS + " AND (c.user_id,c.order_id) IN "
            + POSTING_KEYS + "</script>")
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    @Lang(CheckoutBatchLanguageDriver.class)
    List<PostingRow> postingRows(@Param("rows") List<Delivery> rows);

    @Insert("""
            <script>
            INSERT INTO order_payment_ledger(user_id, order_id, captured_amount, paid_at, state, reason) VALUES
            <foreach collection="rows" item="row" separator=",">
                (#{row.userId},#{row.orderId},#{row.capturedAmount},#{row.capturedAt},'PAID','SETTLED')
            </foreach>
            </script>
            """)
    @Lang(CheckoutBatchLanguageDriver.class)
    int enterPosted(@Param("rows") List<PostingRow> rows);

    @Update("<script>UPDATE local_channel_charge SET next_attempt=NULL WHERE refunded_at IS NULL "
            + "AND next_attempt IS NOT NULL AND user_id IN " + POSTING_USERS
            + " AND (user_id,order_id) IN " + POSTING_KEYS + "</script>")
    @Lang(CheckoutBatchLanguageDriver.class)
    int acknowledgePosted(@Param("rows") List<PostingRow> rows);

    String OWNED = " WHERE user_id = #{userId} AND order_id = #{orderId}";
    String PAGE = " WHERE user_id = #{userId} AND order_id > #{after} ORDER BY order_id LIMIT #{limit}";
    String CHANNEL = "SELECT order_id, captured_amount, captured_at, refunded_at FROM local_channel_charge";
    String MERCHANT = "SELECT order_id, captured_amount, paid_at, refunded_amount, refunded_at, state, reason FROM order_payment_ledger";
    String CONFIRMATION = "SELECT c.order_id AS channel_order_id, c.captured_amount AS channel_amount, c.captured_at, "
            + "c.refunded_at AS channel_refunded_at, l.order_id AS ledger_order_id, l.captured_amount AS ledger_amount, "
            + "l.paid_at, l.refunded_amount, l.refunded_at AS ledger_refunded_at, l.state, l.reason "
            + "FROM local_channel_charge c LEFT JOIN order_payment_ledger l "
            + "ON c.user_id = l.user_id AND c.order_id = l.order_id "
            + "WHERE c.user_id = #{userId} AND c.order_id = #{orderId}";
    String DETAIL = "SELECT o.order_id AS owned_order_id, l.order_id AS ledger_order_id, l.captured_amount, "
            + "l.paid_at, l.refunded_amount, l.refunded_at, l.state, l.reason "
            + "FROM seckill_order o LEFT JOIN order_payment_ledger l "
            + "ON l.user_id = o.user_id AND l.order_id = #{orderId} "
            + "WHERE o.order_id = #{orderId} AND o.user_id = #{userId}";
    String CAPTURE_IF_PAYABLE = "INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) "
            + "SELECT user_id, order_id, #{amount}, NOW(6) + INTERVAL 5 SECOND "
            + "FROM seckill_order FORCE INDEX (PRIMARY) "
            + "WHERE order_id = #{orderId} AND user_id = #{userId} "
            + "AND CAST(order_id AS BINARY) = CAST(#{orderId} AS BINARY) "
            + "AND status = 0 AND create_time > " + SeckillOrderMapper.PAYMENT_CUTOFF;
    String CAPTURE_IF_ABSENT = "INSERT IGNORE INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) "
            + "VALUES(#{userId}, #{orderId}, #{amount}, NOW(6) + INTERVAL 5 SECOND)";

    @Select(CHANNEL + OWNED)
    Charge charge(@Param("userId") long userId, @Param("orderId") String orderId);

    @Select(MERCHANT + OWNED)
    Ledger ledger(@Param("userId") long userId, @Param("orderId") String orderId);

    @Select(CONFIRMATION)
    @ConstructorArgs({
            @Arg(column = "channel_order_id", javaType = String.class),
            @Arg(column = "channel_amount", javaType = BigDecimal.class),
            @Arg(column = "captured_at", javaType = LocalDateTime.class),
            @Arg(column = "channel_refunded_at", javaType = LocalDateTime.class),
            @Arg(column = "ledger_order_id", javaType = String.class),
            @Arg(column = "ledger_amount", javaType = BigDecimal.class),
            @Arg(column = "paid_at", javaType = LocalDateTime.class),
            @Arg(column = "refunded_amount", javaType = BigDecimal.class),
            @Arg(column = "ledger_refunded_at", javaType = LocalDateTime.class),
            @Arg(column = "state", javaType = State.class),
            @Arg(column = "reason", javaType = Reason.class)
    })
    ConfirmationRead confirmation(@Param("userId") long userId, @Param("orderId") String orderId);

    @Select(DETAIL)
    @ConstructorArgs({
            @Arg(column = "owned_order_id", javaType = String.class),
            @Arg(column = "ledger_order_id", javaType = String.class),
            @Arg(column = "captured_amount", javaType = BigDecimal.class),
            @Arg(column = "paid_at", javaType = LocalDateTime.class),
            @Arg(column = "refunded_amount", javaType = BigDecimal.class),
            @Arg(column = "refunded_at", javaType = LocalDateTime.class),
            @Arg(column = "state", javaType = State.class),
            @Arg(column = "reason", javaType = Reason.class)
    })
    DetailRead detail(@Param("userId") long userId, @Param("orderId") String orderId);

    @Insert("""
            INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt)
            VALUES(#{userId}, #{orderId}, #{amount}, NOW(6) + INTERVAL 5 SECOND)
            """)
    int capture(@Param("userId") long userId, @Param("orderId") String orderId, @Param("amount") BigDecimal amount);

    @Insert("""
            INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt)
            SELECT user_id, order_id, COALESCE(pay_amount, total_amount), NOW(6) + INTERVAL 5 SECOND
            FROM seckill_order
            WHERE order_id=#{orderId} AND user_id=#{userId}
            AND CAST(order_id AS BINARY)=CAST(#{orderId} AS BINARY)
            AND status=3 AND active_flag=1 AND create_time >
            """ + SeckillOrderMapper.PAYMENT_CUTOFF)
    int captureMarkedOrder(@Param("userId") long userId, @Param("orderId") String orderId);

    record ConfirmedRow(long userId, String orderId, BigDecimal capturedAmount, Long couponId) { }

    @Update("""
            <script>
            UPDATE seckill_order FORCE INDEX (PRIMARY) SET status=3
            WHERE status=0 AND total_amount &gt;= 0 AND create_time &gt;
            """ + SeckillOrderMapper.PAYMENT_CUTOFF + """
             AND
            <foreach collection="orders" item="item" open="(" separator=" OR " close=")">
                (order_id=#{item.orderId} AND user_id=#{item.userId}
                 AND CAST(order_id AS BINARY)=CAST(#{item.orderId} AS BINARY)
                 AND ((coupon_id IS NULL AND #{item.couponId,jdbcType=BIGINT} IS NULL
                       AND COALESCE(pay_amount,total_amount)=#{item.capturedAmount})
                     OR (coupon_id=#{item.couponId,jdbcType=BIGINT} AND pay_amount=#{item.capturedAmount}
                         AND pay_amount &lt;= total_amount)))
            </foreach>
            ORDER BY order_id
            </script>
            """)
    @Lang(CheckoutBatchLanguageDriver.class)
    int markConfirmedBatch(@Param("orders") List<ConfirmedRow> orders);

    @Insert("<script>INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) "
            + "SELECT user_id, order_id, COALESCE(pay_amount,total_amount), NOW(6) + INTERVAL 5 SECOND "
            + "FROM seckill_order FORCE INDEX (PRIMARY) WHERE status=3 AND active_flag=1 AND create_time &gt; "
            + SeckillOrderMapper.PAYMENT_CUTOFF + " AND " + SeckillOrderMapper.PAYMENT_BATCH_KEYS
            + " ORDER BY order_id</script>")
    @Lang(CheckoutBatchLanguageDriver.class)
    int captureMarkedBatch(@Param("orders") List<ConfirmedRow> orders);

    @Insert(CAPTURE_IF_ABSENT)
    int captureIfAbsent(@Param("userId") long userId, @Param("orderId") String orderId, @Param("amount") BigDecimal amount);

    @Insert(CAPTURE_IF_PAYABLE)
    int captureIfPayable(@Param("userId") long userId, @Param("orderId") String orderId, @Param("amount") BigDecimal amount);

    @Select("""
            <script>
            SELECT NOT EXISTS (
                SELECT 1 FROM local_channel_charge FORCE INDEX (PRIMARY)
                WHERE user_id IN """ + BATCH_USERS + """
                  AND (user_id, order_id) IN
                <foreach collection="orders" item="order" open="(" separator="," close=")">
                    (#{order.userId}, #{order.orderId})
                </foreach>
            ) AND (
                SELECT COUNT(*) FROM seckill_order FORCE INDEX (PRIMARY)
                WHERE status = 0 AND create_time > """ + " " + SeckillOrderMapper.PAYMENT_CUTOFF + " AND "
            + SeckillOrderMapper.PAYMENT_BATCH_KEYS + ") = #{expectedCount}</script>")
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    boolean canCaptureBatch(@Param("orders") List<Delivery> orders, @Param("expectedCount") int expectedCount);

    @Select("""
            <script>
            SELECT COUNT(*) FROM local_channel_charge FORCE INDEX (PRIMARY)
            WHERE user_id IN """ + BATCH_USERS + """
              AND (user_id, order_id) IN
            <foreach collection="orders" item="order" open="(" separator="," close=")">
                (#{order.userId}, #{order.orderId})
            </foreach>
            </script>""")
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    int countBatchCharges(@Param("orders") List<Delivery> orders);

    @Select("""
            <script>
            SELECT NOT EXISTS (
                SELECT 1 FROM local_channel_charge FORCE INDEX (PRIMARY)
                WHERE user_id IN """ + BATCH_USERS + """
                  AND (user_id, order_id) IN
                <foreach collection="orders" item="order" open="(" separator="," close=")">
                    (#{order.userId}, #{order.orderId})
                </foreach>
            ) AND (
                SELECT COUNT(*) FROM seckill_order FORCE INDEX (PRIMARY)
                WHERE status = 0 AND coupon_id IS NULL AND create_time > """ + " " + SeckillOrderMapper.PAYMENT_CUTOFF + " AND "
            + SeckillOrderMapper.PAYMENT_BATCH_KEYS + ") = #{expectedCount}</script>")
    @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
    boolean canBindCouponBatch(@Param("orders") List<Delivery> orders, @Param("expectedCount") int expectedCount);

    @Insert("""
            <script>
            INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) VALUES
            <foreach collection="charges" item="charge" separator=",">
                (#{charge.userId}, #{charge.orderId}, #{charge.amount}, NOW(6) + INTERVAL 5 SECOND)
            </foreach>
            </script>
            """)
    int insertBatchCharges(@Param("charges") List<BatchCharge> charges);

    @Update("UPDATE local_channel_charge SET refunded_at = NOW(6), next_attempt = NOW(6)" + OWNED + " AND refunded_at IS NULL")
    int refund(@Param("userId") long userId, @Param("orderId") String orderId);

    @Insert("""
            INSERT INTO order_payment_ledger(user_id, order_id, captured_amount, paid_at, state, reason)
            VALUES(#{userId}, #{orderId}, #{amount}, #{paidAt}, #{state}, #{reason})
            """)
    int enter(@Param("userId") long userId, @Param("orderId") String orderId, @Param("amount") BigDecimal amount,
              @Param("paidAt") LocalDateTime paidAt, @Param("state") State state,
              @Param("reason") Reason reason);

    @Update("UPDATE order_payment_ledger SET state = 'REFUND_PENDING', reason = 'REQUESTED'" + OWNED + " AND state = 'PAID'")
    int requestRefund(@Param("userId") long userId, @Param("orderId") String orderId);

    @Update("UPDATE order_payment_ledger SET state = 'REFUNDED', refunded_amount = captured_amount, refunded_at = #{when}," +
            " refund_notify_at = CASE WHEN paid_at IS NOT NULL THEN NOW(6) END," +
            " reason = CASE WHEN reason = 'SETTLED' THEN 'CHANNEL_REVERSED' ELSE reason END" + OWNED + " AND state <> 'REFUNDED'")
    int finishRefund(@Param("userId") long userId, @Param("orderId") String orderId, @Param("when") LocalDateTime when);

    @Select("SELECT user_id, order_id FROM order_payment_ledger WHERE refund_notify_at <= NOW(6) " +
            "ORDER BY refund_notify_at, user_id, order_id LIMIT 50")
    List<Delivery> dueRefundEvents();

    @Update("UPDATE order_payment_ledger SET refund_notify_at = NULL" + OWNED)
    int deliveredRefund(@Param("userId") long userId, @Param("orderId") String orderId);

    @Update("UPDATE order_payment_ledger SET refund_notify_at = NOW(6) + INTERVAL 30 SECOND" + OWNED + " AND refund_notify_at <= NOW(6)")
    int retryRefundEvent(@Param("userId") long userId, @Param("orderId") String orderId);

    @Update("UPDATE local_channel_charge SET next_attempt = NULL" + OWNED)
    int acknowledge(@Param("userId") long userId, @Param("orderId") String orderId);

    @Update("UPDATE local_channel_charge SET next_attempt = NOW(6)" + OWNED)
    int schedule(@Param("userId") long userId, @Param("orderId") String orderId);

    @Update("UPDATE local_channel_charge SET next_attempt = NOW(6) + INTERVAL 30 SECOND" + OWNED + " AND next_attempt <= NOW(6)")
    int backoff(@Param("userId") long userId, @Param("orderId") String orderId);

    @Select("SELECT user_id, order_id FROM local_channel_charge WHERE next_attempt <= NOW(6) ORDER BY next_attempt, user_id, order_id LIMIT 50")
    List<Delivery> due();

    @Select("SELECT TIMESTAMPDIFF(SECOND,next_attempt,NOW(6)) FROM local_channel_charge " +
            "WHERE next_attempt <= NOW(6) ORDER BY next_attempt LIMIT 1")
    Long overdueDeliverySeconds();

    @Select(CHANNEL + PAGE)
    List<Charge> channelPage(@Param("userId") long userId, @Param("after") String after, @Param("limit") int limit);

    @Select(MERCHANT + PAGE)
    List<Ledger> merchantPage(@Param("userId") long userId, @Param("after") String after, @Param("limit") int limit);
}
