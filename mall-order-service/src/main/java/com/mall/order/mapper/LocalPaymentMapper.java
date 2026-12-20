package com.mall.order.mapper;

import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.dto.LocalPayment.State;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface LocalPaymentMapper {

    String OWNED = " WHERE user_id = #{userId} AND order_id = #{orderId}";
    String PAGE = " WHERE user_id = #{userId} AND order_id > #{after} ORDER BY order_id LIMIT #{limit}";
    String CHANNEL = "SELECT order_id, captured_amount, captured_at, refunded_at FROM local_channel_charge";
    String MERCHANT = "SELECT order_id, captured_amount, paid_at, refunded_amount, refunded_at, state, reason FROM order_payment_ledger";

    String CAPTURE_IF_PAYABLE = "INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) "
            + "SELECT user_id, order_id, #{amount}, NOW(6) + INTERVAL 5 SECOND "
            + "FROM seckill_order FORCE INDEX (PRIMARY) "
            + "WHERE order_id = #{orderId} AND user_id = #{userId} "
            + "AND CAST(order_id AS BINARY) = CAST(#{orderId} AS BINARY) "
            + "AND status = 0 AND create_time > " + SeckillOrderMapper.PAYMENT_CUTOFF;

    @Select(CHANNEL + OWNED)
    Charge charge(@Param("userId") long userId, @Param("orderId") String orderId);

    @Select(MERCHANT + OWNED)
    Ledger ledger(@Param("userId") long userId, @Param("orderId") String orderId);

    @Insert("""
            INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt)
            VALUES(#{userId}, #{orderId}, #{amount}, NOW(6) + INTERVAL 5 SECOND)
            """)
    int capture(@Param("userId") long userId, @Param("orderId") String orderId, @Param("amount") BigDecimal amount);

    @Insert(CAPTURE_IF_PAYABLE)
    int captureIfPayable(@Param("userId") long userId, @Param("orderId") String orderId, @Param("amount") BigDecimal amount);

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

    @Select(CHANNEL + PAGE)
    List<Charge> channelPage(@Param("userId") long userId, @Param("after") String after, @Param("limit") int limit);

    @Select(MERCHANT + PAGE)
    List<Ledger> merchantPage(@Param("userId") long userId, @Param("after") String after, @Param("limit") int limit);
}
